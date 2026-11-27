# Локальный стенд Data Lakehouse

Полигон для отработки эксплуатации: метаданные Iceberg, снапшоты, мелкие файлы,
compaction, ветки Nessie, CDC из Postgres, поведение Trino.

## Состав и версии

| Компонент | Образ / артефакт | Версия |
|---|---|---|
| S3-хранилище | `pgsty/silo` | RELEASE.2026-09-16T00-00-00Z |
| PostgreSQL | `postgres` | 16.15-bookworm |
| Kafka | `apache/kafka` (KRaft, без ZooKeeper) | 3.9.0 |
| Kafka Connect | `quay.io/debezium/connect` (PG-коннектор внутри) | 3.0.2.Final |
| Nessie | `ghcr.io/projectnessie/nessie` (version store: Postgres) | 0.99.0 |
| Spark | `apache/spark` | 3.5.1-python3 |
| ├ iceberg-spark-runtime | `3.5_2.12` | 1.6.1 |
| ├ nessie-spark-extensions | `3.5_2.12` | 0.99.0 |
| └ iceberg-aws-bundle | | 1.6.1 |
| Trino | `trinodb/trino` (встроенный Nessie-каталог) | 479 |
| Airflow (profile) | `apache/airflow`, LocalExecutor | 2.10.5-python3.11 |

Правило совместимости: `iceberg-*` и `nessie-spark-extensions` — одной «эры»
(1.6.1 ↔ 0.99.0; проверенная альтернатива: 1.5.2 ↔ 0.77.1).
Spark 3.5, т.к. под Spark 4 nessie-расширений нет.

## Быстрый старт

```bash
docker compose up -d                 # ядро стенда
docker compose ps                    # ждём healthy у silo/postgres/kafka/connect
# опционально: docker compose --profile airflow up -d
```

Бакет `lakehouse` создаёт одноразовая джоба `silo-init`:
`docker compose logs silo-init`.

## Порты и URL

| Хост | Сервис | Что там |
|---|---|---|
| http://localhost:9000 | silo | S3 API (для контейнеров: http://silo:9000) |
| http://localhost:9001 | silo console | логин `lakehouse` / `lakehouse123` |
| localhost:5433 | postgres | `postgres/postgres` |
| localhost:29092 | kafka (EXTERNAL) | для инструментов с хоста; внутри сети `kafka:9092` |
| http://localhost:8083 | kafka connect | REST API |
| http://localhost:19120 | nessie | REST API (`/api/v1`) |
| http://localhost:8080 | spark master UI | |
| http://localhost:8081 | spark worker UI | |
| http://localhost:4040 | spark UI джоба | пока джоба работает |
| http://localhost:9090 | trino | UI + JDBC `jdbc:trino://localhost:9090` |
| http://localhost:9095 | airflow (profile) | `admin/admin` |

## Hello World: Spark → Iceberg → Nessie → Silo → Trino

```bash
docker compose exec spark-master \
  /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
  /opt/jobs/hello_lakehouse.py
```

Джоб создаёт namespace `demo` и таблицу `hello`, делает 2 INSERT и печатает
снапшоты и файлы таблицы. Затем читаем из Trino:

```bash
docker compose exec -it trino trino
```

```sql
SHOW CATALOGS;
SELECT * FROM iceberg.demo.hello;
SELECT snapshot_id, committed_at, operation FROM iceberg.demo."hello$snapshots";
```

И загляни в Silo Console (9001): бакет `lakehouse` → `wh/demo/hello` —
`data/*.parquet`, `metadata/*.metadata.json` + manifest-файлы.

## Этап 2: CDC (Debezium → Kafka → Spark → Iceberg)

Цепочка: Postgres WAL → Debezium (коннектор `shop-cdc-2`) → топики `dbz.public.*` →
Spark Structured Streaming → таблицы `iceberg.cdc.*` (история CDC-событий).

**Ментальная модель и разбор кейсов: [docs/CDC_HOW_IT_WORKS.md](docs/CDC_HOW_IT_WORKS.md)** —
почему снапшот одноразовый, дерево решений «добавить таблицу», таймлайн кейса product,
почему в истории встречаются повторные `r`-строки и как делают в проде.

### Шпаргалка на каждый день

```bash
# --- стрим: Kafka -> Iceberg ---
docker compose exec -d spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 /opt/jobs/cdc_orders_stream.py stream   # запустить фоном
docker compose exec spark-master pkill -f cdc_orders_stream.py              # остановить
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 /opt/jobs/cdc_orders_stream.py once     # разовый прогон

# --- источник: DML ---
docker exec lakehouse-postgres psql -U postgres -d shop \
  -c "INSERT INTO orders (customer_id, status, amount) VALUES (106,'NEW',11.11)"

# --- сырьё в Kafka ---
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic dbz.public.orders --from-beginning --timeout-ms 10000

# --- итог в Trino ---
docker compose exec -it trino trino
# SELECT op, id, lsn, after.status, after.amount FROM iceberg.cdc.orders_cdc ORDER BY lsn;
# SELECT op, id, lsn, after.full_name FROM iceberg.cdc.customers_cdc ORDER BY lsn;
# SELECT snapshot_id, operation, summary['added-records'] FROM iceberg.cdc."orders_cdc$snapshots";
```

Управление коннектором (текущее имя — `shop-cdc`):

```bash
curl -s localhost:8083/connectors | python3 -m json.tool                    # список
curl -s localhost:8083/connectors/shop-cdc/status | python3 -m json.tool    # статус
curl -s localhost:8083/connectors/shop-cdc/config  | python3 -m json.tool   # живой конфиг
curl -X DELETE localhost:8083/connectors/shop-cdc                           # удалить
# применить правки конфига к ЖИВОМУ коннектору (правка файла сама ничего не делает!):
python3 -c "import json;print(json.dumps(json.load(open('connect/register_shop_orders.json'))['config']))" > /tmp/cdc-cfg.json
curl -X PUT -H 'Content-Type: application/json' -d @/tmp/cdc-cfg.json localhost:8083/connectors/shop-cdc/config
# создать коннектор из файла:
curl -X POST -H 'Content-Type: application/json' -d @connect/register_shop_orders.json localhost:8083/connectors
```

Слот репликации (осиротевшие слоты копят WAL до лимита диска):

```bash
docker exec lakehouse-postgres psql -U postgres -Atc \
  "SELECT slot_name, active, confirmed_flush_lsn FROM pg_replication_slots"
docker exec lakehouse-postgres psql -U postgres -Atc \
  "SELECT pg_drop_replication_slot('dbz_shop_cdc_slot') WHERE EXISTS \
   (SELECT 1 FROM pg_replication_slots WHERE slot_name='dbz_shop_cdc_slot' AND NOT active)"
```

### Как добавить новую таблицу в CDC (чек-лист)

> Пошаговый runbook с командами, комментариями и таблицей ловушек:
> **[docs/CDC_ADD_TABLE_RUNBOOK.md](docs/CDC_ADD_TABLE_RUNBOOK.md)** (проверен на product_price).

1. `CREATE TABLE ...` + `GRANT SELECT ... TO debezium;`
2. `ALTER PUBLICATION dbz_shop_pub ADD TABLE public.<table>;`
3. Таблицу — в `table.include.list` файла `connect/register_shop_orders.json`.
   Правка файла сама ничего не делает: конфиг хранится в Kafka. Применить через
   REST (PUT выше) — коннектор перезапустится, НОВЫЕ изменения потекут сразу.
4. СУЩЕСТВУЮЩИЕ строки таблицы требуют снапшота:
   - надёжный путь (проверен здесь): пересоздать коннектор с НОВЫМ именем и слотом —
     offsets Debezium хранит по имени коннектора, со старым именем снапшот не запустится;
   - инкрементальные снапшоты через signal-таблицу (`dbz_signal` + `signal.data.collection`)
     в этой сборке (Debezium 3.0.2, PG16) не перехватываются: проверены форматы
     `shop.public.dbz_signal` / `public.dbz_signal` и канал `signal.enabled.channels=source` —
     сигналы протекали в топик как обычные события. В финальном конфиге свойство УДАЛЕНО
     (без него события dbz_signal не попадают в Kafka — таблица не в include.list).
     Таблица `dbz_signal` и её публикация оставлены в Postgres как задел для будущих
     экспериментов (например, после апгрейда Debezium).
5. В `spark/jobs/cdc_orders_stream.py` добавить топик → (таблица, схема) в `ROUTES` и перезапустить стрим.
   Если менялся набор топиков — надёжнее снести чекпойнт
   (`/opt/spark/work-dir/_checkpoints/cdc_orders_raw`) и дропнуть cdc-таблицы:
   события перечитаются с начала топиков.
6. Подводный камень: если топика новой таблицы ещё НЕ существует (не было ни одного
   события — Kafka создаёт топик при первой записи), стрим упадёт при старте с
   `UnknownTopicOrPartitionException` (в режиме once Spark первым делом опрашивает
   последние offset'ы всех подписанных топиков). Быстрый фикс — создать пустой топик:
   `docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server \
   localhost:9092 --create --topic dbz.public.<table>`. Но это не приносит
   СУЩЕСТВУЮЩИЕ строки — они доезжают только со снапшотом (п. 4).

### Механика

- WAL (`wal_level=logical`) → слот `dbz_shop_cdc_slot` (позиция чтения) → pgoutput по
  публикации `dbz_shop_pub` → Debezium формирует конверты `{before, after, source{lsn,txId}, op}`
  (op: r=snapshot, c=insert, u=update, d=delete) → топики `dbz.public.<schema>.<table>`.
- Три независимых закладки-позиции: слот в Postgres (Debezium↔WAL), offsets коннектора
  (топик `_connect_offsets`, ключ = имя коннектора), чекпойнт стрима (Spark↔Kafka).
- Spark: micro-batch раз в 10 сек → append в Iceberg → 1 снапшот на батч с данными.
- Полная старая строка в delete: `REPLICA IDENTITY FULL` (orders уже FULL).

### Закладки-офсеты: почему нет двойного чтения

Kafka ничего не запоминает про потребителей — она хранит только нумерованный лог
(offset 0..N). Позицию «до куда дочитал» хранит сам читатель, у каждого звена своя:

| Читатель | Что читает | Где закладка | Что внутри |
|---|---|---|---|
| Spark Streaming | топики Kafka | файлы чекпойнта `_checkpoints/cdc_orders_raw/offsets/N` | `{"dbz.public.customers":{"0":7},"dbz.public.orders":{"0":24}}` |
| Debezium | WAL Postgres | топик Kafka `_connect_offsets` (ключ = **имя коннектора**) | `{"lsn":36336376,"txId":912,...}` |
| Слот pgoutput | WAL Postgres | сам Postgres: `pg_replication_slots` | `confirmed_flush_lsn=0/22B05C8` |

Протокол Spark: **перед** батчем пишется `offsets/N` (интервал чтения), **после**
успешной записи — `commits/N`. Следствия:

- рестарт джобы читает только продолжение от последней закладки → дублей нет;
- смерть между `offsets/N` и `commits/N` → батч N повторится при рестарте: семантика
  **at-least-once**; append в Iceberg дубли не фильтрует — лечится идемпотентной
  записью `MERGE ... ON id AND lsn` (Сценарий C);
- снёс чекпойнт + дропнул таблицы → полный replay топиков (дубли в append-таблице
  закономерны);
- `kafka-console-consumer` без `--group` закладку не хранит — поэтому всегда
  `--from-beginning`.

Осиротевший слот копит WAL (Postgres не может удалить журнал до `confirmed_flush_lsn`)
до предохранителя `max_slot_wal_keep_size=2GB`. Офсеты удалённого коннектора остаются
в `_connect_offsets` — пересоздание коннектора под СТАРЫМ именем продолжит с закладки
без снапшота (новое имя = новая закладка = свежий снапшот).

Посмотреть закладки глазами:

```bash
# Spark:
docker exec lakehouse-spark-master cat /opt/spark/work-dir/_checkpoints/cdc_orders_raw/offsets/$(docker exec lakehouse-spark-master sh -c 'ls /opt/spark/work-dir/_checkpoints/cdc_orders_raw/offsets/ | sort -n | tail -1')
# Debezium:
docker exec lakehouse-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic _connect_offsets --from-beginning \
  --property print.key=true --timeout-ms 10000 | tail -2
# Postgres:
docker exec lakehouse-postgres psql -U postgres -Atc \
  "SELECT slot_name, confirmed_flush_lsn FROM pg_replication_slots"
```

## Проверка сервисов по одному

```bash
curl -s -o /dev/null -w "%{http_code}\n" http://localhost:9000/minio/health/live  # 200
curl -s http://localhost:19120/api/v1/trees | head -c 300                        # JSON c main (в v1 это /trees, а не /branches)
docker compose exec postgres psql -U postgres -c '\l'                             # shop, nessie, airflow
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
curl -s http://localhost:8083/connectors                                          # []
```

## Управление

```bash
docker compose stop connect kafka   # временно освободить ~2.5 ГБ (до Этапа 2)
docker compose down                 # остановить; данные остаются в volumes
docker compose down -v              # ПОЛНЫЙ сброс: initdb, бакет, Kafka пересоздадутся
```

## Ресурсы

Ядро под нагрузкой ~7–8 ГБ RAM (сумма лимитов ~12 ГБ), с Airflow +~1.5–2 ГБ.
Docker Desktop: памяти ≥ 10 ГБ (лучше 12–14), диска ≥ 25 ГБ (образы ~8 ГБ + тома).
Если тесно: у Trino `mem_limit: 2g`, у воркера `--memory 1g`, либо перейди на
Spark local-mode (закомментированный сервис `spark` в docker-compose.yml).

## Известные нюансы

- initdb-скрипты Postgres выполняются только на пустом volume: полный ре-иннит = `down -v`.
- У образа Nessie нет шелла/curl → без healthcheck; проверять curl-ом с хоста.
- Ключи S3 продублированы в трёх местах: `.env`, `spark/conf/spark-defaults.conf`,
  `trino/etc/iceberg.properties` — менять синхронно.
- Внутри docker-сети S3 endpoint всегда `http://silo:9000` (path-style), не localhost.
- Все креды в репозитории (`.env`, spark/trino конфиги) — toy-креды локального стенда
  (`lakehouse`/`lakehouse123`), никакого отношения к реальным секретам не имеют.
