# Runbook: добавить таблицу в CDC (проверенная последовательность)

Выполнено и проверено на таблице `product_price` (2026-11-27). Время: ~10 минут.
Пререквизиты: стек поднят, стрим и коннектор понятны (README, «Этап 2: CDC»).
Ментальная модель — [CDC_HOW_IT_WORKS.md](CDC_HOW_IT_WORKS.md).

Составляющие добавления (все четыре обязательны, каждая закрывает свой слой):

```
A. Postgres:  таблица + GRANT + PUBLICATION      → изменения видны в WAL
B. Коннектор: table.include.list + PUT (REST)    → изменения ловятся
C. Снапшот:   пересоздание коннектора            → существующие строки = op=r
D. Spark:     ROUTES + схема + чекпойнт-реbuild  → всё попадает в Iceberg
```

---

## Шаг 1 — Postgres: сделать таблицу видимой

```sql
CREATE TABLE public.product_price (
    id          BIGSERIAL PRIMARY KEY,
    product_id  BIGINT        NOT NULL,
    price       NUMERIC(12,2) NOT NULL,
    is_actual   BOOL          NOT NULL,
    updated_at  TIMESTAMPTZ   NOT NULL DEFAULT now()
);

-- seed-строки (опционально); именно они приедут как op=r после снапшота
INSERT INTO product_price (product_id, price, is_actual) VALUES
(101, 50.00,  true),
(102, 100.50, true);

GRANT SELECT ON TABLE public.product_price TO debezium;              -- иначе Debezium не декодирует строки
ALTER PUBLICATION dbz_shop_pub ADD TABLE public.product_price;       -- иначе pgoutput не пришлёт изменения
```

## Шаг 2 — Коннектор: добавить таблицу в capture

В `connect/register_shop_orders.json` → `table.include.list` дополнить
(`"public.orders,public.customers,public.product,public.product_price"`) и применить:

```bash
python3 -c "import json;print(json.dumps(json.load(open('connect/register_shop_orders.json'))['config']))" \
  > /tmp/cdc-cfg.json
curl -X PUT -H 'Content-Type: application/json' -d @/tmp/cdc-cfg.json \
  localhost:8083/connectors/<имя-коннектора>/config
```

**Почему PUT**: конфиг живёт в Kafka (`_connect_configs`); правка JSON-файла сама по
себе ничего не делает. PUT = применить + перезапустить задачу коннектора.

**Что получил на этом шаге**: ловятся только НОВЫЕ изменения. Существующие строки —
нет (offsets существуют → снапшот SKIPPED). Их приносит шаг 3.

⚠️ PUT адресуется СУЩЕСТВУЮЩЕМУ коннектору. Если коннектор только что пересоздан под
новым именем — PUT по старому имени вернёт 404 (и это нормально: POST уже применил
конфиг, отдельный PUT не нужен).

## Шаг 3 — Снапшот существующих строк = пересоздание коннектора

Правило: **offsets хранятся по имени коннектора** → свежий снапшот = новое имя +
новый слот. Пересоздание пере-снапшотирует ВСЕ таблицы include.list (в историях
появятся повторные r-строки — это норма для append-истории; лечится шагом 5).

```bash
# 1) остановить стрим (он держит чекпойнт, который на шаге 5 будем сносить)
docker compose exec spark-master pkill -f cdc_orders_stream.py

# 2) удалить старые коннекторы (все, что есть)
curl -X DELETE localhost:8083/connectors/shop-cdc-2
curl -X DELETE localhost:8083/connectors/shop-cdc
curl -s localhost:8083/connectors | python3 -m json.tool      # должно быть []

# 3) подчистить осиротевшие слоты (копят WAL до max_slot_wal_keep_size=2GB!)
docker exec lakehouse-postgres psql -U postgres -Atc \
  "SELECT slot_name, active FROM pg_replication_slots"
docker exec lakehouse-postgres psql -U postgres -Atc \
  "SELECT pg_drop_replication_slot('dbz_shop_cdc2_slot') WHERE EXISTS \
   (SELECT 1 FROM pg_replication_slots WHERE slot_name='dbz_shop_cdc2_slot' AND NOT active)"

# 4) в connect/register_shop_orders.json:
#      "name":     "shop-cdc-3"            (каждое пересоздание = новое имя)
#      "slot.name":"dbz_shop_cdc3_slot"

# 5) создать коннектор → снапшот стартует автоматически
curl -X POST -H 'Content-Type: application/json' \
  -d @connect/register_shop_orders.json localhost:8083/connectors

# 6) через 20–40 сек: статус RUNNING
curl -s localhost:8083/connectors/shop-cdc-3/status | python3 -m json.tool

# 7) проверка снапшота в топике: ищи op=r с source.snapshot = first_in_data_collection/true/last
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic dbz.public.product_price \
  --from-beginning --timeout-ms 10000
```

⚠️ Если топика ещё не было и r-событий не появилось — топик может отсутствовать
(стрим тогда падает при старте, см. README п. 6 чек-листа). После первого события
или снапшота топик появится автоматически.

## Шаг 4 — Spark: схема и роутинг (САМЫЙ ХРУПКИЙ ШАГ)

В `spark/jobs/cdc_orders_stream.py`:

```python
PRODUCT_PRICE_SCHEMA = StructType([
    StructField("id",          LongType()),
    StructField("product_id",  LongType()),
    StructField("price",       StringType()),    # NUMERIC: decimal.handling.mode=string -> строка
    StructField("is_actual",   BooleanType()),   # bool в JSON -> BooleanType
    StructField("updated_at",  StringType()),    # TIMESTAMPTZ: ISO-строка
])

ROUTES = {
    ...,
    "dbz.public.product_price": ("lakehouse.cdc.product_price_cdc", PRODUCT_PRICE_SCHEMA),
}
```

**ПРАВИЛО: схема обязана повторять колонки ИСТОЧНИКА.** `from_json` работает молча:
- поле есть в payload, но нет в схеме → **тихо выбрасывается** (потеря данных!);
- поле есть в схеме, но нет в payload → **тихо null**.

**Признак ошибки** (реальный кейс product_price): в after-структуре `description=null`
на колонке, которая в источнике NOT NULL, а бизнес-поля пропали → схема скопирована
от другой таблицы. Штраф за опоздание с фиксом: кривые строки уже в Iceberg → пересборка
(шаг 5) обязательна, чинить «на лету» нельзя.

Правила типов: BIGINT→LongType, TEXT→StringType, NUMERIC→StringType (или CAST в
DECIMAL при записи), BOOL→BooleanType, TIMESTAMPTZ→StringType.

## Шаг 5 — Чистая история: пересборка cdc-слоя

Чекпойнт **общий для всех топиков** — «снести только для одной таблицы» нельзя.
Снос = полный replay топиков, поэтому таблицы сначала дропаем (иначе — дубли).

```bash
# 1) дропнуть ВСЕ cdc-таблицы (данные не потеряются: источник истины — топики)
docker compose exec -T spark-master /opt/spark/bin/spark-sql --master 'local[2]' -e "
  DROP TABLE IF EXISTS lakehouse.cdc.orders_cdc;
  DROP TABLE IF EXISTS lakehouse.cdc.customers_cdc;
  DROP TABLE IF EXISTS lakehouse.cdc.product_cdc;
  DROP TABLE IF EXISTS lakehouse.cdc.product_price_cdc;"

# 2) снести чекпойнт (путь ВНУТРИ контейнера spark-master)
docker exec lakehouse-spark-master rm -rf /opt/spark/work-dir/_checkpoints/cdc_orders_raw

# 3) перечитать всё
docker compose exec -d spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 /opt/jobs/cdc_orders_stream.py stream   # или once
```

**Когда чекпойнт сносить нужно**: сменился набор топиков; исправлена схема payload
(наш кейс); нужна полная перечитка. **Когда НЕ нужно**: обычный рестарт стрима —
чекпойнт как раз обеспечивает продолжение без дублей.

## Шаг 6 — Верификация

```sql
-- история событий (Trino):
SELECT op, id, lsn, after.price, after.is_actual
FROM iceberg.cdc.product_price_cdc ORDER BY lsn;
-- ожидание: r(101,50.00,true), r(102,100.50,true) — снапшот, далее c/u/d по факту DML

-- живой тест: после INSERT в Postgres строка в Trino за ~15 сек (trigger 10s + commit)
-- снапшоты:
SELECT snapshot_id, operation, summary['added-records'] FROM iceberg.cdc."product_price_cdc$snapshots";
```

## Известные ловушки (все встречены на практике)

| Симптом | Причина | Лечение |
|---|---|---|
| `after.description=null` на NOT NULL колонке, бизнес-поля пропали | схема в ROUTES не совпала с payload | шаг 4 + 5 |
| Стрим падает при старте: `UnknownTopicOrPartitionException` | топика ещё нет (не было ни одного события) | подождать первое событие/снапшот или `kafka-topics --create` |
| Пересоздал коннектор с тем же именем — снапшот SKIPPED | offsets по имени | новое имя + новый слот |
| В before у DELETE мусор (0.00, epoch, нули) | `REPLICA IDENTITY DEFAULT`: настоящий только PK | `ALTER TABLE ... REPLICA IDENTITY FULL` (orders уже FULL) |
| Сигнал `execute-snapshot` в `dbz_signal` не работает | не перехватывается в этой сборке (Debezium 3.0.2+PG16) | шаг 3; детали — CDC_HOW_IT_WORKS.md §7 |
| PUT вернул 404 | коннектора с этим именем нет (переименовали/удалили) | PUT по актуальному имени; после POST PUT не нужен |
| `expire_snapshots`/`remove_orphan_files`: `ValidationException: GC is disabled` | удаление файлов закрыто табличным свойством `gc.enabled` | `ALTER TABLE ... SET TBLPROPERTIES ('gc.enabled'='true')` — один раз на таблицу (каталог-левел `spark.sql.catalog.<каталог>.gc.enabled` не влияет) |
| Два spark-sql одновременно: `XSDB6: Another instance of Derby...` | оба сессии садятся на один `metastore_db` в work-dir | стартовать с `--conf spark.sql.catalogImplementation=in-memory` (уже в spark-defaults.conf) или закрыть параллельную сессию |
| metadata.json копятся (десятки/сотни на таблицу) | дефолты Iceberg: лог до 100 версий, `delete-after-commit=false`; файлы в логе = «referenced», orphan-cleaner их не берёт | `ALTER TABLE ... SET TBLPROPERTIES ('write.metadata.previous-versions-max'='10', 'write.metadata.delete-after-commit.enabled'='true')` — сам ALTER срежет лог и удалит лишнее |
