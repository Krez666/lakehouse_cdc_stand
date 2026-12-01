# Сценарий A: мелкие файлы и раздутые метаданные

Классическая болезнь append-пайплайнов: каждый коммит Iceberg тащит за собой новые
метаданные, и со временем планирование запросов начинает есть больше времени, чем
сами данные. Здесь: генерируем патологию → измеряем → лечим → измеряем снова.

## 0. Теория за минуту

Один append-коммит Iceberg = 4 новых файла в Silo:

```
data/xxxx.parquet                  ← сами данные (наш батч — пара сотен байт!)
metadata/000NN-....metadata.json   ← ПОЛНАЯ копия метаданных таблицы (растёт линейно!)
metadata/snap-<id>-....avro        ← manifest list снапшота
metadata/....-m0.avro              ← manifest (какие parquet входят в снапшот)
```

`metadata.json` содержит **всю историю снапшотов** → чем больше коммитов, тем он
толще, и тем больше работы у планировщика: Trino читает metadata.json → manifest
list → манифесты, и только потом данные. На сотнях коммитов — сотни миллисекунд
лишнего planning; на миллионах — минуты и падения.

## 0.1. Два диалекта и жёсткое ограничение

**Ограничение (проверено 2026-11-30, Trino 479 + catalog.type=nessie):** Trino НЕ
регистрирует ни одной maintenance-процедуры Iceberg — `expire_snapshots`,
`rewrite_data_files`, `optimize`, `optimize_manifests`, `remove_orphan_files` — все
дают `Procedure not registered: system.*`. Вся регламентная работа выполняется в
Spark: `CALL lakehouse.system.*` в spark-sql. Trino — только чтение (данные +
метатаблицы).

Ещё одна ловушка синтаксиса (для будущих CALL в Trino): `table` — ключевое слово,
в позиции имени параметра пишется в кавычках: `"table" => '...'` (иначе
`mismatched input 'table'`).

| Что | Spark (`spark-sql`) — ЕДИНСТВЕННЫЙ путь для maintenance | Trino (DBeaver) — только чтение |
|---|---|---|
| каталог | `lakehouse` (spark-defaults.conf) | `iceberg` (имя файла iceberg.properties) |
| таблица | `lakehouse.cdc.product_price_cdc` | `iceberg.cdc.product_price_cdc` |
| снапшоты | `...product_price_cdc.snapshots` | `iceberg.cdc."product_price_cdc$snapshots"` |
| файлы | `...product_price_cdc.files` | `iceberg.cdc."product_price_cdc$files"` |
| манифесты | `...product_price_cdc.manifests` | `iceberg.cdc."product_price_cdc$manifests"` |
| compaction | `CALL lakehouse.system.rewrite_data_files(...)` | ❌ не зарегистрировано |
| expire | `CALL lakehouse.system.expire_snapshots(...)` | ❌ не зарегистрировано |
| orphan | `CALL lakehouse.system.remove_orphan_files(...)` | ❌ не зарегистрировано |
| map() в опциях | `map('k1','v1','k2','v2')` | `map(ARRAY['k1','k2'], ARRAY['v1','v2'])` (если бы было) |

## 1. Точка отсчёта (зафиксировано 2026-11-27, product_price_cdc)

| Метрика | Значение ДО |
|---|---|
| снапшотов / data-файлов / манифестов | 1 / 1 / 1 |
| metadata.json этой таблицы в Silo | 6 шт. (рост 2.9 КБ → 4.3 КБ) |
| Trino: полный цикл CLI→planning→выполнение `count(*)` | **0.83–1.02 сек** (константа CLI ~0.6–0.7 с, остальное — planning) |

Замер: `time docker compose exec -T trino trino --execute "SELECT count(*) FROM iceberg.cdc.product_price_cdc"` — константа CLI одна и та же до/после, поэтому
сравнимо. Чистую величину planning смотри в Trino UI (localhost:9090 → Queries →
Planning time) или в DBeaver (время запроса).

## 2. Генерируем патологию: стрим с коротким триггером

Стрим принимает интервал micro-batch вторым аргументом (`stream <сек>`):

```bash
# 1) остановить стрим с дефолтным триггером и запустить «болтливый»
docker compose exec spark-master pkill -f cdc_orders_stream.py
docker compose exec -d spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 /opt/jobs/cdc_orders_stream.py stream 2

# 2) генератор нагрузки: строка в Postgres раз в 2.5 сек (100 строк ≈ 4–5 минут)
for i in $(seq 201 300); do
  docker exec lakehouse-postgres psql -U postgres -d shop -q -c \
    "INSERT INTO product_price (product_id, price, is_actual) VALUES ($i, $((RANDOM % 400 + 100)).99, true)"
  sleep 2.5
done
```

Каждые ~2 сек micro-batch подхватывает 1–2 события → **1 коммит = 4 новых файла**.
В нашем прогоне получилось 22 data-файла (стрим частично батчил события).

## 3. Меряем рост (сразу после генерации)

```sql
-- Spark (spark-sql) — maintenance-метрики здесь:
SELECT (SELECT count(*) FROM lakehouse.cdc.product_price_cdc.snapshots)  AS snapshots,
       (SELECT count(*) FROM lakehouse.cdc.product_price_cdc.files)      AS files,
       (SELECT count(*) FROM lakehouse.cdc.product_price_cdc.manifests)  AS manifests;

-- Trino (DBeaver) — те же числа через метатаблицы:
SELECT (SELECT count(*) FROM iceberg.cdc."product_price_cdc$snapshots")  AS snapshots,
       (SELECT count(*) FROM iceberg.cdc."product_price_cdc$files")      AS files,
       (SELECT count(*) FROM iceberg.cdc."product_price_cdc$manifests")  AS manifests;
```

```bash
docker compose run --rm --entrypoint sh silo-init -c \
  'mc alias set s http://silo:9000 lakehouse lakehouse123 >/dev/null 2>&1; \
   mc ls -r s/lakehouse' 2>/dev/null | grep product_price | grep -c 'metadata.json'
docker compose run --rm --entrypoint sh silo-init -c \
  'mc alias set s http://silo:9000 lakehouse lakehouse123 >/dev/null 2>&1; \
   mc ls -r s/lakehouse' 2>/dev/null | grep product_price | grep 'metadata.json' | tail -3
```

Ожидание: снапшоты/файлы растут к ~N (N = число батчей), metadata.json ≈ N шт.,
каждый новый **толще предыдущего** (внутри — вся история снапшотов). Повтори замер
времени Trino из §1 и сравни с 0.83–1.02. Прирост скромный (сотни мс), но тренд
виден; мысленно умножь на ×1000 (прод-масштаб) — вот где начинается боль.

## 4. Лечение №1: compaction — `rewrite_data_files` (Spark)

```sql
CALL lakehouse.system.rewrite_data_files(
  table   => 'cdc.product_price_cdc',
  options => map('min-input-files','2', 'target-file-size-bytes','134217728'));
```

Что делает: сливает мелкие parquet в файлы целевого размера (128 МБ) → **новый
снапшот** с `operation='replace'`. Метаданные при этом НЕ уменьшаются (коммитов стало
ещё на один больше) — это отдельная забота, см. §5.

Результат нашего прогона: **22 файла → 1 файл** (91 858 байт), `files`=1,
`snapshots`=23 (+1 replace), манифестов 23. Старые мелкие файлы в Silo остались —
на них ещё смотрят старые снапшоты (time travel!).

## 5. Лечение №2: ретеншн — `expire_snapshots` (Spark)

```sql
-- снапшоты старше порога удаляются вместе с манифестами и осиротевшими данными.
-- older_than по ПРОШЕДШЕМУ моменту = настоящее удаление:
CALL lakehouse.system.expire_snapshots(
  table       => 'cdc.product_price_cdc',
  older_than  => TIMESTAMP '2026-12-01 12:00:00',   -- «сейчас» минус окно time-travel
  retain_last => 1);                                 -- минимум 1 снапшот оставляем
```

⚠️ **Ловушка (поймана вживую):** первый CALL упадёт с `ValidationException:
Cannot expire snapshots: GC is disabled (deleting files may corrupt other tables)`.
Процедуры, удаляющие файлы, закрыты табличным свойством `gc.enabled` — декларацией
«файлы таблицы ни с кем не разделены, удалять осиротевшее безопасно». Фикс — один
раз на таблицу (работает именно ТАБЛИЧНОЕ свойство; каталог-левел
`spark.sql.catalog.lakehouse.gc.enabled=true` НЕ влияет — проверено):

```sql
ALTER TABLE lakehouse.cdc.product_price_cdc SET TBLPROPERTIES ('gc.enabled'='true');
```

Что делает: убирает старые снапшоты → их манифесты и осиротевшие после compaction
parquet удаляются из Silo; свежий metadata.json пишется компактным.

Смотреть: snapshots ≈ 1; в Silo metadata.json этой таблицы — единицы; avro-манифесты
и мелкие parquet исчезли; повторный замер времени Trino.

⚠️ `retain_last=1` убивает time travel — учебный минимум. В проде: окно
`older_than` больше самого долгого читателя, либо строй current-state таблицу
(Сценарий C) и не держи историю вообще.

## 5.1. А манифесты? — `rewrite_manifests`

Манифесты **наследуются**: каждый коммит писал свой манифест, и manifest-list
выжившего снапшота ссылается на всю цепочку (~18 шт. после нашего прогона).
`expire_snapshots` их не трогает — они referenced. Уплотняет манифесты отдельная
процедура:

```sql
CALL lakehouse.system.rewrite_manifests(table => 'cdc.product_price_cdc');
```

Перезаписывает манифесты в минимальный набор, старые удаляет из Silo, коммитит
новый снапшот (данные не трогает). После: `manifests` ≈ 1–2; физически avro ≈ 2
(новый m0 + snap-list нового снапшота); снапшотов станет +1 — при желании снова
`expire_snapshots` с порогом `'1m'`.

**Полная карта уборки** (четыре процедуры — четыре разные проблемы):

| Процедура | Что чистит | Когда |
|---|---|---|
| `rewrite_data_files` | мелкие **parquet** → крупные | данные размазаны |
| `rewrite_manifests` | **манифесты** → минимальный набор | длинная история коммитов |
| `expire_snapshots` | старые **снапшоты** (+ их манифесты/данные) | ретеншн time-travel |
| `remove_orphan_files` | файлы **без ссылок** (упавшие коммиты) | после сбоев, всегда dry-run |

## 6. Уборка без меток: `remove_orphan_files` (опасный!)

Файлы от **упавших** коммитов не имеют ссылок ни в одном снапшоте — их expire не
видит. Лечится в Spark, сначала ВСЕГДА dry-run и окно с запасом:

```sql
CALL lakehouse.system.remove_orphan_files(
  table       => 'cdc.product_price_cdc',
  older_than  => TIMESTAMP '2026-11-27 00:00:00',
  dry_run     => true);   -- вернёт список; убрать true только после просмотра
```

### 5.2. А metadata.json? — лог версий и два свойства

Каждый коммит создаёт **новый полный** metadata.json; версии регистрируются в
metadata-log (метатаблица `metadata_log_entries`). Пока версия числится в логе —
файл «referenced», и `remove_orphan_files` его не возьмёт (dry_run вернёт 0,
как ни крути порог). Дефолты Iceberg: хранить до 100 предыдущих версий
(`write.metadata.previous-versions-max`), файлы после коммитов не удалять
(`write.metadata.delete-after-commit.enabled=false`). Отсюда линейное накопление.

Лечение — один ALTER на таблицу:

```sql
ALTER TABLE <table> SET TBLPROPERTIES (
  'write.metadata.previous-versions-max'       = '10',
  'write.metadata.delete-after-commit.enabled' = 'true');
```

Сам ALTER — это коммит → лог срезается до 10 версий, лишние json физически
удаляются (проверено: 48 → 15). Дальше счётчик держится ~11 сам собой.
expire_snapshots в этой сборке metadata-log/json не чистит (проверено: 44-записный
лог остался после expire).

## 6.1. Финал сценария: логическая уборка ≠ физическая, окно 24 часа

После `rewrite_data_files` → `expire_snapshots` → `rewrite_manifests` логика чиста
(1 манифест, 1 снапшот), но в Silo остаются **физические сироты**: унаследованные
манифесты (18 шт. `83d2a3d1-*-mN.avro`), осиротевший snap-list, промежуточные
metadata.json (44 шт. — по одному на коммит). Движок не удаляет файлы, в которых
не уверен (time travel читателей, параллельные писатели) — финальный штрих всегда
за `remove_orphan_files`.

**ДВА ограничения, пойманных вживую:**

1. **Окно ≥24 часа**: `remove_orphan_files` отказывается работать, если
   `now − older_than` < 24 ч (`Cannot remove orphan files with an interval less
   than 24 hours`). Свежеосиротевшие файлы (сегодняшнего maintenance-цикла) можно
   удалить только завтра, когда они «отстоятся». Это защита от гонки с
   параллельным писателем.
2. **Только живые таблицы**: процедура сканирует location КОНКРЕТНОЙ таблицы.
   Файлы дропнутых таблиц (пере-создания, эксперименты) недостижимы для неё —
   их чистят руками (`mc rm --recursive --force <prefix>`) либо делают
   `remove_orphan_files` ДО дропа таблицы.

Правильный прод-ритм: maintenance-DAG (Airflow) раз в сутки прогоняет цепочку
`rewrite_data_files` → `rewrite_manifests` → `expire_snapshots` →
`remove_orphan_files` — свежие файлы всегда «отстаиваются» к следующему циклу.
Ожидаемый финал чистки: 1 parquet + 1 m0.avro + 1 snap.avro + 1 metadata.json.

**Стендовый лайфхак (в прод не переносить!):** осиротевшие сегодня файлы можно
убрать руками СРАЗУ, если их unreferenced доказуема — текущий manifest-list
ссылается только на `optimized-m-*.avro`, значит всё прочее в metadata/ (кроме
log-версий json) — мусор:

```bash
docker compose run --rm --entrypoint sh silo-init -c \
  'mc alias set s http://silo:9000 lakehouse lakehouse123 >/dev/null 2>&1; \
   mc find s/lakehouse/wh/cdc/<uuid>/metadata --name "83d2a3d1-*-m*.avro" \
     --exec "mc rm --force {}"'
```

В проде так не делают: доказать unreferenced при параллельных писателях нельзя —
только окно ≥24–48 ч и dry-run.

## 7. Профилактика (что рассказывать на собеседовании)

- Частый триггер стрима = патология по построению: триггер ≥10–60 сек, батчинг,
  или MERGE-паттерн вместо append (Сценарий C).
- Табличные свойства: `write.target.file-size-bytes` (цель для parquet),
  `history.expire.max-snapshot-age-ms`.
- Compaction и expire — **регламентная работа по расписанию** (у нас для этого
  предусмотрен профиль airflow: maintenance-DAG раз в ночь).
- Разделение ролей: **читатель (Trino) не должен быть исполнителем maintenance** —
  на Nessie-каталоге Trino процедур вообще не регистрирует; maintenance живёт на
  processing-движке (Spark) или в отдельном компакторе.
- Мониторинг: files-per-snapshot, размер метаданных, planning time — алерты на тренд.
- Не путать: `rewrite_data_files` лечит РАСКЛАДКУ файлов, `expire_snapshots` —
  РЕТЕНШН метаданных/снапшотов, `remove_orphan_files` — мусор от упавших коммитов.
  Это три разные процедуры под три разные проблемы.

## 8. Отчёт ДО/ПОСЛЕ (заполни после прогона)

| Метрика | ДО | После генерации | После rewrite | После expire |
|---|---|---|---|---|
| snapshots | 1 | | 23 | |
| data files | 1 | 22 | **1** | |
| manifests | 1 | | 23 | |
| metadata.json (шт.) | 6 | | | |
| размер последнего metadata.json | 4.3 КБ | | | |
| Trino count(*), сек | 0.83–1.02 | | | |
