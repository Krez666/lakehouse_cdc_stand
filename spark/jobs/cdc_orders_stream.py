"""
Этап 2 (вариант B): Kafka (Debezium-события) -> Iceberg (Silo), роутинг по топикам.
Материализуем ИСТОРИЮ CDC-событий (append): каждый insert/update/delete = строка.

РОУТИНГ: ROUTES = {топик Kafka -> таблица Iceberg}. Схемы payload-таблиц различаются,
конверт Debezium (before/after/source/op) у всех одинаковый.

Как добавить новую таблицу CDC:
  1) коннектор: см. README «Как добавить новую таблицу в CDC»;
  2) здесь: добавить пару топик->таблица в ROUTES и схему в PAYLOAD_SCHEMAS;
  3) перезапустить джобу (чекпойнт общий; при смене топик-набора проще снести
     чекпойнт и дропнуть таблицы — события перечитаются с начала топика).

Запуск:
  docker compose exec -d spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 /opt/jobs/cdc_orders_stream.py stream   # фоном
  ... /opt/jobs/cdc_orders_stream.py once                                     # разовый прогон
  docker compose exec spark-master pkill -f cdc_orders_stream.py              # стоп
"""
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, coalesce, from_json
from pyspark.sql.types import (LongType, StringType, StructField, StructType)

BOOTSTRAP = "kafka:9092"
CHECKPOINT = "file:///opt/spark/work-dir/_checkpoints/cdc_orders_raw"
MODE = sys.argv[1] if len(sys.argv) > 1 else "stream"   # stream | once
TRIGGER_SEC = sys.argv[2] if len(sys.argv) > 2 else "10"  # интервал micro-batch; короткий -> мелкие файлы (Сценарий A)

# --- payload-схемы (JsonConverter без schemas -> задаём явно) ------------------
# decimal.handling.mode=string -> NUMERIC строкой; TIMESTAMPTZ -> ISO-строка.
ORDERS_SCHEMA = StructType([
    StructField("id", LongType()),
    StructField("customer_id", LongType()),
    StructField("status", StringType()),
    StructField("amount", StringType()),
    StructField("updated_at", StringType()),
])
CUSTOMERS_SCHEMA = StructType([
    StructField("id", LongType()),
    StructField("customer_id", LongType()),
    StructField("full_name", StringType()),
    StructField("updated_at", StringType()),
])
PRODUCT_SCHEMA = StructType([
    StructField("id", LongType()),
    StructField("product_id", LongType()),
    StructField("description", StringType()),
    StructField("updated_at", StringType()),
])
PRODUCT_PRICE_SCHEMA = StructType([
    StructField("id", LongType()),
    StructField("product_id", LongType()),
    StructField("price", StringType()),
    StructField("is_actual", StringType()),
    StructField("updated_at", StringType()),
])

# --- конверт Debezium (одинаковый для всех таблиц) -----------------------------
SOURCE_SCHEMA = StructType([
    StructField("lsn", LongType()),       # позиция в WAL Postgres - ключ идемпотентности (Сценарий C)
    StructField("txId", LongType()),
    StructField("ts_ms", LongType()),
    StructField("db", StringType()),
    StructField("table", StringType()),
])
ENVELOPE_SCHEMA = StructType([
    StructField("before", ORDERS_SCHEMA),   # заменяется ниже по таблице
    StructField("after", ORDERS_SCHEMA),
    StructField("source", SOURCE_SCHEMA),
    StructField("op", StringType()),        # r=snapshot, c=create, u=update, d=delete
    StructField("ts_ms", LongType()),
])
ENVELOPES = {}   # table -> конверт с её payload-схемой

# --- РОУТИНГ: топик Kafka -> таблица Iceberg -----------------------------------
ROUTES = {
    "dbz.public.orders":    ("lakehouse.cdc.orders_cdc",    ORDERS_SCHEMA),
    "dbz.public.customers": ("lakehouse.cdc.customers_cdc", CUSTOMERS_SCHEMA),
    "dbz.public.product": ("lakehouse.cdc.product_cdc", PRODUCT_SCHEMA),
    "dbz.public.product_price": ("lakehouse.cdc.product_price_cdc", PRODUCT_PRICE_SCHEMA),
}

spark = SparkSession.builder.appName("cdc-stream").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.cdc")
for _topic, (_table, _sch) in ROUTES.items():
    _cols = ", ".join(f"{f.name}:{f.dataType.simpleString()}" for f in _sch.fields)
    ENVELOPES[_table] = StructType([
        StructField("before", _sch),
        StructField("after", _sch),
        StructField("source", SOURCE_SCHEMA),
        StructField("op", StringType()),
        StructField("ts_ms", LongType()),
    ])
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {_table} (
            op STRING, id BIGINT, lsn BIGINT, src_ts_ms BIGINT, ts_ms BIGINT,
            before STRUCT<{_cols}>, after STRUCT<{_cols}>
        ) USING iceberg
    """)

def write_batch(df, batch_id):
    if df.isEmpty():
        return   # пустые micro-batch не порождают пустые снапшоты Iceberg
    for topic, (table, _) in ROUTES.items():
        part = df.filter(col("topic") == topic)
        if part.isEmpty():
            continue
        out = (
            part.selectExpr("CAST(value AS STRING) AS json")
                .select(from_json(col("json"), ENVELOPES[table]).alias("e"))
                .select("e.*")
                .filter(col("op").isNotNull())
                .withColumn("id", coalesce(col("after.id"), col("before.id")))
                .select("op", "id",
                        col("source.lsn").alias("lsn"),
                        col("source.ts_ms").alias("src_ts_ms"),
                        "ts_ms", "before", "after")
        )
        n = out.count()
        if n:
            out.writeTo(table).append()
            print(f"[cdc] batch={batch_id} {topic} -> {table}: записано {n}", flush=True)

query = (
    spark.readStream.format("kafka")
         .option("kafka.bootstrap.servers", BOOTSTRAP)
         .option("subscribe", ",".join(ROUTES.keys()))
         .option("startingOffsets", "earliest")
         .load()
         .writeStream
         .foreachBatch(write_batch)
         .option("checkpointLocation", CHECKPOINT)
)

if MODE == "once":
    query = query.trigger(availableNow=True)      # обработать всё накопившееся и завершиться
else:
    query = query.trigger(processingTime=f"{TRIGGER_SEC} seconds")

query.start().awaitTermination()
