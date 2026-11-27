"""
Hello, Lakehouse!
Цепочка: Spark → Nessie (каталог) → Iceberg (формат) → Silo (S3). Читать будем из Trino.

Запуск (первый — 1-3 мин, Ivy качает jar-ы):
  docker compose exec spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 /opt/jobs/hello_lakehouse.py
"""
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("hello-lakehouse").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.demo")

spark.sql("DROP TABLE IF EXISTS lakehouse.demo.hello")
spark.sql("""
    CREATE TABLE lakehouse.demo.hello (
        id BIGINT,
        payload STRING,
        created_at TIMESTAMP
    )
    USING iceberg
    LOCATION 's3://lakehouse/wh/demo/hello';
""")
# spark.sql("""
#     CREATE TABLE lakehouse.demo.hello (
#         id BIGINT,
#         payload STRING,
#         created_at TIMESTAMP
#     )
#     USING iceberg
# """)

# Два отдельных INSERT = два отдельных коммита = два снапшота (+ снапшот create)
spark.sql("INSERT INTO lakehouse.demo.hello VALUES (1, 'hello from spark', current_timestamp())")
spark.sql("INSERT INTO lakehouse.demo.hello VALUES (2, 'second row', current_timestamp())")
spark.sql("""
    INSERT INTO lakehouse.demo.hello 
    VALUES (3, 'this', current_timestamp()), 
    (4, 'is', current_timestamp()),
    (5, 'sparta', current_timestamp())
""")

print("\n=== Данные ===")
spark.sql("SELECT * FROM lakehouse.demo.hello ORDER BY id").show(truncate=False)

print("\n=== Снапшоты Iceberg (ожидаем 3: create + 2 insert) ===")
spark.sql("""
    SELECT snapshot_id, committed_at, operation,
           summary['total-data-files'] AS data_files,
           summary['total-records']    AS records
    FROM lakehouse.demo.hello.snapshots
    ORDER BY committed_at
""").show(truncate=False)

print("\n=== Файлы данных (то, что физически лежит в Silo) ===")
spark.sql("""
    SELECT file_path, record_count, file_size_in_bytes
    FROM lakehouse.demo.hello.files
""").show(truncate=90)

location = (
    spark.sql("DESCRIBE EXTENDED lakehouse.demo.hello")
    .filter("col_name = 'Location'")
    .first()[1]
)
print(f"\nLocation: {location}")
print("Открой Silo Console http://localhost:9001 (lakehouse/lakehouse123),")
print("бакет lakehouse: там data/*.parquet, metadata/*.metadata.json и манифесты.")

spark.stop()
