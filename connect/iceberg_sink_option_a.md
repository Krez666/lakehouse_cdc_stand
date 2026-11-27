# Этап 2, вариант A: Kafka Connect Iceberg Sink (рецепт)

Цель: тот же топик `dbz.public.orders` пишется в Iceberg **без Spark** — самим Kafka Connect
(connector `org.apache.iceberg.connect.IcebergSinkConnector` из Apache Iceberg 1.6.1).

## 1. Jar-ы в plugins-path Connect

```bash
mkdir -p connect/plugins/iceberg-sink && cd connect/plugins/iceberg-sink
curl -LO https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-kafka-connect-runtime/1.6.1/iceberg-kafka-connect-runtime-1.6.1.jar
curl -LO https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/1.6.1/iceberg-aws-bundle-1.6.1.jar
curl -LO https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-nessie/1.6.1/iceberg-nessie-1.6.1.jar
curl -LO https://repo1.maven.org/maven2/org/projectnessie/nessie-integrations/nessie-client/0.99.0/nessie-client-0.99.0.jar
curl -LO https://repo1.maven.org/maven2/org/projectnessie/nessie-integrations/nessie-model/0.99.0/nessie-model-0.99.0.jar
cd ../../..
```

Runtime-джарник самодостаточен (iceberg-core/parquet/avro внутри). Nessie и AWS — добираем отдельно.
НЕСОВПАДЕНИЕ ЭР: iceberg-nessie 1.6.1 собран против nessie-client 0.77.x — мы подкладываем 0.99.0
(клиент и сервер одной эры). Если увидишь NoSuchMethodError/ClassNotFoundException — замени
nessie-client/nessie-model на 0.77.1 (это компромисс, сервер 0.99 понимает старый клиент v2-API).

## 2. Подключить в compose

В сервис `connect` добавить volume и пересоздать:

```yaml
    volumes:
      - ./connect/plugins/iceberg-sink:/kafka/plugins/iceberg-sink:ro
```

```bash
docker compose up -d connect   # пересоздание с новым volume
curl -s localhost:8083/connector-plugins | python3 -m json.tool | grep -A1 IcebergSink
```

## 3. Регистрация коннектора

```bash
curl -X POST -H 'Content-Type: application/json' localhost:8083/connectors -d @connect/register_iceberg_sink.json
```

Содержимое register_iceberg_sink.json:

```json
{
  "name": "iceberg-sink-orders",
  "config": {
    "connector.class": "org.apache.iceberg.connect.IcebergSinkConnector",
    "topics": "dbz.public.orders",

    "iceberg.catalog.type": "NESSIE",
    "iceberg.catalog.uri": "http://nessie:19120/api/v1",
    "iceberg.catalog.warehouse": "s3://lakehouse/wh",
    "iceberg.catalog.ref": "main",
    "iceberg.catalog.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
    "iceberg.catalog.s3.endpoint": "http://silo:9000",
    "iceberg.catalog.s3.path-style-access": "true",
    "iceberg.catalog.s3.access-key-id": "lakehouse",
    "iceberg.catalog.s3.secret-access-key": "lakehouse123",
    "iceberg.catalog.client.region": "us-east-1",

    "iceberg.tables": "dbz.public.orders=lakehouse.cdc.orders_sink",
    "iceberg.tables.auto-create-enabled": "true",

    "key.converter": "org.apache.kafka.connect.json.JsonConverter",
    "key.converter.schemas.enable": "false",
    "value.converter": "org.apache.kafka.connect.json.JsonConverter",
    "value.converter.schemas.enable": "false",
    "consumer.override.auto.offset.reset": "earliest"
  }
}
```

Таблица `lakehouse.cdc.orders_sink` создастся сама; в append-режиме в неё сыплются строки-конверты
(до/before/after/op) — аналог нашей orders_cdc из варианта B.

## 4. Проверка

```bash
curl -s localhost:8083/connectors/iceberg-sink-orders/status | python3 -m json.tool
# + DML в Postgres, потом:
docker compose exec -T trino trino --catalog iceberg --execute \
  "SELECT op, id, after.status, after.amount FROM cdc.orders_sink ORDER BY lsn"
```

## Апгрейд до "current state" (upsert)

Sink умеет UPSERT: по ключу сообщения (`id` из Kafka key) он делает equality-delete + insert.
Тогда таблица всегда содержит АКТУАЛЬНОЕ состояние строк, как в оригинальном Postgres:

- в Debezium-коннекторе вернуть `tombstones.on.delete` в `true` (дефолт): sink трактует
  tombstone (null-value сообщение с ключом) как DELETE по ключу;
- в sink добавить `"iceberg.tables.upsert-mode-enabled": "true"`.
