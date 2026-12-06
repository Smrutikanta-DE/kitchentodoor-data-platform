# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze (streaming): order events (Azure Event Hubs → Delta)
# MAGIC
# MAGIC The streaming twin of `01_bronze_order_events`. Instead of daily files, it reads events that were sent to the Event Hubs hub `orders`.
# MAGIC
# MAGIC 1. **Check**: the Event Hubs address can be reached from Databricks, and the key is in the secret scope.
# MAGIC 2. **Read**: Spark reads the hub through its Kafka-compatible endpoint, as a stream.
# MAGIC 3. **Load**: each event is appended, unchanged, to the **same** Bronze table as the batch path: `workspace.bronze.order_events_raw`.
# MAGIC
# MAGIC **Same rule as batch Bronze:** keep the data exactly as received, plus where and when it came from. For streamed events, `source_file` holds the hub, partition and offset (the event's exact position in the hub).
# MAGIC
# MAGIC **Micro-batch:** `availableNow` reads everything that arrived since the last run, then stops. The checkpoint remembers the position, so each event is loaded once.
# MAGIC
# MAGIC **Duplicates:** Event Hubs delivers at least once, so an event can arrive twice. Silver already removes duplicates by `event_id`, so nothing else is needed here.

# COMMAND ----------

# Settings
NAMESPACE = "ehns-kitchentodoor-dev"
EVENT_HUB = "orders"

SECRET_SCOPE = "kitchentodoor"
SECRET_KEY = "eventhub-listen-connection-string"

CHECKPOINT = "/Volumes/workspace/bronze/checkpoints/order_events_stream"
TARGET_TABLE = "workspace.bronze.order_events_raw"      # same table as the batch path

BOOTSTRAP_SERVER = f"{NAMESPACE}.servicebus.windows.net:9093"      # Event Hubs speaks the Kafka protocol on port 9093

# COMMAND ----------

# 1. Check: can we reach Event Hubs, and is the key stored?
import socket

connection_string = dbutils.secrets.get(scope=SECRET_SCOPE, key=SECRET_KEY)     # shows [REDACTED] if printed

host, port = BOOTSTRAP_SERVER.split(":")
try:
    socket.create_connection((host, int(port)), timeout=10).close()
    print(f"Reached {BOOTSTRAP_SERVER}")
except OSError as error:
    raise RuntimeError(f"Cannot reach {BOOTSTRAP_SERVER} from this compute: {error}")

# COMMAND ----------

# 2. Read the hub as a stream
from pyspark.sql import functions as F

# Event Hubs accepts the Kafka protocol: the username is the fixed text $ConnectionString and the password is the key.
# "kafkashaded..." is the name Databricks gives its built-in copy of the Kafka login class.
jaas_config = (
    "kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required "
    f'username="$ConnectionString" password="{connection_string}";'
)


def to_bronze_rows(kafka_df):
    """Turn Kafka rows (binary value, partition, offset) into Bronze rows: the same three columns as the batch path."""
    return kafka_df.select(
        F.col("value").cast("string").alias("raw_payload"),                      # the event JSON, untouched
        F.concat(
            F.lit(f"eventhubs://{EVENT_HUB}/partition="), F.col("partition").cast("string"),
            F.lit("/offset="), F.col("offset").cast("string"),
        ).alias("source_file"),                                                  # where in the hub it came from
        F.current_timestamp().alias("ingested_at"),                              # when this run loaded it
    )


hub_stream = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", BOOTSTRAP_SERVER)
    .option("subscribe", EVENT_HUB)                                  # the hub is the "topic"
    .option("kafka.security.protocol", "SASL_SSL")
    .option("kafka.sasl.mechanism", "PLAIN")
    .option("kafka.sasl.jaas.config", jaas_config)
    .option("startingOffsets", "earliest")                           # first run only; later runs continue from the checkpoint
    .option("failOnDataLoss", "false")                               # events older than the hub's retention are gone: carry on
    .load()
)
bronze_stream = to_bronze_rows(hub_stream)

# COMMAND ----------

# 3. Load: append new events to the Bronze table
rows_before = spark.table(TARGET_TABLE).count() if spark.catalog.tableExists(TARGET_TABLE) else 0

query = (
    bronze_stream.writeStream
    .option("checkpointLocation", CHECKPOINT)   # remembers the position in each partition
    .trigger(availableNow=True)                 # load everything new, then stop
    .toTable(TARGET_TABLE)
)
query.awaitTermination()

rows_after = spark.table(TARGET_TABLE).count()
print(f"Loaded {rows_after - rows_before} new rows into {TARGET_TABLE} (total now {rows_after})")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Check: streamed events per hub partition (source_file shows partition and offset)
# MAGIC SELECT
# MAGIC   regexp_extract(source_file, 'partition=([0-9]+)', 1) AS partition,
# MAGIC   COUNT(*) AS events,
# MAGIC   MIN(CAST(regexp_extract(source_file, 'offset=([0-9]+)', 1) AS BIGINT)) AS first_offset,
# MAGIC   MAX(CAST(regexp_extract(source_file, 'offset=([0-9]+)', 1) AS BIGINT)) AS last_offset
# MAGIC FROM workspace.bronze.order_events_raw
# MAGIC WHERE source_file LIKE 'eventhubs://%'
# MAGIC GROUP BY 1
# MAGIC ORDER BY 1

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Peek at a few streamed rows
# MAGIC SELECT raw_payload, source_file, ingested_at
# MAGIC FROM workspace.bronze.order_events_raw
# MAGIC WHERE source_file LIKE 'eventhubs://%'
# MAGIC LIMIT 5
