# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze: order events (ADLS landing → Delta)
# MAGIC
# MAGIC 1. **Setup**: create the schemas and volumes (safe to re-run).
# MAGIC 2. **Copy**: copy new files from the Azure `landing` container into a Databricks volume.
# MAGIC 3. **Load**: Auto Loader reads only the new files and appends their lines, unchanged, to `workspace.bronze.order_events_raw`.
# MAGIC
# MAGIC **Bronze rule:** keep the data exactly as received, plus where and when it came from. No cleaning here.

# COMMAND ----------

# MAGIC %pip install azure-storage-file-datalake==12.26.1

# COMMAND ----------

# Restart Python so the library installed above can be imported
dbutils.library.restartPython()

# COMMAND ----------

# Settings
STORAGE_ACCOUNT = "stkitchentodoordev"
CONTAINER = "landing"
SOURCE_FOLDER = "order_events"            # folder inside the landing container

SECRET_SCOPE = "kitchentodoor"
SECRET_KEY = "landing-sas-token"

RAW_VOLUME_DIR = "/Volumes/workspace/bronze/raw_files"
CHECKPOINT = "/Volumes/workspace/bronze/checkpoints/order_events_raw"
TARGET_TABLE = "workspace.bronze.order_events_raw"

# COMMAND ----------

# 1. Setup: schemas (one per medallion layer) and volumes. IF NOT EXISTS makes this safe to re-run.
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.bronze COMMENT 'Raw data, stored exactly as received'")
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.silver COMMENT 'Cleaned, deduplicated, validated data'")
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.gold   COMMENT 'Business-ready tables and KPIs'")
spark.sql("CREATE VOLUME IF NOT EXISTS workspace.bronze.raw_files   COMMENT 'Copies of files from the ADLS landing container'")
spark.sql("CREATE VOLUME IF NOT EXISTS workspace.bronze.checkpoints COMMENT 'Auto Loader checkpoints'")
print("Schemas and volumes are ready")

# COMMAND ----------

# 2. Copy new files from Azure landing into the volume
import os

from azure.storage.filedatalake import FileSystemClient

sas_token = dbutils.secrets.get(scope=SECRET_SCOPE, key=SECRET_KEY)   # shows [REDACTED] if printed

landing = FileSystemClient(
    account_url=f"https://{STORAGE_ACCOUNT}.dfs.core.windows.net",
    file_system_name=CONTAINER,
    credential=sas_token,
)

copied, skipped = 0, 0
for path in landing.get_paths(path=SOURCE_FOLDER, recursive=True):
    if path.is_directory or not path.name.endswith(".jsonl"):
        continue
    target = f"{RAW_VOLUME_DIR}/{path.name}"          # keep the same folder structure
    if os.path.exists(target):
        skipped += 1                                  # already copied in an earlier run
        continue
    os.makedirs(os.path.dirname(target), exist_ok=True)
    content = landing.get_file_client(path.name).download_file().readall()
    with open(target, "wb") as f:
        f.write(content)
    copied += 1
    print(f"Copied {path.name}")

print(f"\nCopied {copied} new files, skipped {skipped} already copied")

# COMMAND ----------

# 3. Load new files into the Bronze table with Auto Loader
from pyspark.sql import functions as F

bronze_stream = (
    spark.readStream
    .format("cloudFiles")                       # Auto Loader: only picks up files it hasn't seen
    .option("cloudFiles.format", "text")        # read each line as plain text: no parsing in Bronze
    .option("cloudFiles.partitionColumns", "")  # don't turn folders like date=2026-12-01 into columns
    .load(f"{RAW_VOLUME_DIR}/{SOURCE_FOLDER}/")
    .select(
        F.col("value").alias("raw_payload"),                  # the event JSON, untouched
        F.col("_metadata.file_path").alias("source_file"),    # which file the line came from
        F.current_timestamp().alias("ingested_at"),           # when this run loaded it
    )
)

# Count rows before loading, so we can report exactly how many were added
rows_before = spark.table(TARGET_TABLE).count() if spark.catalog.tableExists(TARGET_TABLE) else 0

query = (
    bronze_stream.writeStream
    .option("checkpointLocation", CHECKPOINT)   # remembers which files are already loaded
    .trigger(availableNow=True)                 # load everything new, then stop
    .toTable(TARGET_TABLE)
)
query.awaitTermination()

rows_after = spark.table(TARGET_TABLE).count()
print(f"Loaded {rows_after - rows_before} new rows into {TARGET_TABLE} (total now {rows_after})")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Check: rows per source file
# MAGIC SELECT source_file, COUNT(*) AS rows, MIN(ingested_at) AS first_loaded
# MAGIC FROM workspace.bronze.order_events_raw
# MAGIC GROUP BY source_file
# MAGIC ORDER BY source_file

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Peek at a few raw rows
# MAGIC SELECT raw_payload, source_file, ingested_at
# MAGIC FROM workspace.bronze.order_events_raw
# MAGIC LIMIT 5
