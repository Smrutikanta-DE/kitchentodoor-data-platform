# Databricks notebook source
# MAGIC %md
# MAGIC # Silver: order events (clean, deduplicated, validated)
# MAGIC
# MAGIC Reads the raw lines from `workspace.bronze.order_events_raw` and produces two tables:
# MAGIC
# MAGIC | Table | Contains |
# MAGIC |---|---|
# MAGIC | `workspace.silver.order_events` | Events that passed **every** rule of the data contract, one row per `event_id`, with proper column types |
# MAGIC | `workspace.silver.order_events_quarantine` | Events that broke at least one rule, kept with the list of broken rules (nothing is thrown away) |
# MAGIC
# MAGIC **How it runs:** Silver is rebuilt from Bronze every run (full refresh). Bronze is the source of truth, so Silver can always be recreated, and a change to a rule is applied to all history at once.
# MAGIC
# MAGIC **Final cell:** a reconciliation test checks that every Bronze row is accounted for: `bronze = silver + quarantine + duplicates removed`.

# COMMAND ----------

# Settings
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import (ArrayType, DecimalType, IntegerType, StringType, StructField, StructType)

BRONZE_TABLE = "workspace.bronze.order_events_raw"
SILVER_TABLE = "workspace.silver.order_events"
QUARANTINE_TABLE = "workspace.silver.order_events_quarantine"

# Allowed values, taken from data_contracts/order_events_contract.md
EVENT_TYPES = ["ORDER_PLACED", "ORDER_ACCEPTED", "ORDER_PREPARED", "ORDER_PICKED_UP", "ORDER_DELIVERED", "ORDER_CANCELLED"]
CITIES = ["Bhubaneswar", "Bengaluru", "Hyderabad", "Pune", "Kolkata"]
PAYMENT_METHODS = ["UPI", "CARD", "COD", "WALLET"]
CANCEL_REASONS = ["CUSTOMER_CHANGED_MIND", "RESTAURANT_BUSY", "PAYMENT_FAILED", "NO_RIDER"]

# COMMAND ----------

# Setup (safe to re-run)
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.silver COMMENT 'Cleaned, deduplicated, validated data'")

# COMMAND ----------

# 1. Parse: turn each raw JSON line into real columns.
# Money uses DECIMAL(12,2), not float: floats cannot store values like 0.10 exactly.
EVENT_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("event_type", StringType()),
    StructField("event_ts", StringType()),          # kept as text for now; converted safely in step 3
    StructField("schema_version", StringType()),
    StructField("order_id", StringType()),
    StructField("customer_id", StringType()),
    StructField("restaurant_id", StringType()),
    StructField("rider_id", StringType()),
    StructField("city", StringType()),
    StructField("items", ArrayType(StructType([
        StructField("item_id", StringType()),
        StructField("quantity", IntegerType()),
        StructField("unit_price", DecimalType(12, 2)),
    ]))),
    StructField("order_amount", DecimalType(12, 2)),
    StructField("delivery_fee", DecimalType(12, 2)),
    StructField("payment_method", StringType()),
    StructField("cancel_reason", StringType()),
])

bronze = spark.table(BRONZE_TABLE)

# from_json never crashes on bad JSON: it returns empty (null) fields instead
parsed = (
    bronze
    .withColumn("e", F.from_json("raw_payload", EVENT_SCHEMA))
    .select("raw_payload", "source_file", "ingested_at", "e.*")
)

# Rows with no event_id are unreadable (or missing their ID): straight to quarantine
unreadable = parsed.filter(F.col("event_id").isNull())
identified = parsed.filter(F.col("event_id").isNotNull())

# COMMAND ----------

# 2. Deduplicate: keep one row per event_id (the first one that reached Bronze)
first_seen = Window.partitionBy("event_id").orderBy("ingested_at", "source_file")
unique = (
    identified
    .withColumn("_rank", F.row_number().over(first_seen))
    .filter(F.col("_rank") == 1)
    .drop("_rank")
)

duplicates_removed = identified.count() - identified.select("event_id").distinct().count()
print(f"Duplicate events removed: {duplicates_removed}")

# COMMAND ----------

# 3. Validate: one rule per line, straight from the data contract.
# A rule that cannot be checked (value is null) counts as FAILED.
def broken(rule_passes, message, only_for=None):
    """Returns `message` when the rule fails (or cannot be checked); otherwise null."""
    failed = F.coalesce(~rule_passes, F.lit(True))
    if only_for:
        failed = failed & (F.col("event_type") == only_for)   # rule applies to this event type only
    return F.when(failed, F.lit(message))


# Sum of quantity x unit_price over the items of an order
items_total = F.aggregate(
    "items",
    F.lit(0).cast("decimal(18,2)"),
    lambda total, item: (total + item["quantity"] * item["unit_price"]).cast("decimal(18,2)"),
)

# try_cast returns null (instead of crashing) when the text is not a valid timestamp; 'Z' means UTC
event_ts = F.expr("try_cast(event_ts AS TIMESTAMP)")

rules = F.array(
    # Rules for every event
    broken(F.col("event_type").isin(EVENT_TYPES), "event_type not allowed"),
    broken(event_ts.isNotNull(), "event_ts is not a valid UTC timestamp"),
    broken(F.col("schema_version") == "1.0", "schema_version is not 1.0"),
    broken(F.col("order_id").rlike(r"^ORD-[0-9]{8}$"), "order_id has the wrong format"),
    broken(F.col("customer_id").rlike(r"^CUST-[0-9]{6}$"), "customer_id has the wrong format"),
    broken(F.col("restaurant_id").rlike(r"^REST-[0-9]{4}$"), "restaurant_id has the wrong format"),
    broken(F.col("city").isin(CITIES), "city is missing or not allowed"),
    # ORDER_PLACED only
    broken(F.size("items") > 0, "items are missing", "ORDER_PLACED"),
    broken(F.col("order_amount").isNotNull(), "order_amount is missing", "ORDER_PLACED"),
    broken(F.col("order_amount") >= 0, "order_amount is negative", "ORDER_PLACED"),
    broken((F.col("order_amount") < 0) | (F.col("order_amount") == items_total),
           "order_amount does not match the items", "ORDER_PLACED"),
    broken(F.col("delivery_fee") >= 0, "delivery_fee is missing or negative", "ORDER_PLACED"),
    broken(F.col("payment_method").isin(PAYMENT_METHODS), "payment_method not allowed", "ORDER_PLACED"),
    # ORDER_CANCELLED only
    broken(F.col("cancel_reason").isin(CANCEL_REASONS), "cancel_reason not allowed", "ORDER_CANCELLED"),
    # Rider must be known once the order is picked up
    broken(F.col("rider_id").isNotNull(), "rider_id is missing", "ORDER_PICKED_UP"),
    broken(F.col("rider_id").isNotNull(), "rider_id is missing", "ORDER_DELIVERED"),
)

checked = (
    unique
    .withColumn("failed_rules", F.filter(rules, lambda r: r.isNotNull()))   # keep only the broken rules
    .withColumn("event_ts_utc", event_ts)
)

# COMMAND ----------

# 4. Split into Silver (all rules passed) and quarantine (something broken), then write both
silver = (
    checked.filter(F.size("failed_rules") == 0)
    .select(
        "event_id", "event_type",
        F.col("event_ts_utc").alias("event_ts"),            # now a real timestamp
        "order_id", "customer_id", "restaurant_id", "rider_id", "city",
        "items", "order_amount", "delivery_fee", "payment_method", "cancel_reason",
        "source_file", "ingested_at",
        F.current_timestamp().alias("silver_processed_at"),
    )
)

quarantine_columns = ["event_id", "event_type", "order_id", "raw_payload", "source_file", "ingested_at", "failed_rules"]
quarantine = (
    checked.filter(F.size("failed_rules") > 0).select(*quarantine_columns)
    .unionByName(
        unreadable.select("event_id", "event_type", "order_id", "raw_payload", "source_file", "ingested_at")
        .withColumn("failed_rules", F.array(F.lit("event_id is missing or the JSON is unreadable")))
        .select(*quarantine_columns)
    )
    .withColumn("quarantined_at", F.current_timestamp())
)

# Databricks tables are Delta by default. "overwrite" replaces the table, so a rerun never duplicates rows.
silver.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(SILVER_TABLE)
quarantine.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(QUARANTINE_TABLE)
print(f"Written: {SILVER_TABLE} and {QUARANTINE_TABLE}")

# COMMAND ----------

# 5. Tests. If any assertion fails, this cell fails, and so does the job that runs it.
bronze_rows = spark.table(BRONZE_TABLE).count()
silver_rows = spark.table(SILVER_TABLE).count()
quarantine_rows = spark.table(QUARANTINE_TABLE).count()

print(f"Bronze rows            : {bronze_rows}")
print(f"  Silver (clean)       : {silver_rows}")
print(f"  Quarantine           : {quarantine_rows}")
print(f"  Duplicates removed   : {duplicates_removed}")

# Test 1: reconciliation. Every Bronze row must be accounted for.
assert bronze_rows == silver_rows + quarantine_rows + duplicates_removed, \
    "Rows are missing or invented: bronze != silver + quarantine + duplicates"

# Test 2: no duplicate event_id in Silver
distinct_ids = spark.table(SILVER_TABLE).select("event_id").distinct().count()
assert distinct_ids == silver_rows, "Silver contains duplicate event_ids"

# Test 3: Silver contains nothing that breaks a contract rule
silver_table = spark.table(SILVER_TABLE)
assert silver_table.filter(~F.col("event_type").isin(EVENT_TYPES)).count() == 0, "Unknown event_type in Silver"
assert silver_table.filter(F.col("city").isNull()).count() == 0, "Missing city in Silver"
assert silver_table.filter(F.col("order_amount") < 0).count() == 0, "Negative order_amount in Silver"
assert silver_table.filter(F.col("event_ts").isNull()).count() == 0, "Missing event_ts in Silver"

print("\nAll Silver tests passed")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Why were events quarantined? One row per broken rule.
# MAGIC SELECT rule, COUNT(*) AS events
# MAGIC FROM (SELECT explode(failed_rules) AS rule FROM workspace.silver.order_events_quarantine)
# MAGIC GROUP BY rule
# MAGIC ORDER BY events DESC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Clean events by type
# MAGIC SELECT event_type, COUNT(*) AS events
# MAGIC FROM workspace.silver.order_events
# MAGIC GROUP BY event_type
# MAGIC ORDER BY events DESC
