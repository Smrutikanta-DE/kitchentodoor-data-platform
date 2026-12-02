# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: order KPIs (business-ready tables)
# MAGIC
# MAGIC Builds from `workspace.silver.order_events`:
# MAGIC
# MAGIC | Table | One row per | Answers |
# MAGIC |---|---|---|
# MAGIC | `workspace.gold.fact_orders` | order | The full story of each order: every step's time, status, amount |
# MAGIC | `workspace.gold.daily_city_kpis` | day + city | Orders, cancellations, revenue |
# MAGIC | `workspace.gold.delivery_performance` | day + city | How long cooking and delivery take; share of orders within the 60-minute target |
# MAGIC | `workspace.gold.restaurant_performance` | restaurant | Orders, cancellations, revenue, cooking time |
# MAGIC
# MAGIC **Business day = Indian date (IST).** Silver stores times in UTC; Gold converts to IST because that is how the business reads its numbers.
# MAGIC
# MAGIC Full refresh each run, then tests (the last cell fails the job if a number does not add up).

# COMMAND ----------

# Settings
from pyspark.sql import functions as F

SILVER_TABLE = "workspace.silver.order_events"
FACT_ORDERS = "workspace.gold.fact_orders"
DAILY_CITY_KPIS = "workspace.gold.daily_city_kpis"
DELIVERY_PERFORMANCE = "workspace.gold.delivery_performance"
RESTAURANT_PERFORMANCE = "workspace.gold.restaurant_performance"

BUSINESS_TIMEZONE = "Asia/Kolkata"
DELIVERY_TARGET_MINUTES = 60      # an order delivered within this many minutes meets the target

# Make the time zone explicit, so the conversion below behaves the same everywhere
spark.conf.set("spark.sql.session.timeZone", "UTC")

# COMMAND ----------

# Setup (safe to re-run)
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.gold COMMENT 'Business-ready tables and KPIs'")

# COMMAND ----------

# 1. fact_orders: turn "one row per event" into "one row per order"
silver = spark.table(SILVER_TABLE)


def time_of(event_type):
    """The time this order reached the given step (null if that step was never recorded)."""
    return F.min(F.when(F.col("event_type") == event_type, F.col("event_ts")))


def value_at(column, event_type):
    """A column's value taken from the given step's event."""
    return F.first(F.when(F.col("event_type") == event_type, F.col(column)), ignorenulls=True)


def minutes_between(start, end):
    return F.round((F.col(end).cast("long") - F.col(start).cast("long")) / 60, 1)


orders = (
    silver.groupBy("order_id")
    .agg(
        value_at("customer_id", "ORDER_PLACED").alias("customer_id"),
        value_at("restaurant_id", "ORDER_PLACED").alias("restaurant_id"),
        value_at("city", "ORDER_PLACED").alias("city"),
        value_at("payment_method", "ORDER_PLACED").alias("payment_method"),
        value_at("order_amount", "ORDER_PLACED").alias("order_amount"),
        value_at("delivery_fee", "ORDER_PLACED").alias("delivery_fee"),
        F.first("rider_id", ignorenulls=True).alias("rider_id"),
        value_at("cancel_reason", "ORDER_CANCELLED").alias("cancel_reason"),
        time_of("ORDER_PLACED").alias("placed_ts"),
        time_of("ORDER_ACCEPTED").alias("accepted_ts"),
        time_of("ORDER_PREPARED").alias("prepared_ts"),
        time_of("ORDER_PICKED_UP").alias("picked_up_ts"),
        time_of("ORDER_DELIVERED").alias("delivered_ts"),
        time_of("ORDER_CANCELLED").alias("cancelled_ts"),
    )
)

# An order we never saw being placed cannot be reported on (its ORDER_PLACED event is in quarantine)
fact_orders = (
    orders.filter(F.col("placed_ts").isNotNull())
    .withColumn(
        "status",
        F.when(F.col("delivered_ts").isNotNull(), "DELIVERED")
         .when(F.col("cancelled_ts").isNotNull(), "CANCELLED")
         .otherwise("IN_PROGRESS"),
    )
    # UTC -> Indian time, then keep the date: this is the business day
    .withColumn("order_date", F.to_date(F.from_utc_timestamp("placed_ts", BUSINESS_TIMEZONE)))
    .withColumn("prep_minutes", minutes_between("accepted_ts", "prepared_ts"))
    .withColumn("delivery_minutes", minutes_between("picked_up_ts", "delivered_ts"))
    .withColumn("total_minutes", minutes_between("placed_ts", "delivered_ts"))
)

fact_orders.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(FACT_ORDERS)
fact = spark.table(FACT_ORDERS)
print(f"{FACT_ORDERS}: {fact.count()} orders")

# COMMAND ----------

# 2. daily_city_kpis: orders, cancellations and revenue per day and city
is_delivered = F.col("status") == "DELIVERED"
is_cancelled = F.col("status") == "CANCELLED"

daily_city_kpis = (
    fact.groupBy("order_date", "city")
    .agg(
        F.count("*").alias("orders_placed"),
        F.sum(F.when(is_delivered, 1).otherwise(0)).alias("orders_delivered"),
        F.sum(F.when(is_cancelled, 1).otherwise(0)).alias("orders_cancelled"),
        F.sum(F.when(is_delivered, F.col("order_amount")).otherwise(0)).alias("revenue_inr"),   # delivered orders only
    )
    .withColumn("cancellation_rate", F.round(F.col("orders_cancelled") / F.col("orders_placed"), 4))
    .withColumn(
        "avg_order_value_inr",
        F.when(F.col("orders_delivered") > 0, F.round(F.col("revenue_inr") / F.col("orders_delivered"), 2)),
    )
)
daily_city_kpis.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(DAILY_CITY_KPIS)

# COMMAND ----------

# 3. delivery_performance: how fast are we? (delivered orders only)
delivery_performance = (
    fact.filter(is_delivered)
    .groupBy("order_date", "city")
    .agg(
        F.count("*").alias("orders_delivered"),
        F.round(F.avg("prep_minutes"), 1).alias("avg_prep_minutes"),
        F.round(F.avg("delivery_minutes"), 1).alias("avg_delivery_minutes"),
        F.round(F.avg("total_minutes"), 1).alias("avg_total_minutes"),
        F.round(F.percentile_approx("total_minutes", 0.9), 1).alias("p90_total_minutes"),
        F.round(F.avg((F.col("total_minutes") <= DELIVERY_TARGET_MINUTES).cast("int")), 4).alias("pct_within_target"),
    )
)
delivery_performance.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(DELIVERY_PERFORMANCE)

# COMMAND ----------

# 4. restaurant_performance: which restaurants do well, and which struggle?
restaurant_performance = (
    fact.groupBy("restaurant_id")
    .agg(
        F.count("*").alias("orders_placed"),
        F.sum(F.when(is_delivered, 1).otherwise(0)).alias("orders_delivered"),
        F.sum(F.when(is_cancelled, 1).otherwise(0)).alias("orders_cancelled"),
        F.sum(F.when(F.col("cancel_reason") == "RESTAURANT_BUSY", 1).otherwise(0)).alias("cancelled_restaurant_busy"),
        F.sum(F.when(is_delivered, F.col("order_amount")).otherwise(0)).alias("revenue_inr"),
        F.round(F.avg("prep_minutes"), 1).alias("avg_prep_minutes"),
    )
    .withColumn("cancellation_rate", F.round(F.col("orders_cancelled") / F.col("orders_placed"), 4))
)
restaurant_performance.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(RESTAURANT_PERFORMANCE)
print("Gold tables written")

# COMMAND ----------

# 5. Tests. If any assertion fails, this cell fails, and so does the job that runs it.
fact = spark.table(FACT_ORDERS)
kpis = spark.table(DAILY_CITY_KPIS)
fact_count = fact.count()

placed_events = spark.table(SILVER_TABLE).filter(F.col("event_type") == "ORDER_PLACED").count()
orders_in_silver = spark.table(SILVER_TABLE).select("order_id").distinct().count()
print(f"Orders in fact_orders                          : {fact_count}")
print(f"Orders in Silver without a PLACED event (left out): {orders_in_silver - fact_count}")
print("Orders by status:", {r["status"]: r["count"] for r in fact.groupBy("status").count().collect()})

# Test 1: one row per order, and every ORDER_PLACED event became exactly one order
assert fact.select("order_id").distinct().count() == fact_count, "fact_orders has duplicate order_ids"
assert fact_count == placed_events, "fact_orders does not match the ORDER_PLACED events in Silver"

# Test 2: the KPI table covers every order, and its revenue equals the revenue in fact_orders
assert kpis.agg(F.sum("orders_placed")).first()[0] == fact_count, "daily_city_kpis lost or invented orders"
fact_revenue = fact.filter(F.col("status") == "DELIVERED").agg(F.sum("order_amount")).first()[0]
assert kpis.agg(F.sum("revenue_inr")).first()[0] == fact_revenue, "daily_city_kpis revenue does not match fact_orders"

# Test 3: statuses add up, and rates are real percentages
assert kpis.filter(F.col("orders_delivered") + F.col("orders_cancelled") > F.col("orders_placed")).count() == 0, \
    "More delivered + cancelled orders than placed orders"
assert kpis.filter((F.col("cancellation_rate") < 0) | (F.col("cancellation_rate") > 1)).count() == 0, \
    "cancellation_rate outside 0 to 1"

# Test 4: no step took negative time
for minutes_column in ["prep_minutes", "delivery_minutes", "total_minutes"]:
    assert fact.filter(F.col(minutes_column) < 0).count() == 0, f"Negative {minutes_column}"

print("\nAll Gold tests passed")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Daily KPIs per city (latest days first)
# MAGIC SELECT * FROM workspace.gold.daily_city_kpis ORDER BY order_date DESC, city

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Delivery speed per city and day
# MAGIC SELECT * FROM workspace.gold.delivery_performance ORDER BY order_date DESC, city

# COMMAND ----------

# MAGIC %sql
# MAGIC -- The 5 restaurants with the highest cancellation rate (at least 20 orders)
# MAGIC SELECT * FROM workspace.gold.restaurant_performance
# MAGIC WHERE orders_placed >= 20
# MAGIC ORDER BY cancellation_rate DESC
# MAGIC LIMIT 5
