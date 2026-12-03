-- KitchenToDoor dashboard: one query per dashboard dataset.
-- Each query reads Gold tables (the quarantine table feeds the data quality panel for the data team).
-- Paste each one into a new dataset in the Databricks AI/BI dashboard, using the dataset name shown.


-- Dataset: kpi_summary   (4 counters at the top)
SELECT
  SUM(orders_placed)    AS orders_placed,
  SUM(orders_delivered) AS orders_delivered,
  SUM(orders_cancelled) AS orders_cancelled,
  ROUND(100 * SUM(orders_cancelled) / NULLIF(SUM(orders_placed), 0), 1) AS cancellation_pct,
  SUM(revenue_inr)      AS revenue_inr,
  ROUND(SUM(revenue_inr) / NULLIF(SUM(orders_delivered), 0), 0)         AS avg_order_value_inr
FROM workspace.gold.daily_city_kpis;


-- Dataset: daily_trend   (line chart: orders per day)
SELECT
  order_date,
  SUM(orders_placed)    AS orders_placed,
  SUM(orders_delivered) AS orders_delivered,
  SUM(orders_cancelled) AS orders_cancelled,
  SUM(revenue_inr)      AS revenue_inr
FROM workspace.gold.daily_city_kpis
GROUP BY order_date
ORDER BY order_date;


-- Dataset: city_summary   (bar chart: revenue by city)
SELECT
  city,
  SUM(orders_placed) AS orders_placed,
  SUM(revenue_inr)   AS revenue_inr,
  ROUND(100 * SUM(orders_cancelled) / NULLIF(SUM(orders_placed), 0), 1) AS cancellation_pct
FROM workspace.gold.daily_city_kpis
GROUP BY city
ORDER BY revenue_inr DESC;


-- Dataset: delivery_speed   (line chart: average minutes from order to delivery, one line per city)
SELECT
  order_date,
  city,
  avg_total_minutes,
  ROUND(100 * pct_within_target, 1) AS pct_within_60_min
FROM workspace.gold.delivery_performance
ORDER BY order_date, city;


-- Dataset: restaurant_watchlist   (table: restaurants with the highest cancellation rate)
SELECT
  restaurant_id,
  orders_placed,
  orders_cancelled,
  ROUND(100 * cancellation_rate, 1) AS cancellation_pct,
  cancelled_restaurant_busy
FROM workspace.gold.restaurant_performance
WHERE orders_placed >= 20
ORDER BY cancellation_rate DESC, orders_placed DESC
LIMIT 10;


-- Dataset: data_quality   (bar chart: why events were quarantined)
SELECT rule, COUNT(*) AS events
FROM (SELECT explode(failed_rules) AS rule FROM workspace.silver.order_events_quarantine)
GROUP BY rule
ORDER BY events DESC;
