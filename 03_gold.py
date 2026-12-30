# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Gold: build a monthly stock summary
# MAGIC Use the same catalog, schema, and prefix as Silver. This notebook rebuilds a managed
# MAGIC Delta table from all current Silver rows, with one row per source, ticker, interval, and month.

# COMMAND ----------

active_catalog, active_schema = spark.sql("SELECT current_catalog(), current_schema()").first()
for name, default in {
    "catalog": active_catalog,
    "schema": active_schema,
    "prefix": "stock_lab",
}.items():
    dbutils.widgets.text(name, default)

# COMMAND ----------

import re

catalog, schema, prefix = (dbutils.widgets.get(k).strip() for k in ("catalog", "schema", "prefix"))
if not all(re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_-]*", x) for x in (catalog, schema, prefix)):
    raise ValueError("Use letters, digits, underscores, or hyphens for catalog, schema, and prefix.")
if catalog.lower() in {"hive_metastore", "spark_catalog"}:
    raise ValueError("Set the catalog widget to the Unity Catalog catalog used in Silver.")

def table(suffix):
    return f"`{catalog}`.`{schema}`.`{prefix}_{suffix}`"

silver, gold = table("silver"), table("gold_monthly")
if not spark.catalog.tableExists(silver):
    raise ValueError(f"Run Silver first with these settings: {silver}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Aggregate the available sessions
# MAGIC `close_change_pct` compares the first and last available closes in each month. It is
# MAGIC null when only one session is available. Months can be partial, and the change
# MAGIC does not include dividends.

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {gold} USING DELTA AS
WITH monthly AS (
  SELECT
    source, symbol, bar_interval, trunc(bar_date, 'MONTH') AS bar_month,
    min(bar_date) AS first_session, max(bar_date) AS last_session,
    count(*) AS observed_sessions,
    min_by(open, bar_date) AS first_open,
    max(high) AS period_high,
    min(low) AS period_low,
    min_by(close, bar_date) AS first_close,
    max_by(close, bar_date) AS last_close,
    sum(volume) AS total_volume
  FROM {silver}
  GROUP BY source, symbol, bar_interval, trunc(bar_date, 'MONTH')
)
SELECT *,
  CASE WHEN observed_sessions > 1
    THEN 100.0 * (last_close / first_close - 1.0)
  END AS close_change_pct
FROM monthly
""")

summary = spark.table(gold)
covered = summary.agg({"observed_sessions": "sum"}).first()[0] or 0
assert covered == spark.table(silver).count(), "Gold session counts do not reconcile to Silver."
print(f"Gold contains {summary.count()} monthly rows covering {covered} Silver bars.")
display(summary.orderBy("source", "symbol", "bar_month"))

# COMMAND ----------

crossovers = table("gold_crossovers")
spark.sql(f"""
CREATE OR REPLACE TABLE {crossovers} USING DELTA AS
WITH sma AS (
  SELECT source, symbol, bar_interval, bar_date,
    row_number() OVER (PARTITION BY source, symbol, bar_interval ORDER BY bar_date) AS n,
    avg(close) OVER (PARTITION BY source, symbol, bar_interval ORDER BY bar_date
                     ROWS BETWEEN 49 PRECEDING AND CURRENT ROW) AS sma_50,
    avg(close) OVER (PARTITION BY source, symbol, bar_interval ORDER BY bar_date
                     ROWS BETWEEN 199 PRECEDING AND CURRENT ROW) AS sma_200
  FROM {silver}
), pairs AS (
  SELECT *,
    lag(sma_50)  OVER (PARTITION BY source, symbol, bar_interval ORDER BY bar_date) AS prev_50,
    lag(sma_200) OVER (PARTITION BY source, symbol, bar_interval ORDER BY bar_date) AS prev_200
  FROM sma
), signals AS (
  SELECT *, CASE
    WHEN prev_50 <= prev_200 AND sma_50 > sma_200 THEN 'golden_cross'
    WHEN prev_50 >= prev_200 AND sma_50 < sma_200 THEN 'death_cross'
  END AS signal_type
  FROM pairs WHERE n >= 201
)
SELECT source, symbol, bar_interval, bar_date, sma_50, sma_200, signal_type
FROM signals WHERE signal_type IS NOT NULL
""")
display(spark.table(crossovers).orderBy("symbol", "bar_date"))
