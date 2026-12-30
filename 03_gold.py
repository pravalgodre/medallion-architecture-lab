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

from stock_rules import crossovers, monthly_rollup

catalog, schema, prefix = (dbutils.widgets.get(k).strip() for k in ("catalog", "schema", "prefix"))
if not all(re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_-]*", x) for x in (catalog, schema, prefix)):
    raise ValueError("Use letters, digits, underscores, or hyphens for catalog, schema, and prefix.")
if catalog.lower() in {"hive_metastore", "spark_catalog"}:
    raise ValueError("Set the catalog widget to the Unity Catalog catalog used in Silver.")

def table(suffix):
    return f"`{catalog}`.`{schema}`.`{prefix}_{suffix}`"

silver, gold, gold_crossovers = (table(s) for s in ("silver", "gold_monthly", "gold_crossovers"))
if not spark.catalog.tableExists(silver):
    raise ValueError(f"Run Silver first with these settings: {silver}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Aggregate the available sessions
# MAGIC `close_change_pct` compares the first and last available closes in each month. It is
# MAGIC null when only one session is available. Months can be partial, and the change
# MAGIC does not include dividends.

# COMMAND ----------

(monthly_rollup(spark.table(silver)).write.format("delta").mode("overwrite")
 .option("overwriteSchema", "true").saveAsTable(gold))

summary = spark.table(gold)
covered = summary.agg({"observed_sessions": "sum"}).first()[0] or 0
assert covered == spark.table(silver).count(), "Gold session counts do not reconcile to Silver."
print(f"Gold contains {summary.count()} monthly rows covering {covered} Silver bars.")
display(summary.orderBy("source", "symbol", "bar_month"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Publish crossover signals
# MAGIC Compare the 50- and 200-session averages of `close` with the previous observed session.
# MAGIC The table is written even when there are no events.

# COMMAND ----------

(crossovers(spark.table(silver)).write.format("delta").mode("overwrite")
 .option("overwriteSchema", "true").saveAsTable(gold_crossovers))

signals = spark.table(gold_crossovers)
print(f"Crossover events: {signals.count()}")
display(signals.orderBy("source", "symbol", "bar_date"))
