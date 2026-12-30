# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Evidence: published tables and replay
# MAGIC Read-only. Set the same `catalog`, `schema`, and `prefix` as the job, and the `batch_id` Bronze printed.
# MAGIC Run it once after the job and again after the replay, then compare the last table.

# COMMAND ----------

for name, default in {"catalog": "workspace", "schema": "default", "prefix": "spark_hw1",
                      "batch_id": "0c7c0ea2bd6b7d2c74273391b435a15cb9addd3da6165f329f95141d57a395ec", "symbol": "AAPL", "month": "2025-06-01"}.items():
    dbutils.widgets.text(name, default)

# COMMAND ----------

from pyspark.sql import functions as F

from stock_rules import KEY, sma_history, zero_volume_count

catalog, schema, prefix, batch_id, symbol, month = (
    dbutils.widgets.get(k).strip() for k in ("catalog", "schema", "prefix", "batch_id", "symbol", "month"))
if not batch_id:
    raise ValueError("Set batch_id to the ID printed by Bronze.")
bronze, silver, quarantine, monthly, signals = (
    spark.table(f"`{catalog}`.`{schema}`.`{prefix}_{s}`")
    for s in ("bronze", "silver", "quarantine", "gold_monthly", "gold_crossovers"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bronze snapshots for this batch

# COMMAND ----------

batch = bronze.where(F.col("batch_id") == batch_id)
assert batch.take(1), "This batch is not in Bronze."
display(batch.select("batch_id", "symbol", "requested_from", "requested_to_exclusive", "fetched_at")
        .orderBy("symbol"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver: bars per ticker, samples, warnings, and quarantine

# COMMAND ----------

per_ticker = silver.groupBy("symbol").agg(
    F.count(F.lit(1)).alias("bars"), F.min("bar_date").alias("first_bar"), F.max("bar_date").alias("last_bar"))
assert per_ticker.where("bars < 201").count() == 0, "A ticker has fewer than 201 bars."
display(per_ticker.orderBy("symbol"))
display(silver.where(F.col("bar_date") >= F.date_sub(F.lit(silver.agg(F.max("bar_date")).first()[0]), 4))
        .select("symbol", "bar_date", "close", "volume").orderBy("symbol", "bar_date"))
# With a fresh prefix, Silver holds only this batch, so this equals the count Silver printed.
print(f"WARNING zero_volume: {zero_volume_count(silver)}")
rejects = quarantine.where(F.col("batch_id") == batch_id)
print(f"Quarantined rows for this batch: {rejects.count()}")
display(rejects.groupBy("reject_reason").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold monthly reconciles to Silver

# COMMAND ----------

published = monthly.where((F.col("symbol") == symbol) & (F.col("bar_month") == F.lit(month).cast("date"))).first()
recount = silver.where((F.col("symbol") == symbol)
                       & (F.trunc("bar_date", "month") == F.lit(month).cast("date"))).agg(
    F.count(F.lit(1)).alias("sessions"), F.sum("volume").alias("volume")).first()
assert published is not None, "No Gold row for that symbol and month."
assert (published.observed_sessions, published.total_volume) == (recount.sessions, recount.volume)
display(spark.createDataFrame(
    [("Gold (published)", published.observed_sessions, published.total_volume),
     ("Silver (recounted)", recount.sessions, recount.volume)],
    "source STRING, sessions LONG, total_volume DOUBLE"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Crossovers with previous and current averages

# COMMAND ----------

display(signals.orderBy("symbol", "bar_date"))
history = sma_history(silver)
live = history.where("signal_type IS NOT NULL")
assert live.count() == signals.count(), "Published crossovers do not match a recalculation from Silver."
assert live.where("session_no < 201").count() == 0, "A warm-up session emitted a signal."
display(live.select("symbol", "bar_date", "session_no", "prev_sma_50", "prev_sma_200",
                    "sma_50", "sma_200", "signal_type").orderBy("symbol", "bar_date"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Replay fingerprint
# MAGIC Copy this table before the replay and again after it. Every value should match.

# COMMAND ----------

def fingerprint(label, df):
    row = df.agg(F.count(F.lit(1)).alias("n"),
                 F.sum(F.xxhash64(*df.columns).cast("decimal(38,0)")).alias("h")).first()
    return label, row.n, str(row.h)

duplicates = silver.groupBy(*KEY).count().where("count > 1").count()
assert duplicates == 0, "Silver has duplicate bar keys."
print(f"Duplicate Silver keys: {duplicates}")
display(spark.createDataFrame(
    [fingerprint("silver", silver), fingerprint("quarantine (this batch)", rejects),
     fingerprint("gold_monthly", monthly), fingerprint("gold_crossovers", signals)],
    "table_name STRING, row_count LONG, content_hash STRING"))
