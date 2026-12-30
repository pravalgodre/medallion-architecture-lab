# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Inline checks: Silver and Gold rules
# MAGIC Runs the functions in `stock_rules.py`, the same code the pipeline uses, on made-up rows.
# MAGIC It reads and writes no tables. Run all cells; any failed check raises an error.

# COMMAND ----------

from datetime import date, timedelta

from pyspark.sql import functions as F

from stock_rules import (accepted_bars, classify_bars, crossovers, monthly_rollup, sma_history,
                         zero_volume_count)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver rules

# COMMAND ----------

cases = [
    # case, date, close, volume, expected reason (None = accepted)
    ("weekend + fractional volume", date(2025, 1, 4), 101.0, 1200.5, "weekend_session"),
    ("weekday + fractional volume", date(2025, 1, 6), 101.0, 1200.5, "fractional_volume"),
    ("zero volume", date(2025, 1, 7), 101.0, 0.0, None),
    ("whole-valued volume", date(2025, 1, 8), 101.0, 1200.0, None),
    ("conflict, zero volume", date(2025, 1, 9), 101.0, 0.0, "conflicting_bar_key"),
    ("conflict, other version", date(2025, 1, 9), 101.5, 900.0, "conflicting_bar_key"),
    ("fractional version of a key", date(2025, 1, 10), 101.0, 10.5, "fractional_volume"),
    ("good version of that key", date(2025, 1, 10), 101.0, 10.0, None),
    ("weekend + negative volume", date(2025, 1, 11), 101.0, -1.0, "invalid_ohlcv"),
]
base = spark.createDataFrame(
    [(day, 100.0, 102.0, 99.0, close, volume) for _, day, close, volume, _ in cases],
    "bar_date DATE, open DOUBLE, high DOUBLE, low DOUBLE, close DOUBLE, volume DOUBLE",
).select(
    F.lit("yahoo").alias("source"), F.lit("AAPL").alias("symbol"), F.lit("1d").alias("bar_interval"),
    F.lit("2025-01-01").alias("requested_from"), F.lit("2025-02-01").alias("requested_to_exclusive"),
    F.lit(False).alias("missing_record"), F.col("bar_date").cast("string").alias("raw_date"),
    "open", "high", "low", "close", "volume", "bar_date",
)
# Send every row twice: exact duplicates must collapse to one.
classified = classify_bars(base.unionByName(base))
actual = {(r.bar_date, r.close, r.volume): r.reject_reason for r in classified.collect()}
assert classified.count() == len(cases), "Exact duplicates were not collapsed."

results = []
for name, day, close, volume, expected in cases:
    got = actual[(day, close, volume)]
    assert got == expected, f"{name}: expected {expected}, got {got}"
    results.append((name, day, volume, got or "accepted"))
display(spark.createDataFrame(results, "check_name STRING, bar_date DATE, volume DOUBLE, result STRING"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Zero volume: warned, kept, and counted in Gold

# COMMAND ----------

accepted = accepted_bars(classified)
warnings = zero_volume_count(accepted)
assert warnings == 1, "Only the accepted zero-volume bar should be counted, not the conflicting one."
print(f"WARNING zero_volume: {warnings} (inline check)")

only_zero = monthly_rollup(accepted.where("volume = 0")).first()
assert (only_zero.observed_sessions, only_zero.total_volume) == (1, 0.0)
month = monthly_rollup(accepted).first()
assert (month.observed_sessions, month.total_volume) == (3, 1210.0)
print("The zero-volume bar adds one session and zero volume.")
display(monthly_rollup(accepted))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold crossovers
# MAGIC | Series | Prices | Expected |
# MAGIC | --- | --- | --- |
# MAGIC | `GOLDEN` | 200 at 100, one at 110, five at 111 | One `golden_cross` on bar 201, then nothing |
# MAGIC | `DEATH` | 200 at 100, one at 90, five at 89 | One `death_cross` on bar 201, then nothing |
# MAGIC | `WARMUP` | 199 at 100, one at 110 | Nothing: bar 200 has no previous `sma_200` |
# MAGIC | `EQUAL` | 250 at 100 | Nothing: equal averages do not signal |

# COMMAND ----------

series = {
    "GOLDEN": [100.0] * 200 + [110.0] + [111.0] * 5,
    "DEATH": [100.0] * 200 + [90.0] + [89.0] * 5,
    "WARMUP": [100.0] * 199 + [110.0],
    "EQUAL": [100.0] * 250,
}
start = date(2024, 1, 1)
closes = spark.createDataFrame(
    [("inline", symbol, "1d", start + timedelta(days=i), close)
     for symbol, prices in series.items() for i, close in enumerate(prices)],
    "source STRING, symbol STRING, bar_interval STRING, bar_date DATE, close DOUBLE",
)
bar_201 = start + timedelta(days=200)
events = {(r.symbol, r.bar_date, r.signal_type) for r in crossovers(closes).collect()}
assert events == {("GOLDEN", bar_201, "golden_cross"), ("DEATH", bar_201, "death_cross")}, events

history = sma_history(closes)
assert history.where("session_no < 200 AND sma_200 IS NOT NULL").count() == 0
print("Crossover checks passed: one event per cross, none in warm-up, on equality, or on the same side.")
display(history.where("session_no >= 199 AND session_no <= 204").orderBy("symbol", "session_no"))
