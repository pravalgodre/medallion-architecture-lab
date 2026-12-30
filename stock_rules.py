"""Validation and signal rules shared by Silver, Gold, and the check notebooks."""

from pyspark.sql import functions as F, Window

PRICES = ("open", "high", "low", "close", "volume")
KEY = ("source", "symbol", "bar_interval", "bar_date")
SERIES = ("source", "symbol", "bar_interval")
COLUMNS = (*KEY, *PRICES)
WEEKEND_SYMBOLS = ("AAPL", "MSFT", "NVDA")

_FINITE = " AND ".join(f"abs({name}) <= 1.7976931348623157E308D" for name in PRICES)
VALID_OHLCV = f"""
  {_FINITE}
  AND open > 0 AND high > 0 AND low > 0 AND close > 0 AND volume >= 0
  AND high >= greatest(open, close, low)
  AND low <= least(open, close, high)
"""


def _yahoo_daily():
    return (F.col("source") == "yahoo") & (F.col("bar_interval") == "1d")


def classify_bars(bars):
    """Collapse exact duplicates and give each rejected row exactly one reason.

    Order: baseline row checks, weekend, fractional volume, then conflicts among what is left.
    F.when stops at the first match, so a weekend bar with fractional volume is only weekend_session.
    """
    weekend = (_yahoo_daily() & F.col("symbol").isin(*WEEKEND_SYMBOLS)
               & F.dayofweek("bar_date").isin(1, 7))  # 1 = Sunday, 7 = Saturday
    fractional = _yahoo_daily() & (F.col("volume") % 1 != 0)

    checked = bars.dropDuplicates().withColumn(
        "reject_reason",
        F.when(F.col("missing_record"), F.lit("missing_or_unparseable_record"))
         .when(~F.coalesce(F.expr("""
             raw_date = CAST(bar_date AS STRING)
             AND bar_date >= CAST(requested_from AS DATE)
             AND bar_date < CAST(requested_to_exclusive AS DATE)
         """), F.lit(False)), F.lit("invalid_session_date"))
         .when(~F.coalesce(F.expr(VALID_OHLCV), F.lit(False)), F.lit("invalid_ohlcv"))
         .when(weekend, F.lit("weekend_session"))
         .when(fractional, F.lit("fractional_volume"))
    )
    return checked.withColumn(
        "valid_versions",
        F.sum(F.col("reject_reason").isNull().cast("int")).over(Window.partitionBy(*KEY)),
    ).withColumn(
        "reject_reason",
        F.when(F.col("reject_reason").isNull() & (F.col("valid_versions") > 1),
               F.lit("conflicting_bar_key")).otherwise(F.col("reject_reason"))
    )


def accepted_bars(classified):
    return classified.where("reject_reason IS NULL").select(*COLUMNS)


def zero_volume_count(accepted):
    """Warning only: these bars stay in Silver and count as sessions in Gold."""
    return accepted.where(_yahoo_daily() & (F.col("volume") == 0)).count()


def monthly_rollup(silver):
    """One row per series and month of accepted daily bars."""
    return (
        silver.groupBy(*SERIES, F.trunc("bar_date", "month").alias("bar_month"))
        .agg(
            F.min("bar_date").alias("first_session"),
            F.max("bar_date").alias("last_session"),
            F.count(F.lit(1)).alias("observed_sessions"),
            F.min_by("open", "bar_date").alias("first_open"),
            F.max("high").alias("period_high"),
            F.min("low").alias("period_low"),
            F.min_by("close", "bar_date").alias("first_close"),
            F.max_by("close", "bar_date").alias("last_close"),
            F.sum("volume").alias("total_volume"),
        )
        .withColumn("close_change_pct", F.when(
            F.col("observed_sessions") > 1,
            F.lit(100.0) * (F.col("last_close") / F.col("first_close") - F.lit(1.0))))
    )


def sma_history(silver):
    """Every session with its SMAs, the previous session's SMAs, and any signal.

    An SMA stays null until its window is full, so the 201st bar is the first that can signal.
    """
    ordered = Window.partitionBy(*SERIES).orderBy("bar_date")

    def sma(sessions):
        window = ordered.rowsBetween(-(sessions - 1), 0)
        return F.when(F.col("session_no") >= sessions, F.avg("close").over(window))

    return (
        silver.select(*SERIES, "bar_date", "close")
        .withColumn("session_no", F.row_number().over(ordered))
        .withColumn("sma_50", sma(50))
        .withColumn("sma_200", sma(200))
        .withColumn("prev_sma_50", F.lag("sma_50").over(ordered))
        .withColumn("prev_sma_200", F.lag("sma_200").over(ordered))
        .withColumn("signal_type",
            F.when((F.col("prev_sma_50") <= F.col("prev_sma_200"))
                   & (F.col("sma_50") > F.col("sma_200")), F.lit("golden_cross"))
             .when((F.col("prev_sma_50") >= F.col("prev_sma_200"))
                   & (F.col("sma_50") < F.col("sma_200")), F.lit("death_cross")))
    )


def crossovers(silver):
    """One row per crossover event."""
    return sma_history(silver).where("signal_type IS NOT NULL").select(
        *SERIES, "bar_date", "sma_50", "sma_200", "signal_type")
