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

from pyspark.sql import functions as F
from pyspark.sql import Window


def calculate_crossovers(df):

    # Partition each stock series independently

    series = (
        Window
        .partitionBy("source", "symbol", "bar_interval")
        .orderBy("bar_date")
    )

    # Rolling windows

    w50 = series.rowsBetween(-49, 0)
    w200 = series.rowsBetween(-199, 0)

    # Calculate moving averages

    result = (
        df.filter(F.col("bar_interval") == "1d")

        .withColumn(
            "session_number",
            F.row_number().over(series)
        )

        .withColumn(
            "sma_50",
            F.when(
                F.count("close").over(w50) == 50,
                F.avg("close").over(w50)
            )
        )

        .withColumn(
            "sma_200",
            F.when(
                F.count("close").over(w200) == 200,
                F.avg("close").over(w200)
            )
        )

        .withColumn(
            "prev_sma_50",
            F.lag("sma_50").over(series)
        )

        .withColumn(
            "prev_sma_200",
            F.lag("sma_200").over(series)
        )

        .withColumn(
            "signal_type",

            F.when(
                (F.col("prev_sma_50") <= F.col("prev_sma_200"))
                & (F.col("sma_50") > F.col("sma_200")),
                "golden_cross"
            )

            .when(
                (F.col("prev_sma_50") >= F.col("prev_sma_200"))
                & (F.col("sma_50") < F.col("sma_200")),
                "death_cross"
            )
        )
    )

    return result

# COMMAND ----------

# Read published Silver data

silver_df = spark.table(silver)

daily_signals = calculate_crossovers(silver_df)


# Keep only crossover events

crossovers = (
    daily_signals
    .filter(F.col("signal_type").isNotNull())
    .select(
        "source",
        "symbol",
        "bar_interval",
        "bar_date",
        "sma_50",
        "sma_200",
        "signal_type"
    )
)


# Publish managed Delta table

crossovers.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(table("gold_crossovers"))


print(f"Crossover events: {crossovers.count()}")

display(crossovers.orderBy("symbol", "bar_date"))

# COMMAND ----------

display(
    daily_signals
    .filter(F.col("signal_type").isNotNull())
    .select(
        "symbol",
        "bar_date",
        "session_number",
        "prev_sma_50",
        "prev_sma_200",
        "sma_50",
        "sma_200",
        "signal_type"
    )
    .orderBy("symbol", "bar_date")
)

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN workspace.spark_homework;

# COMMAND ----------

from datetime import date, timedelta

# Generate 203 weekday observations

dates = []
current_date = date(2024, 1, 1)

while len(dates) < 203:

    if current_date.weekday() < 5:
        dates.append(current_date)

    current_date += timedelta(days=1)


# Create three synthetic series

test_rows = []

for symbol, new_price in [
    ("GOLDEN_TEST", 110.0),
    ("DEATH_TEST", 90.0),
    ("EQUALITY_TEST", 100.0)
]:

    for session, bar_date in enumerate(dates, start=1):

        close = 100.0 if session <= 200 else new_price

        test_rows.append(
            ("inline_test", symbol, "1d", bar_date, close)
        )


gold_test_bars = spark.createDataFrame(
    test_rows,
    """
        source STRING,
        symbol STRING,
        bar_interval STRING,
        bar_date DATE,
        close DOUBLE
    """
)


# Apply the production calculation

gold_test_results = calculate_crossovers(gold_test_bars)


# Display warm-up and crossover sessions

display(
    gold_test_results
    .filter(F.col("session_number").isin(49, 50, 199, 200, 201, 202, 203))
    .select(
        "symbol",
        "session_number",
        "close",
        "prev_sma_50",
        "prev_sma_200",
        "sma_50",
        "sma_200",
        "signal_type"
    )
    .orderBy("symbol", "session_number")
)

# COMMAND ----------

# No partial 50-session window

assert gold_test_results.filter(
    "session_number < 50 AND sma_50 IS NOT NULL"
).count() == 0


# No partial 200-session window

assert gold_test_results.filter(
    "session_number < 200 AND sma_200 IS NOT NULL"
).count() == 0


# Full SMA 200 at session 200

assert gold_test_results.filter(
    "session_number = 200 AND sma_200 IS NULL"
).count() == 0


# No signals during warm-up

assert gold_test_results.filter(
    "session_number <= 200 AND signal_type IS NOT NULL"
).count() == 0


# Collect actual crossover events

test_events = gold_test_results.filter(
    F.col("signal_type").isNotNull()
)

actual_events = {
    (row.symbol, row.session_number, row.signal_type)
    for row in test_events.select(
        "symbol",
        "session_number",
        "signal_type"
    ).collect()
}

expected_events = {
    ("GOLDEN_TEST", 201, "golden_cross"),
    ("DEATH_TEST", 201, "death_cross")
}

assert actual_events == expected_events
assert test_events.count() == 2


# No repeated signals on subsequent sessions

assert gold_test_results.filter(
    "session_number > 201 AND signal_type IS NOT NULL"
).count() == 0


# Equality must not generate a signal

assert gold_test_results.filter(
    "symbol = 'EQUALITY_TEST' AND signal_type IS NOT NULL"
).count() == 0


print("All Gold crossover tests passed.")

display(test_events.orderBy("symbol"))

# COMMAND ----------

display(
    gold_test_results
    .filter(F.col("symbol") == "EQUALITY_TEST")
    .filter(F.col("session_number") >= 200)
    .select(
        "symbol",
        "session_number",
        "sma_50",
        "sma_200",
        "signal_type"
    )
    .orderBy("session_number")
)
