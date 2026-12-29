# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Silver: validate daily bars
# MAGIC Use the same catalog, schema, and prefix as Bronze. Set `batch_id` to the value printed by Bronze.
# MAGIC Rerun Silver with the same ID to replay the snapshot from the Bronze Delta table without calling Yahoo.

# COMMAND ----------

active_catalog, active_schema = spark.sql("SELECT current_catalog(), current_schema()").first()
for name, default in {
    "catalog": active_catalog,
    "schema": active_schema,
    "prefix": "stock_lab",
    "batch_id": "03a1a84fbbb95364c0f7d282c643d8de0899e4390dd0ffec5cd04fe9cc964444",
}.items():
    dbutils.widgets.text(name, default)
dbutils.widgets.dropdown("inject_bad_bar", "yes", ["yes", "no"])
dbutils.widgets.dropdown("run_storage_lab", "no", ["yes", "no"])

# COMMAND ----------

print(dbutils.widgets.getAll())

# COMMAND ----------

import re

from pyspark.sql import functions as F, Window

catalog, schema, prefix = (dbutils.widgets.get(k).strip() for k in ("catalog", "schema", "prefix"))
if not all(re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_-]*", x) for x in (catalog, schema, prefix)):
    raise ValueError("Use letters, digits, underscores, or hyphens for catalog, schema, and prefix.")
if catalog.lower() in {"hive_metastore", "spark_catalog"}:
    raise ValueError("Set the catalog widget to the Unity Catalog catalog used in Bronze.")

def table(suffix):
    return f"`{catalog}`.`{schema}`.`{prefix}_{suffix}`"

bronze, silver, quarantine = (table(s) for s in ("bronze", "silver", "quarantine"))
batch_id = dbutils.widgets.get("batch_id").strip()
if not batch_id:
    raise ValueError("Set the batch_id widget to the ID printed by Bronze.")
inject_bad_bar = dbutils.widgets.get("inject_bad_bar") == "yes"
if not spark.catalog.tableExists(bronze):
    raise ValueError(f"Run Bronze first with these settings: {bronze}")
batch = spark.table(bronze).where(F.col("batch_id") == batch_id)
if not batch.take(1):
    raise ValueError(f"Batch {batch_id!r} not found in {bronze}. Copy the ID printed by Bronze.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Classify and quarantine
# MAGIC Collapse exact duplicates. Reject malformed records, dates outside the requested range,
# MAGIC invalid OHLCV, and competing valid values for the same key in the batch.
# MAGIC The optional negative-volume test leaves Bronze unchanged.

# COMMAND ----------

# Define schema and business key

prices = ("open", "high", "low", "close", "volume")

bar_schema = """
    array<struct<
        date:string,
        open:double,
        high:double,
        low:double,
        close:double,
        volume:double
    >>
"""

key = ("source", "symbol", "bar_interval", "bar_date")
columns = (*key, *prices)


# Parse Bronze JSON payload

bars = (
    batch
    .withColumn(
        "record",
        F.explode_outer(F.from_json("payload", bar_schema))
    )
    .select(
        "source",
        "symbol",
        "bar_interval",
        "requested_from",
        "requested_to_exclusive",
        F.col("record").isNull().alias("missing_record"),
        F.col("record.date").alias("raw_date"),
        *(F.col(f"record.{name}").alias(name) for name in prices)
    )
    .withColumn(
        "bar_date",
        F.expr("try_cast(raw_date AS DATE)")
    )
)


# Optional negative-volume test from the original lab

if inject_bad_bar:
    probe = (
        batch.orderBy("source", "symbol")
        .limit(1)
        .select(
            "source",
            F.lit("__DQ_TEST__").alias("symbol"),
            "bar_interval",
            "requested_from",
            "requested_to_exclusive",
            F.lit(False).alias("missing_record"),
            F.date_format(
                F.col("requested_from").cast("date"),
                "yyyy-MM-dd"
            ).alias("raw_date"),
            F.lit(100.0).alias("open"),
            F.lit(102.0).alias("high"),
            F.lit(99.0).alias("low"),
            F.lit(101.0).alias("close"),
            F.lit(-1.0).alias("volume"),
            F.col("requested_from").cast("date").alias("bar_date")
        )
    )

    bars = bars.unionByName(probe)


# Define original OHLCV validation

finite = " AND ".join(
    f"abs({name}) <= 1.7976931348623157E308D"
    for name in prices
)

valid = f"""
    {finite}
    AND open > 0
    AND high > 0
    AND low > 0
    AND close > 0
    AND volume >= 0
    AND high >= greatest(open, close, low)
    AND low <= least(open, close, high)
"""


# Reusable classification function

def classify_bars(input_bars):

    # 1. Exact duplicate collapse and baseline validation

    classified = input_bars.dropDuplicates().withColumn(
        "reject_reason",

        F.when(
            F.col("missing_record"),
            F.lit("missing_or_unparseable_record")
        )

        .when(
            ~F.coalesce(
                F.expr("""
                    raw_date = CAST(bar_date AS STRING)
                    AND bar_date >= CAST(requested_from AS DATE)
                    AND bar_date < CAST(requested_to_exclusive AS DATE)
                """),
                F.lit(False)
            ),
            F.lit("invalid_session_date")
        )

        .when(
            ~F.coalesce(F.expr(valid), F.lit(False)),
            F.lit("invalid_ohlcv")
        )
    )


    # 2. Additional data quality rules

    yahoo_daily = (
        (F.col("source") == "yahoo")
        & (F.col("bar_interval") == "1d")
    )

    weekend_bar = (
        yahoo_daily
        & F.col("symbol").isin("AAPL", "MSFT", "NVDA")
        & F.dayofweek("bar_date").isin(1, 7)
    )

    fractional_volume = (
        yahoo_daily
        & ((F.col("volume") % 1.0) != 0.0)
    )

    classified = classified.withColumn(
        "reject_reason",

        F.when(
            F.col("reject_reason").isNotNull(),
            F.col("reject_reason")
        )

        .when(
            weekend_bar,
            F.lit("weekend_session")
        )

        .when(
            fractional_volume,
            F.lit("fractional_volume")
        )
    )


    # 3. Conflict handling

    classified = classified.withColumn(
        "valid_versions",
        F.sum(
            F.col("reject_reason").isNull().cast("int")
        ).over(Window.partitionBy(*key))
    )

    classified = classified.withColumn(
        "reject_reason",
        F.when(
            F.col("reject_reason").isNull()
            & (F.col("valid_versions") > 1),
            F.lit("conflicting_bar_key")
        ).otherwise(F.col("reject_reason"))
    )

    return classified


# Apply classification to the selected Bronze batch

classified = classify_bars(bars)


# Separate accepted and rejected rows

accepted = (
    classified
    .where("reject_reason IS NULL")
    .select(*columns)
)

rejected = (
    classified
    .where("reject_reason IS NOT NULL")
    .select(
        *columns,
        "raw_date",
        "reject_reason",
        F.lit(batch_id).alias("batch_id")
    )
)


# 4. Non-blocking zero-volume warning

def count_zero_volume(df):

    return df.filter(
        (F.col("source") == "yahoo")
        & (F.col("bar_interval") == "1d")
        & (F.col("volume") == 0)
    ).count()


zero_volume_count = count_zero_volume(accepted)


# Display data quality results

print(f"Batch ID: {batch_id}")
print(f"Accepted rows: {accepted.count()}")
print(f"Rejected rows: {rejected.count()}")
print(f"Warning - zero_volume: {zero_volume_count}")

display(
    accepted
    .groupBy("source", "symbol")
    .count()
    .orderBy("source", "symbol")
)

display(
    rejected
    .groupBy("reject_reason")
    .count()
    .orderBy("reject_reason")
)


# Check for symbols without accepted rows

missing_symbols = (
    batch
    .select("source", "symbol")
    .distinct()
    .join(
        accepted.select("source", "symbol").distinct(),
        ["source", "symbol"],
        "left_anti"
    )
    .take(10)
)

if missing_symbols:
    print(
        "No valid rows for:",
        [(row.source, row.symbol) for row in missing_symbols]
    )


# Verify optional negative-volume test

if inject_bad_bar:
    assert rejected.where(
        "symbol = '__DQ_TEST__' AND reject_reason = 'invalid_ohlcv'"
    ).take(1)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write managed Delta tables
# MAGIC A `MERGE` keeps one row per bar key in this single-writer lab. Delta's `NOT NULL` and
# MAGIC `CHECK` constraints protect Silver even if a writer skips the validation above.
# MAGIC Replaying an older batch can restore older values for overlapping keys.

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {quarantine} (
  source STRING, symbol STRING, bar_interval STRING, bar_date DATE,
  open DOUBLE, high DOUBLE, low DOUBLE, close DOUBLE, volume DOUBLE,
  raw_date STRING, reject_reason STRING, batch_id STRING
) USING DELTA
""")
rejected.createOrReplaceTempView("lab_rejected_bars")
spark.sql(f"""
  INSERT INTO {quarantine} REPLACE WHERE batch_id = :batch
  SELECT * FROM lab_rejected_bars
""", args={"batch": batch_id})

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {silver} (
  source STRING NOT NULL, symbol STRING NOT NULL, bar_interval STRING NOT NULL,
  bar_date DATE NOT NULL, open DOUBLE NOT NULL, high DOUBLE NOT NULL,
  low DOUBLE NOT NULL, close DOUBLE NOT NULL, volume DOUBLE NOT NULL
) USING DELTA
""")
properties = {row.key.lower() for row in spark.sql(f"SHOW TBLPROPERTIES {silver}").collect()}
if "delta.constraints.valid_ohlcv" not in properties:
    spark.sql(f"ALTER TABLE {silver} ADD CONSTRAINT valid_ohlcv CHECK ({valid})")

accepted.createOrReplaceTempView("lab_accepted_bars")
match = " AND ".join(f"t.`{name}` = s.`{name}`" for name in key)
spark.sql(f"""
  MERGE INTO {silver} t USING lab_accepted_bars s ON {match}
  WHEN MATCHED THEN UPDATE SET *
  WHEN NOT MATCHED THEN INSERT *
""")
stored = spark.table(silver)
assert not stored.groupBy(*key).count().where("count > 1").take(1)
assert not stored.where("symbol = '__DQ_TEST__'").take(1)
print(f"Silver rows across all batches: {stored.count()}")

if inject_bad_bar:
    try:
        spark.sql(f"""
          INSERT INTO {silver}
          VALUES ('constraint_test', '__DQ_TEST__', '1d', DATE '2025-01-30', 100, 102, 99, 101, -1)
        """)
    except Exception as exc:
        error = str(exc).lower()
        if "valid_ohlcv" not in error or not any(word in error for word in ("violated", "violation")):
            raise
        print("Delta rejected the direct write: valid_ohlcv.")
    else:
        spark.sql(f"DELETE FROM {silver} WHERE source = 'constraint_test' AND symbol = '__DQ_TEST__'")
        raise AssertionError("The Delta CHECK did not reject the negative volume.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Optional: compare layouts
# MAGIC Set `run_storage_lab` to `yes` to rebuild two dedicated benchmark tables from the
# MAGIC current batch's accepted bars. Compare monthly partitioning with an unpartitioned
# MAGIC table before and after `OPTIMIZE`. The sample is too small to measure query speed.

# COMMAND ----------

if dbutils.widgets.get("run_storage_lab") == "yes":
    snapshot = stored.join(accepted.select(*key), list(key), "left_semi").select(*columns).withColumn(
        "bar_month", F.trunc("bar_date", "month")
    )
    month = snapshot.agg(F.min("bar_month")).first()[0]
    if month is None:
        raise ValueError("Storage comparison needs at least one accepted bar.")
    plain, partitioned = table("bench_plain"), table("bench_month")
    scratch_ddl = """
        source STRING, symbol STRING, bar_interval STRING, bar_date DATE,
        open DOUBLE, high DOUBLE, low DOUBLE, close DOUBLE, volume DOUBLE, bar_month DATE
    """
    split = F.pmod(F.xxhash64(*key), F.lit(4))
    for target, partition in ((plain, ""), (partitioned, "PARTITIONED BY (bar_month)")):
        spark.sql(f"DROP TABLE IF EXISTS {target}")
        spark.sql(f"CREATE TABLE {target} ({scratch_ddl}) USING DELTA {partition}")
        for bucket in range(4):
            chunk = snapshot.where(split == bucket)
            if chunk.take(1):
                chunk.write.mode("append").saveAsTable(target)

    def layout(target, label):
        detail = spark.sql(f"DESCRIBE DETAIL {target}").first()
        return label, detail.numFiles, detail.sizeInBytes

    def assert_same_rows(left, right):
        assert not left.exceptAll(right).take(1)
        assert not right.exceptAll(left).take(1)

    stats = [layout(plain, "unpartitioned before OPTIMIZE"),
             layout(partitioned, "partitioned by month")]
    assert_same_rows(snapshot, spark.table(partitioned).select(*snapshot.columns))
    assert_same_rows(snapshot, spark.table(plain).select(*snapshot.columns))
    display(spark.sql(f"OPTIMIZE {plain}"))
    stats.append(layout(plain, "unpartitioned after OPTIMIZE"))
    assert_same_rows(snapshot, spark.table(plain).select(*snapshot.columns))
    display(spark.createDataFrame(stats, "layout string, active_files long, size_bytes long"))

    for target in (plain, partitioned):
        print(f"Physical plan for the same month filter on {target}")
        spark.table(target).where(F.col("bar_month") == month).groupBy(
            "source", "symbol", "bar_date"
        ).agg(F.sum("volume").alias("daily_volume")).explain("formatted")

# COMMAND ----------

# Synthetic data quality tests

test_bars = spark.createDataFrame(
    [
        ("AAPL", "2025-01-04", 1200.5),
        ("AAPL", "2025-01-06", 1200.5),
        ("AAPL", "2025-01-07", 0.0),
        ("MSFT", "2025-01-08", 1200.0)
    ],
    "symbol STRING, raw_date STRING, volume DOUBLE"
)

test_bars = (
    test_bars
    .withColumn("source", F.lit("yahoo"))
    .withColumn("bar_interval", F.lit("1d"))
    .withColumn("bar_date", F.to_date("raw_date"))
    .withColumn("requested_from", F.lit("2025-01-01"))
    .withColumn("requested_to_exclusive", F.lit("2025-02-01"))
    .withColumn("missing_record", F.lit(False))
    .withColumn("open", F.lit(100.0))
    .withColumn("high", F.lit(105.0))
    .withColumn("low", F.lit(95.0))
    .withColumn("close", F.lit(102.0))
)


# Apply the same production validation function

test_classified = classify_bars(test_bars)

display(
    test_classified.select(
        "symbol",
        "bar_date",
        "volume",
        "reject_reason"
    ).orderBy("bar_date")
)


# Verify individual rejection reasons

expected = {
    ("AAPL", "2025-01-04"): "weekend_session",
    ("AAPL", "2025-01-06"): "fractional_volume",
    ("AAPL", "2025-01-07"): None,
    ("MSFT", "2025-01-08"): None
}

actual = {
    (row.symbol, str(row.bar_date)): row.reject_reason
    for row in test_classified.select(
        "symbol", "bar_date", "reject_reason"
    ).collect()
}

assert actual == expected, "Unexpected classification results"

assert test_classified.count() == 4


# Separate accepted and rejected test data

test_accepted = test_classified.filter(
    F.col("reject_reason").isNull()
)

test_rejected = test_classified.filter(
    F.col("reject_reason").isNotNull()
)

assert test_accepted.count() == 2
assert test_rejected.count() == 2


# Verify zero-volume warning

test_zero_volume = count_zero_volume(test_accepted)

assert test_zero_volume == 1

print(f"Test accepted rows: {test_accepted.count()}")
print(f"Test rejected rows: {test_rejected.count()}")
print(f"Test zero-volume warnings: {test_zero_volume}")


# Verify monthly aggregation behavior

test_monthly = (
    test_accepted
    .withColumn("bar_month", F.trunc("bar_date", "month"))
    .groupBy("symbol", "bar_month")
    .agg(
        F.count("*").alias("observed_sessions"),
        F.sum("volume").alias("total_volume")
    )
)

display(test_monthly.orderBy("symbol"))


# Verify that a zero-volume bar contributes one session

aapl_month = (
    test_monthly
    .filter(F.col("symbol") == "AAPL")
    .first()
)

assert aapl_month.observed_sessions == 1
assert aapl_month.total_volume == 0.0

print("All Silver data quality tests passed.")
