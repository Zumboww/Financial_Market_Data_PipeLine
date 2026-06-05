"""
Silver → ClickHouse Streaming Sink
====================================
Reads Silver Parquet via Structured Streaming (one stream per category),
and writes each micro-batch to ClickHouse via clickhouse-connect (native
protocol), bypassing the flaky ClickHouse JDBC driver.

Usage
-----
spark-submit \\
  --packages org.apache.hadoop:hadoop-aws:3.4.1,com.amazonaws:aws-java-sdk-bundle:1.12.780 \\
  --conf spark.hadoop.fs.s3a.*=... \\
  services/spark_jobs/silver_to_clickhouse.py
"""

from __future__ import annotations

import os

from clickhouse_connect import get_client
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, current_timestamp, expr, lit
from pyspark.sql.types import DoubleType, StructType


# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------

SILVER_BASE = os.getenv("SILVER_BASE", "s3a://processed-data/silver")
CHECKPOINT_BASE = os.getenv("CHECKPOINT_BASE", "/spark-data/checkpoints/silver_to_ch")
TRIGGER_INTERVAL = os.getenv("TRIGGER_INTERVAL", "30 seconds")

CLICKHOUSE_USER = os.getenv("CLICKHOUSE_USER", "default")
CLICKHOUSE_PASSWORD = os.getenv("CLICKHOUSE_PASSWORD", "")

CATEGORIES = ["gold", "currency", "crypto"]

CLICKHOUSE_TABLE_COLUMNS = [
    "asset_name", "category", "current_price", "min_1h", "max_1h",
    "min_12h", "max_12h", "change_1h_pct", "change_12h_pct",
    "spread_1h", "spread_12h", "volatility_ratio", "ingestion_delay_ms",
    "timestamp", "ingestion_ts", "source", "processing_ts",
]

DOUBLE_COLUMNS = [
    "current_price", "min_1h", "max_1h", "min_12h", "max_12h",
    "change_1h_pct", "change_12h_pct", "spread_1h", "spread_12h",
    "volatility_ratio", "ingestion_delay_ms",
]

# No hardcoded schema — use Spark schema inference from Silver Parquet files.
# This avoids ClassCastException when Silver column types don't match the
# hardcoded schema (e.g. ingestion_delay_ms is Double, not Long).
# The 'category' column is dropped by using 'select' below.
# ---------------------------------------------------------------------------
# Spark session
# ---------------------------------------------------------------------------


def build_spark_session(app_name: str = "SilverToClickHouse") -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.parquet.int96AsTimestamp", "true")
        .config("spark.sql.parquet.enableVectorizedReader", "false")
        .getOrCreate()
    )


# ---------------------------------------------------------------------------
# foreachBatch writer
# ---------------------------------------------------------------------------


def make_ch_client():
    return get_client(
        host="clickhouse",
        port=8123,
        username=CLICKHOUSE_USER,
        password=CLICKHOUSE_PASSWORD,
        database="zumboww",
    )


def make_write_fn(cat: str):
    """Return a foreachBatch function that captures the category."""
    client = make_ch_client()

    def write_to_clickhouse(batch_df: DataFrame, batch_id: int) -> None:
        if batch_df.isEmpty():
            print(f"[Batch {batch_id}] Empty batch ({cat}) — skipping")
            return

        batch_df = batch_df.withColumn("processing_ts", current_timestamp())
        batch_df = batch_df.withColumn("category", lit(cat))

        for c in DOUBLE_COLUMNS:
            batch_df = batch_df.withColumn(c, col(c).cast(DoubleType()))

        cached_df = batch_df.cache()
        total = cached_df.count()

        source_counts = cached_df.groupBy("source").count().collect()
        print(f"[Batch {batch_id}] {cat}: {total} rows, sources: {[(r['source'], r['count']) for r in source_counts]}")

        sample = cached_df.select(
            "asset_name", "source", "current_price", "timestamp", "ingestion_delay_ms"
        ).limit(2).collect()
        print(f"[Batch {batch_id}] {cat} sample: {sample}")

        insert_df = cached_df.select(*CLICKHOUSE_TABLE_COLUMNS)

        # Convert Persian/Solar Hijri dates (year 1400–1600) to Gregorian at Spark level
        # Nerkh API returns Persian dates (year ~1405 SH = 2026 AD → add 621 years)
        for ts_col in ["timestamp", "ingestion_ts"]:
            insert_df = insert_df.withColumn(
                ts_col,
                expr(
                    f"CASE WHEN year({ts_col}) BETWEEN 1400 AND 1600 "
                    f"THEN {ts_col} + INTERVAL 621 YEARS "
                    f"ELSE {ts_col} END"
                ),
            )

        pdf = insert_df.toPandas()
        print(f"[Batch {batch_id}] {cat} pandas rows: {len(pdf)}")

        # Fill null source values (clickhouse-connect rejects None in non-nullable String columns)
        pdf["source"] = pdf["source"].fillna("unknown")

        client.insert_df(table="prices_tick", df=pdf)
        print(f"[Batch {batch_id}] Wrote {total} rows to ClickHouse ({cat})")

        cached_df.unpersist()

    return write_to_clickhouse


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def infer_silver_schema(spark: SparkSession, silver_base: str) -> StructType:
    """Infer Silver Parquet schema from an existing batch file.

    Falls back to a static schema if no data exists yet.
    """
    import time

    for attempt in range(60):
        for cat in CATEGORIES:
            path = f"{silver_base}/category={cat.capitalize()}"
            try:
                schema = spark.read.format("parquet").load(path).schema
                if schema and len(schema) > 0:
                    print(f"Inferred schema from {path}: {schema}")
                    return schema
            except Exception:
                pass
        if attempt == 0:
            print("Waiting for Silver data to appear...")
        time.sleep(5)

    # Fallback: hardcoded schema matching silver_transform.py output
    print("WARNING: No Silver files found — using fallback schema")
    from pyspark.sql.types import (
        DoubleType, LongType, StringType, StructField, TimestampType,
    )
    return StructType([
        StructField("asset_name", StringType(), True),
        StructField("current_price", LongType(), True),
        StructField("min_1h", LongType(), True),
        StructField("max_1h", LongType(), True),
        StructField("min_12h", LongType(), True),
        StructField("max_12h", LongType(), True),
        StructField("change_1h_pct", DoubleType(), True),
        StructField("change_12h_pct", DoubleType(), True),
        StructField("spread_1h", DoubleType(), True),
        StructField("spread_12h", DoubleType(), True),
        StructField("volatility_ratio", DoubleType(), True),
        StructField("ingestion_delay_ms", DoubleType(), True),
        StructField("timestamp", TimestampType(), True),
        StructField("ingestion_ts", TimestampType(), True),
        StructField("source", StringType(), True),
        StructField("processing_ts", TimestampType(), True),
    ])


def main() -> None:
    spark = build_spark_session()

    silver_base = f"{SILVER_BASE}/prices"
    checkpoint_base = f"{CHECKPOINT_BASE}"

    print(f"Silver source:  {silver_base}")
    print(f"ClickHouse:     clickhouse:8123 (native)")
    print(f"Checkpoint:     {checkpoint_base}")
    print(f"Trigger:        {TRIGGER_INTERVAL}")

    # Infer schema once — same schema for all categories
    silver_schema = infer_silver_schema(spark, silver_base)

    streams = []
    for cat in CATEGORIES:
        silver_cat_path = f"{silver_base}/category={cat.capitalize()}"
        checkpoint_cat_path = f"{checkpoint_base}/{cat}"

        print(f"  Starting stream for {cat}: {silver_cat_path}")

        df_silver = (
            spark.readStream
            .schema(silver_schema)
            .format("parquet")
            .load(silver_cat_path)
        )

        query = (
            df_silver.writeStream
            .foreachBatch(make_write_fn(cat))
            .trigger(processingTime=TRIGGER_INTERVAL)
            .option("checkpointLocation", checkpoint_cat_path)
            .queryName(f"clickhouse_{cat}")
            .start()
        )
        streams.append(query)
        print(f"  Stream started for {cat}: {query.id}")

    print(f"\nAll {len(streams)} ClickHouse sink streams started.")
    for q in streams:
        q.awaitTermination()


if __name__ == "__main__":
    main()
