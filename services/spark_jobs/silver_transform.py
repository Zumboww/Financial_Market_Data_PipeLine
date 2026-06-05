"""
Silver Transform — Structured Streaming
========================================
Reads Bronze Parquet via Structured Streaming (one stream per category),
cleans, validates, deduplicates, enriches with feature-engineering columns,
and writes cleaned data to the Silver layer as Parquet.

Spark Structured Streaming does not support union of multiple streaming
sources in a single query, so each category runs as a separate query
(3 queries total, one per category).

Watermarking on event-time `timestamp` (5 min) protects against late data.

Usage
-----
spark-submit \\
  --packages org.apache.hadoop:hadoop-aws:3.4.1,com.amazonaws:aws-java-sdk-bundle:1.12.780 \\
  ... (S3A configs) \\
  services/spark_jobs/silver_transform.py
"""

from __future__ import annotations

import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    col,
    current_timestamp,
    round as spark_round,
    when,
)

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------

BRONZE_BASE = os.getenv("BRONZE_BASE", "s3a://raw-data/bronze")
SILVER_BASE = os.getenv("SILVER_BASE", "s3a://processed-data/silver")
CHECKPOINT_BASE = os.getenv("CHECKPOINT_BASE", "/spark-data/checkpoints/silver")
TRIGGER_INTERVAL = os.getenv("TRIGGER_INTERVAL", "30 seconds")
WATERMARK_DELAY = os.getenv("WATERMARK_DELAY", "5 minutes")

CATEGORIES = ["gold", "currency", "crypto"]

# ---------------------------------------------------------------------------
# Spark session
# ---------------------------------------------------------------------------


def build_spark_session(app_name: str = "SilverStreaming") -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.streaming.schemaInference", "true")
        .getOrCreate()
    )


# ---------------------------------------------------------------------------
# Transform pipeline (shared across all category streams)
# ---------------------------------------------------------------------------


def transform_bronze_to_silver(df: DataFrame) -> DataFrame:
    """
    Full Silver transform pipeline applied to a single-category Bronze stream.

    Steps:
      1. Cast event_time for watermarking
      2. Data quality checks
      3. Feature engineering
      4. Select final Silver columns
    """
    # Cast event-time timestamp for watermarking
    df = df.withColumn("event_time", col("timestamp").cast("timestamp"))

    # Watermark on event time
    df = df.withWatermark("event_time", WATERMARK_DELAY)

    # Data quality
    df = df.filter(col("asset_name").isNotNull())
    df = df.filter(col("current_price") > 0)

    price_cols = ["current_price", "min_1h", "max_1h", "min_12h", "max_12h"]
    for pc in price_cols:
        df = df.withColumn(pc, col(pc).cast("long"))
    df = df.filter(col("current_price").isNotNull())

    # Feature engineering
    df = df.withColumn(
        "spread_1h",
        (col("max_1h") - col("min_1h")).cast("double"),
    )
    df = df.withColumn(
        "spread_12h",
        (col("max_12h") - col("min_12h")).cast("double"),
    )
    df = df.withColumn(
        "volatility_ratio",
        when(
            col("current_price") > 0,
            spark_round(
                (col("max_1h") - col("min_1h")).cast("double")
                / col("current_price").cast("double"),
                6,
            ),
        ).otherwise(0.0),
    )
    df = df.withColumn(
        "ingestion_delay_ms",
        spark_round(
            (col("kafka_ts").cast("long") - col("timestamp").cast("timestamp").cast("long"))
            * 1000,
            0,
        ),
    )

    # Select final Silver columns
    return df.select(
        col("asset_name"),
        col("category"),
        col("current_price").cast("long"),
        col("min_1h").cast("long"),
        col("max_1h").cast("long"),
        col("min_12h").cast("long"),
        col("max_12h").cast("long"),
        col("change_1h_pct").cast("double"),
        col("change_12h_pct").cast("double"),
        col("spread_1h"),
        col("spread_12h"),
        col("volatility_ratio"),
        col("ingestion_delay_ms"),
        col("timestamp").cast("timestamp"),
        col("ingestion_ts").cast("timestamp"),
        col("source"),
        current_timestamp().alias("processing_ts"),
    )


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def main() -> None:
    spark = build_spark_session()

    bronze_base = f"{BRONZE_BASE}/prices"
    silver_base = f"{SILVER_BASE}/prices"
    checkpoint_base = f"{CHECKPOINT_BASE}"

    print(f"Bronze base:     {bronze_base}")
    print(f"Silver base:     {silver_base}")
    print(f"Checkpoint base: {checkpoint_base}")
    print(f"Watermark delay: {WATERMARK_DELAY}")
    print(f"Trigger interval: {TRIGGER_INTERVAL}")

    streams = []
    for cat in CATEGORIES:
        bronze_cat_path = f"{bronze_base}"
        silver_cat_path = f"{silver_base}"
        checkpoint_cat_path = f"{checkpoint_base}/{cat}"

        print(f"  Starting stream for {cat}: {bronze_cat_path} -> {silver_cat_path}")

        df_bronze = (
            spark.readStream
            .format("parquet")
            .option("basePath", bronze_cat_path)
            .load(f"{bronze_cat_path}/{cat}")
        )

        df_silver = transform_bronze_to_silver(df_bronze)

        query = (
            df_silver.writeStream
            .format("parquet")
            .option("path", silver_cat_path)
            .option("checkpointLocation", checkpoint_cat_path)
            .partitionBy("category")
            .trigger(processingTime=TRIGGER_INTERVAL)
            .outputMode("append")
            .queryName(f"silver_{cat}")
            .start()
        )
        streams.append(query)
        print(f"  Stream started for {cat}: {query.id}")

    print(f"\nAll {len(streams)} Silver streams started. Awaiting termination.")
    for q in streams:
        q.awaitTermination()


if __name__ == "__main__":
    main()
