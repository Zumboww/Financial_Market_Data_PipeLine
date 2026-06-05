"""
Gold Aggregation — Batch Job
==============================
Reads the Silver Parquet table and computes analytical views for dashboards
and reporting.

Output tables (all in Gold layer, Parquet format):
  - gold_prices            : latest price snapshot per asset
  - gold_top_movers        : top/bottom assets by 1h change %
  - gold_category_summary  : category-level aggregates

Usage
-----
spark-submit services/spark_jobs/gold_aggregation.py
"""

from __future__ import annotations

import os
import sys
from datetime import datetime, timezone
from typing import Any, Dict, List

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    col,
    count,
    desc,
    lit,
    max as spark_max,
    min as spark_min,
    round as spark_round,
    row_number,
    avg,
    when,
    current_timestamp,
)
from pyspark.sql.types import DecimalType
from pyspark.sql.window import Window

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------

SILVER_BASE = os.getenv("SILVER_BASE", "s3a://processed-data/silver")
GOLD_BASE = os.getenv("GOLD_BASE", "s3a://processed-data/gold")

PRICE_DECIMAL_PRECISION = 18
PRICE_DECIMAL_SCALE = 2

# ---------------------------------------------------------------------------
# Spark session
# ---------------------------------------------------------------------------


def build_spark_session(app_name: str = "GoldAggregation") -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )


# ---------------------------------------------------------------------------
# Gold table builders
# ---------------------------------------------------------------------------


def build_latest_snapshot(spark: SparkSession, df: DataFrame) -> DataFrame:
    """
    Latest price per asset (most recent kafka_ts).

    Stored as `gold_prices`.
    """
    window_spec = Window.partitionBy("asset_name").orderBy(desc("kafka_ts"))

    return (
        df.withColumn("_rn", row_number().over(window_spec))
        .filter(col("_rn") == 1)
        .drop("_rn", "topic", "partition", "offset", "kafka_ts", "processing_ts")
        .withColumn("computed_at", current_timestamp())
        .select(
            col("asset_name"),
            col("category"),
            col("source"),
            spark_round(col("current_price") / 1e0, PRICE_DECIMAL_SCALE)
            .cast(DecimalType(PRICE_DECIMAL_PRECISION, PRICE_DECIMAL_SCALE))
            .alias("current_price"),
            col("change_1h_pct"),
            col("change_12h_pct"),
            col("computed_at"),
        )
    )


def build_top_movers(df: DataFrame, top_n: int = 10) -> DataFrame:
    """
    Top *top_n* assets by 1h change % (both gainers and losers).

    Stored as `gold_top_movers`.
    """
    window_asc = Window.orderBy(col("change_1h_pct").asc())
    window_desc = Window.orderBy(col("change_1h_pct").desc())

    gainers = (
        df.withColumn("_rn", row_number().over(window_desc))
        .filter(col("_rn") <= top_n)
        .withColumn("direction", lit("GAINER"))
    )

    losers = (
        df.withColumn("_rn", row_number().over(window_asc))
        .filter(col("_rn") <= top_n)
        .withColumn("direction", lit("LOSER"))
    )

    return gainers.union(losers).select(
        col("direction"),
        col("asset_name"),
        col("category"),
        col("source"),
        col("change_1h_pct"),
        col("current_price"),
    )


def build_category_summary(df: DataFrame) -> DataFrame:
    """
    Per-category aggregate statistics.

    Stored as `gold_category_summary`.
    """
    return df.groupBy("category", "source").agg(
        count("*").alias("num_assets"),
        spark_round(avg("current_price"), PRICE_DECIMAL_SCALE)
        .cast(DecimalType(PRICE_DECIMAL_PRECISION, PRICE_DECIMAL_SCALE))
        .alias("avg_price"),
        spark_round(spark_min("current_price"), PRICE_DECIMAL_SCALE)
        .cast(DecimalType(PRICE_DECIMAL_PRECISION, PRICE_DECIMAL_SCALE))
        .alias("min_price"),
        spark_round(spark_max("current_price"), PRICE_DECIMAL_SCALE)
        .cast(DecimalType(PRICE_DECIMAL_PRECISION, PRICE_DECIMAL_SCALE))
        .alias("max_price"),
        spark_round(avg("change_1h_pct"), 2).alias("avg_change_1h_pct"),
        spark_round(avg("change_12h_pct"), 2).alias("avg_change_12h_pct"),
    )


# ---------------------------------------------------------------------------
# Writer helper
# ---------------------------------------------------------------------------


def write_gold_table(df: DataFrame, table_name: str, partition_col: str = None) -> None:
    """Write a Gold DataFrame to Parquet."""
    path = f"{GOLD_BASE}/{table_name}"
    writer = df.write.mode("overwrite").format("parquet")
    if partition_col:
        writer = writer.partitionBy(partition_col)
    writer.save(path)
    print(f"  ✓ Wrote {table_name} ({df.count()} rows)")


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def main() -> None:
    spark = build_spark_session()

    silver_path = f"{SILVER_BASE}/prices"
    print(f"Reading Silver from: {silver_path}")

    df_silver = (
        spark.read.parquet(silver_path)
        .filter(col("asset_name").isNotNull())
    )

    total = df_silver.count()
    print(f"[Silver] Total records: {total}")

    if total == 0:
        print("[Gold] No data in Silver layer. Exiting.")
        return

    # --- Build each Gold table ---
    df_latest = build_latest_snapshot(spark, df_silver)
    write_gold_table(df_latest, "gold_prices", partition_col="category")

    df_movers = build_top_movers(df_latest)
    write_gold_table(df_movers, "gold_top_movers")

    df_category = build_category_summary(df_latest)
    write_gold_table(df_category, "gold_category_summary")

    # --- Print summary for logs ---
    print("\n[Gold] Category Summary:")
    df_category.show(truncate=False)

    print("[Gold] Top Movers (sample):")
    df_movers.show(20, truncate=False)

    print("Gold aggregation complete.")


if __name__ == "__main__":
    main()
