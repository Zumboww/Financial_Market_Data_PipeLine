"""
Bronze Ingestion — Spark Structured Streaming
==============================================
Reads from three Redpanda (Kafka) topics (prices.gold, prices.currency,
prices.crypto) and writes the raw, flattened data to the Bronze layer on
MinIO as Parquet.

Usage
-----
spark-submit \\
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.780 \\
  --conf spark.hadoop.fs.s3a.threads.keepalivetime=60000 \\
  --conf spark.hadoop.fs.s3a.connection.establish.timeout=30000 \\
  --conf spark.hadoop.fs.s3a.connection.timeout=200000 \\
  --conf spark.hadoop.fs.s3a.connection.ttl=300000 \\
  --conf spark.hadoop.fs.s3a.multipart.purge.age=86400000 \\
  --conf spark.hadoop.fs.s3a.retry.interval=500 \\
  --conf spark.hadoop.fs.s3a.retry.throttle.interval=100 \\
  services/spark_jobs/bronze_ingestion.py
"""

from __future__ import annotations

import os
from typing import Any, Dict

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    col,
    dayofmonth,
    from_json,
    month,
    to_timestamp,
    year,
)
from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
)

CATEGORY_TOPIC_MAP: Dict[str, str] = {
    "gold": "prices.gold",
    "currency": "prices.currency",
    "crypto": "prices.crypto",
}

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "redpanda:29092")
CHECKPOINT_BASE = os.getenv("CHECKPOINT_BASE", "/spark-data/checkpoints/bronze")
BRONZE_BASE = os.getenv("BRONZE_BASE", "s3a://raw-data/bronze")
TRIGGER_INTERVAL = os.getenv("TRIGGER_INTERVAL", "30 seconds")

MESSAGE_SCHEMA = StructType([
    StructField("asset_name", StringType(), nullable=False),
    StructField("category", StringType(), nullable=False),
    StructField("current_price", LongType(), nullable=False),
    StructField("min_1h", LongType(), nullable=False),
    StructField("max_1h", LongType(), nullable=False),
    StructField("min_12h", LongType(), nullable=False),
    StructField("max_12h", LongType(), nullable=False),
    StructField("change_1h_pct", DoubleType(), nullable=False),
    StructField("change_12h_pct", DoubleType(), nullable=False),
    StructField("timestamp", StringType(), nullable=True),
    StructField("ingestion_ts", StringType(), nullable=False),
    StructField("source", StringType(), nullable=False),
])


def build_spark_session(app_name: str = "BronzeIngestion") -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.streaming.schemaInference", "true")
        .getOrCreate()
    )


def read_kafka_stream(spark: SparkSession, topic: str) -> DataFrame:
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .option("maxOffsetsPerTrigger", 10000)
        .load()
        .select(
            col("topic"),
            col("partition"),
            col("offset"),
            col("timestamp").alias("kafka_ts"),
            from_json(col("value").cast("string"), MESSAGE_SCHEMA).alias("data"),
        )
        .select("topic", "partition", "offset", "kafka_ts", "data.*")
        .withColumn("ingestion_ts", to_timestamp(col("ingestion_ts"), "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX"))
        .withColumn("year", year(col("ingestion_ts")))
        .withColumn("month", month(col("ingestion_ts")))
        .withColumn("day", dayofmonth(col("ingestion_ts")))
    )


def main() -> None:
    spark = build_spark_session()
    print(f"Starting Bronze ingestion from {list(CATEGORY_TOPIC_MAP.values())}")
    print(f"Bronze path: {BRONZE_BASE}")
    print(f"Checkpoint path: {CHECKPOINT_BASE}")

    streams = []
    for cat_key, topic in CATEGORY_TOPIC_MAP.items():
        stream_df = read_kafka_stream(spark, topic)
        query = (
            stream_df.writeStream
            .format("parquet")
            .option("path", f"{BRONZE_BASE}/prices/{cat_key}")
            .option("checkpointLocation", f"{CHECKPOINT_BASE}/{cat_key}")
            .partitionBy("year", "month", "day")
            .trigger(processingTime=TRIGGER_INTERVAL)
            .outputMode("append")
            .queryName(f"bronze_{cat_key}")
            .start()
        )
        streams.append(query)
        print(f"  Stream started for {topic}")

    for q in streams:
        q.awaitTermination()


if __name__ == "__main__":
    main()
