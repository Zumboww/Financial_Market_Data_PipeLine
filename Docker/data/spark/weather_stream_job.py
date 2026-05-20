from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp
from pyspark.sql.types import *

# --------------------------------------------------
# Spark Session
# --------------------------------------------------

spark = SparkSession.builder \
    .appName("WeatherStreamingPipeline") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# --------------------------------------------------
# Weather JSON Schema
# adjust fields to your generator schema
# --------------------------------------------------

weather_schema = StructType([
    StructField("station_id", StringType()),
    StructField("city", StringType()),
    StructField("temperature", DoubleType()),
    StructField("humidity", DoubleType()),
    StructField("pressure", DoubleType()),
    StructField("wind_speed", DoubleType()),
    StructField("timestamp", StringType())
])

# --------------------------------------------------
# Read Stream From Kafka / Redpanda
# --------------------------------------------------

raw_df = spark.readStream \
    .format("org.apache.spark.sql.kafka.connector") \
    .option("kafka.bootstrap.servers", "redpanda:9092") \
    .option("subscribe", "weather_raw") \
    .option("startingOffsets", "latest") \
    .load()

# Kafka message value → string
json_df = raw_df.selectExpr("CAST(value AS STRING) as json")

# --------------------------------------------------
# Parse JSON
# --------------------------------------------------

parsed_df = json_df.select(
    from_json(col("json"), weather_schema).alias("data")
).select("data.*")

# Convert timestamp
weather_df = parsed_df.withColumn(
    "event_time",
    to_timestamp(col("timestamp"))
)

# --------------------------------------------------
# Partition columns
# --------------------------------------------------

weather_df = weather_df \
    .withColumn("year", col("event_time").substr(1,4)) \
    .withColumn("month", col("event_time").substr(6,2)) \
    .withColumn("day", col("event_time").substr(9,2))

# --------------------------------------------------
# Write Stream → MinIO (Parquet)
# --------------------------------------------------

query = weather_df.writeStream \
    .format("parquet") \
    .outputMode("append") \
    .option("path", "s3a://weather-data/weather/") \
    .option("checkpointLocation", "/opt/spark/data/checkpoints/weather") \
    .partitionBy("year", "month", "day") \
    .trigger(processingTime="60 seconds") \
    .start()

# --------------------------------------------------

query.awaitTermination()
