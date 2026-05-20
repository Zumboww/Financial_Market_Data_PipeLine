import findspark
findspark.init()

import pyspark
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("DebugWeatherStream") \
    .getOrCreate()

# Read from Kafka for debugging
df = spark.readStream \
    .format("org.apache.spark.sql.kafka.connector") \
    .option("kafka.bootstrap.servers", "redpanda:9092") \
    .option("subscribe", "weather_raw") \
    .load()

# Show some raw data
query = df.selectExpr("CAST(value AS STRING) as json_value").writeStream \
    .format("console") \
    .option("truncate", "false") \
    .start()

# Keep the stream alive
query.awaitTermination()
