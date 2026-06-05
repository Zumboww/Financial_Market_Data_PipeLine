from pyspark.sql import SparkSession
spark = SparkSession.builder.appName('VerifyGold') \
  .config('spark.hadoop.fs.s3a.endpoint', 'http://minio:9000') \
  .config('spark.hadoop.fs.s3a.path.style.access', 'true') \
  .config('spark.hadoop.fs.s3a.access.key', 'zum_user') \
  .config('spark.hadoop.fs.s3a.secret.key', 'zum_pass') \
  .config('spark.hadoop.fs.s3a.aws.credentials.provider', 'org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider') \
  .config('spark.hadoop.fs.s3a.threads.keepalivetime', '60000') \
  .config('spark.hadoop.fs.s3a.connection.establish.timeout', '30000') \
  .config('spark.hadoop.fs.s3a.connection.timeout', '200000') \
  .config('spark.hadoop.fs.s3a.connection.ttl', '300000') \
  .config('spark.hadoop.fs.s3a.multipart.purge.age', '86400000') \
  .config('spark.hadoop.fs.s3a.retry.interval', 500) \
  .config('spark.hadoop.fs.s3a.retry.throttle.interval', 100) \
  .getOrCreate()
for t in ['gold_prices', 'gold_top_movers', 'gold_category_summary']:
    print(f'=== {t} ===')
    df = spark.read.parquet(f's3a://processed-data/gold/{t}')
    df.show(5, truncate=False)
    print(f'Rows: {df.count()}')
spark.stop()
