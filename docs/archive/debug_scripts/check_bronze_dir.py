from pyspark.sql import SparkSession
spark = SparkSession.builder.appName('CheckBronzeDir') \
  .config('spark.hadoop.fs.s3a.endpoint', 'http://minio:9000') \
  .config('spark.hadoop.fs.s3a.path.style.access', 'true') \
  .config('spark.hadoop.fs.s3a.access.key', 'zum_user') \
  .config('spark.hadoop.fs.s3a.secret.key', 'zum_pass') \
  .config('spark.hadoop.fs.s3a.threads.keepalivetime', 60000) \
  .config('spark.hadoop.fs.s3a.connection.establish.timeout', 30000) \
  .config('spark.hadoop.fs.s3a.connection.timeout', 200000) \
  .config('spark.hadoop.fs.s3a.connection.ttl', 300000) \
  .config('spark.hadoop.fs.s3a.multipart.purge.age', 86400000) \
  .config('spark.hadoop.fs.s3a.retry.interval', 500) \
  .config('spark.hadoop.fs.s3a.retry.throttle.interval', 100) \
  .config('spark.hadoop.fs.s3a.aws.credentials.provider', 'org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider') \
  .getOrCreate()
fs = spark._jvm.org.apache.hadoop.fs.FileSystem.get(spark._jsc.hadoopConfiguration())
for cat in ['gold', 'currency', 'crypto']:
    p = spark._jvm.org.apache.hadoop.fs.Path('s3a://raw-data/bronze/prices/' + cat)
    exists = fs.exists(p)
    print(cat + ': exists=' + str(exists))
spark.stop()
