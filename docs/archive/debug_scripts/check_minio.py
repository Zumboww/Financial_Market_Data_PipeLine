import sys
from pyspark.sql import SparkSession
spark = SparkSession.builder.appName('CheckMinio') \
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
for cat in ['gold', 'currency', 'crypto']:
    path = 's3a://raw-data/bronze/prices/' + cat
    try:
        fs = spark._jvm.org.apache.hadoop.fs.FileSystem.get(spark._jsc.hadoopConfiguration())
        p = spark._jvm.org.apache.hadoop.fs.Path(path)
        if fs.exists(p):
            status = fs.listStatus(p)
            names = [s.getPath().getName() for s in status]
            print(cat + ': ' + str(names))
        else:
            print(cat + ': not found')
    except Exception as e:
        print(cat + ': error - ' + str(e))
spark.stop()
