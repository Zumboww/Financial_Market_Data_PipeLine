#!/usr/bin/env bash
# =========================================================================
# Spark Job Runner — via docker exec spark-master
# =========================================================================
# Submits Spark jobs to the cluster running inside Docker.
#
# Usage:
#   ./run_spark_job.sh bronze                 # Run Bronze streaming ingestion
#   ./run_spark_job.sh silver                 # Run Silver streaming transform
#   ./run_spark_job.sh silver_to_clickhouse   # Run ClickHouse sink
#   ./run_spark_job.sh gold                   # (deprecated) prints info about MVs
#
# Environment variables (with defaults):
#   SPARK_MASTER       spark://spark-master:7077
#   KAFKA_BOOTSTRAP    redpanda:29092
#   BRONZE_BASE        s3a://raw-data/bronze
#   SILVER_BASE        s3a://processed-data/silver
#   GOLD_BASE          s3a://processed-data/gold
# =========================================================================

set -euo pipefail

JOB_NAME="${1:-}"
SPARK_MASTER="${SPARK_MASTER:-spark://spark-master:7077}"

# Base shared config
BASE_CONF=(
  --conf "spark.hadoop.fs.s3a.endpoint=http://minio:9000"
  --conf "spark.hadoop.fs.s3a.access.key=${MINIO_ROOT_USER:-zum_user}"
  --conf "spark.hadoop.fs.s3a.secret.key=${MINIO_ROOT_PASSWORD:-zum_pass}"
  --conf "spark.hadoop.fs.s3a.path.style.access=true"
  --conf "spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem"
  --conf "spark.hadoop.fs.s3a.aws.credentials.provider=org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
  --conf "spark.hadoop.fs.s3a.threads.keepalivetime=60000"
  --conf "spark.hadoop.fs.s3a.connection.establish.timeout=30000"
  --conf "spark.hadoop.fs.s3a.connection.timeout=200000"
  --conf "spark.hadoop.fs.s3a.connection.ttl=300000"
  --conf "spark.hadoop.fs.s3a.multipart.purge.age=86400000"
  --conf "spark.hadoop.fs.s3a.retry.interval=500"
  --conf "spark.hadoop.fs.s3a.retry.throttle.interval=100"
  --conf "spark.sql.streaming.metricsEnabled=false"
)

case "${JOB_NAME}" in
  bronze)
    JOB_FILE="/spark-app/bronze_ingestion.py"
    PACKAGES="org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.780"
    EXTRA_CONF=(--conf "spark.sql.streaming.schemaInference=true")
    ;;
  silver)
    JOB_FILE="/spark-app/silver_transform.py"
    PACKAGES="org.apache.hadoop:hadoop-aws:3.4.1,com.amazonaws:aws-java-sdk-bundle:1.12.780"
    EXTRA_CONF=(--conf "spark.sql.adaptive.enabled=true")
    ;;
  gold)
    echo "Gold batch layer is deprecated — replaced by ClickHouse materialized views."
    exit 0
    ;;
  silver_to_clickhouse)
    JOB_FILE="/spark-app/silver_to_clickhouse.py"
    PACKAGES="org.apache.hadoop:hadoop-aws:3.4.1,com.amazonaws:aws-java-sdk-bundle:1.12.780"
    EXTRA_CONF=()
    ;;
  *)
    echo "Usage: $0 {bronze|silver|silver_to_clickhouse}"
    exit 1
    ;;
esac

echo "========================================================================="
echo "  Job        : ${JOB_NAME}"
echo "  File       : ${JOB_FILE}"
echo "  Master     : ${SPARK_MASTER}"
echo "========================================================================="

docker exec -d spark-master spark-submit \
  --master "${SPARK_MASTER}" \
  --packages "${PACKAGES}" \
  --deploy-mode client \
  "${BASE_CONF[@]}" \
  "${EXTRA_CONF[@]}" \
  "${JOB_FILE}"

echo "Job '${JOB_NAME}' submitted. Check Spark UI at http://localhost:9083"
