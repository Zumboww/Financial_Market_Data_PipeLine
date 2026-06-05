FROM docker.arvancloud.ir/apache/spark:4.1.1-scala2.13-java21-python3-ubuntu

USER root
ENV SPARK_HOME=/opt/spark

# Install system deps
RUN apt-get update \
 && apt-get -o Acquire::Retries=5 \
            -o Acquire::http::Timeout=30 \
            -o Acquire::https::Timeout=30 \
            install -y --no-install-recommends \
            curl wget python3-pip python3-setuptools python3-dev build-essential ssh \
 && apt-get clean \
 && rm -rf /var/lib/apt/lists/*


COPY requirements/requirements-spark.txt /tmp/
RUN pip3 install -r /tmp/requirements-spark.txt

COPY spark/config/spark-defaults.conf $SPARK_HOME/conf/
RUN echo "spark.jars.ivy /opt/spark" >> $SPARK_HOME/conf/spark-defaults.conf

# Pre-download Maven JARs (avoids 10+ min cold-start on first spark-submit)
# Uses a dummy local-mode spark job to force Ivy resolution of all packages
RUN mkdir -p /opt/spark/cache /tmp/spark-precache \
 && echo "from pyspark.sql import SparkSession; SparkSession.builder.master('local[*]').getOrCreate().stop()" \
    > /tmp/spark-precache/_precache.py \
 && $SPARK_HOME/bin/spark-submit --master "local[*]" --deploy-mode client \
    --packages "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1,org.apache.hadoop:hadoop-aws:3.3.4,org.apache.hadoop:hadoop-aws:3.4.1,com.amazonaws:aws-java-sdk-bundle:1.12.780" \
    --conf "spark.jars.ivy=/opt/spark/cache" \
    /tmp/spark-precache/_precache.py 2>/dev/null || true \
 && rm -rf /tmp/spark-precache

WORKDIR $SPARK_HOME
EXPOSE 4040 4041 4042 8083 8081 8082 8888