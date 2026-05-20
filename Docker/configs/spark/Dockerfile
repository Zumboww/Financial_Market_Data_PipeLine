FROM docker.arvancloud.ir/apache/spark:4.1.1-scala2.13-java21-python3-ubuntu

USER root
ENV SPARK_HOME=/opt/spark

# -------------------------------------------------------
# Use Iranian mirrors (ArvanCloud + Runflare)
# -------------------------------------------------------
RUN sed -i 's|http://archive.ubuntu.com|http://mirror.arvancloud.ir|g' /etc/apt/sources.list && \
    sed -i 's|http://security.ubuntu.com|http://mirror.arvancloud.ir|g' /etc/apt/sources.list

# -------------------------------------------------------
# Install system deps
# -------------------------------------------------------
RUN apt-get update \
 && apt-get -o Acquire::Retries=5 \
            -o Acquire::http::Timeout=30 \
            -o Acquire::https::Timeout=30 \
            install -y --no-install-recommends \
            curl wget python3-pip python3-setuptools python3-dev build-essential ssh \
 && apt-get clean \
 && rm -rf /var/lib/apt/lists/*

# -------------------------------------------------------
# Install Python deps using Runflare PyPI mirror
# -------------------------------------------------------
COPY requirements.txt /tmp/
RUN pip3 install -i https://mirror-pypi.runflare.com/simple -r /tmp/requirements.txt

# -------------------------------------------------------
# Remove WRONG Kafka JARs installed by mistake
# (very important — prevents ClassNotFoundErrors)
# -------------------------------------------------------
RUN rm -f \
  $SPARK_HOME/jars/spark-sql-kafka-0-10_2.13-4.1.1.jar \
  $SPARK_HOME/jars/kafka-clients-4.1.1.jar || true

# -------------------------------------------------------
# Check certificate
# -------------------------------------------------------
RUN echo "check_certificate = off" >> ~/.wgetrc

# -------------------------------------------------------
# Download the CORRECT Spark 4 Kafka connector stack
# -------------------------------------------------------
RUN wget -P $SPARK_HOME/jars/ https://mirror-maven.runflare.com/maven2/org/apache/spark/spark-sql-kafka-0-10_2.13/4.1.1/spark-sql-kafka-0-10_2.13-4.1.1.jar \
 && wget -P $SPARK_HOME/jars/ https://mirror-maven.runflare.com/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.13/4.1.1/spark-token-provider-kafka-0-10_2.13-4.1.1.jar \
 && wget -P $SPARK_HOME/jars/ https://mirror-maven.runflare.com/maven2/org/apache/kafka/kafka-clients/3.9.1/kafka-clients-3.9.1.jar \
 && wget -P $SPARK_HOME/jars/ https://mirror-maven.runflare.com/maven2/org/apache/commons/commons-pool2/2.12.0/commons-pool2-2.12.0.jar \
 && wget -P $SPARK_HOME/jars/ https://mirror-maven.runflare.com/maven2/org/scala-lang/modules/scala-parallel-collections_2.13/1.2.0/scala-parallel-collections_2.13-1.2.0.jar \ 
 && wget -P $SPARK_HOME/jars/ https://mirror-maven.runflare.com/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
 && wget -P $SPARK_HOME/jars/ https://mirror-maven.runflare.com/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar

# -------------------------------------------------------
# Copy Spark configuration
# -------------------------------------------------------
COPY conf/spark-defaults.conf $SPARK_HOME/conf/

# -------------------------------------------------------
# Cleanup (optional)
# -------------------------------------------------------
RUN chmod -R 755 $SPARK_HOME/jars/ && \
    chown -R root:root $SPARK_HOME/jars/

WORKDIR $SPARK_HOME

# -------------------------------------------------------
# EXPOSE your ports
# -------------------------------------------------------
EXPOSE 4040 4041 4042 8080 8081 8082 8888
