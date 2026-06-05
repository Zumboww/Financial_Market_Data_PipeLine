from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.sensors.python import PythonSensor
from minio import Minio

SCRIPTS_HOST_PATH = os.environ["HOST_SCRIPTS_PATH"]
NETWORK_NAME = f'{os.environ.get("APP_NAME", "zumboww")}_network'

DEFAULT_ARGS = {
    "owner": "zumboww",
    "depends_on_past": False,
    "email_on_failure": True,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


def _check_bronze_data() -> bool:
    client = Minio(
        "minio:9000",
        access_key=os.environ["MINIO_ROOT_USER"],
        secret_key=os.environ["MINIO_ROOT_PASSWORD"],
        secure=False,
    )
    objects = client.list_objects(
        "raw-data", prefix="bronze/prices/", recursive=False
    )
    return len(list(objects)) > 0


def _check_silver_data() -> bool:
    client = Minio(
        "minio:9000",
        access_key=os.environ["MINIO_ROOT_USER"],
        secret_key=os.environ["MINIO_ROOT_PASSWORD"],
        secure=False,
    )
    objects = client.list_objects(
        "processed-data", prefix="silver/prices/", recursive=True
    )
    return len(list(objects)) > 0


S3A_CONF = [
    "--conf", "spark.hadoop.fs.s3a.endpoint=http://minio:9000",
    "--conf", f"spark.hadoop.fs.s3a.access.key={os.environ['MINIO_ROOT_USER']}",
    "--conf", f"spark.hadoop.fs.s3a.secret.key={os.environ['MINIO_ROOT_PASSWORD']}",
    "--conf", "spark.hadoop.fs.s3a.path.style.access=true",
    "--conf", "spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem",
    "--conf", "spark.hadoop.fs.s3a.aws.credentials.provider=org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
    "--conf", "spark.hadoop.fs.s3a.threads.keepalivetime=60000",
    "--conf", "spark.hadoop.fs.s3a.connection.establish.timeout=30000",
    "--conf", "spark.hadoop.fs.s3a.connection.timeout=200000",
    "--conf", "spark.hadoop.fs.s3a.connection.ttl=300000",
    "--conf", "spark.hadoop.fs.s3a.multipart.purge.age=86400000",
    "--conf", "spark.hadoop.fs.s3a.retry.interval=500",
    "--conf", "spark.hadoop.fs.s3a.retry.throttle.interval=100",
]

GOLD_PACKAGES = [
    "--packages", "org.apache.hadoop:hadoop-aws:3.4.1,com.amazonaws:aws-java-sdk-bundle:1.12.780",
]


def _build_gold_command() -> list[str]:
    return [
        "--master", "spark://spark-master:7077",
        "--deploy-mode", "client",
        *GOLD_PACKAGES,
        *S3A_CONF,
        "/spark-app/gold_aggregation.py",
    ]


with DAG(
    dag_id="price_pipeline",
    default_args=DEFAULT_ARGS,
    description="Medallion pipeline: check Bronze → Gold aggregation (Silver runs as streaming)",
    schedule="@hourly",
    start_date=datetime(2025, 5, 1),
    catchup=False,
    tags=["medallion", "prices", "gold", "crypto", "currency"],
) as dag:

    check_bronze = PythonSensor(
        task_id="check_bronze_data",
        python_callable=_check_bronze_data,
        timeout=60 * 30,
        poke_interval=60 * 2,
        mode="reschedule",
        soft_fail=False,
    )

    check_silver = PythonSensor(
        task_id="check_silver_data",
        python_callable=_check_silver_data,
        timeout=60 * 30,
        poke_interval=60 * 2,
        mode="reschedule",
        soft_fail=False,
    )

    run_gold = DockerOperator(
        task_id="run_gold_aggregation",
        image="financialAPI/spark4:zumboww",
        api_version="auto",
        auto_remove=True,
        network_mode=NETWORK_NAME,
        docker_url="unix://var/run/docker.sock",
        entrypoint="/opt/spark/bin/spark-submit",
        command=_build_gold_command(),
        volumes=[f"{SCRIPTS_HOST_PATH}:/spark-app:ro"],
        mount_tmp_dir=False,
        execution_timeout=timedelta(hours=1),
    )

    check_bronze >> check_silver >> run_gold
