import os
from typing import Optional

import docker
import requests

SPARK_MASTER_URL = "http://spark-master:8080"
CLICKHOUSE_URL = "http://clickhouse:8123"

S3A_CONF = [
    "--conf", "spark.hadoop.fs.s3a.endpoint=http://minio:9000",
    "--conf", "spark.hadoop.fs.s3a.access.key=zum_user",
    "--conf", "spark.hadoop.fs.s3a.secret.key=zum_pass",
    "--conf", "spark.hadoop.fs.s3a.path.style.access=true",
    "--conf", "spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem",
]

PACKAGES = (
    "--packages "
    "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1,"
    "org.apache.hadoop:hadoop-aws:3.4.1,"
    "com.amazonaws:aws-java-sdk-bundle:1.12.780"
)

BASE_CMD = [
    "/opt/spark/bin/spark-submit",
    "--master", "spark://spark-master:7077",
    "--deploy-mode", "client",
]

STREAMING_CONF = [
    "--conf", "spark.sql.streaming.metricsEnabled=false",
    "--conf", "spark.cores.max=2",
    "--conf", "spark.executor.cores=2",
    *S3A_CONF,
]

SPARK_SCRIPTS = {
    "bronze": "/spark-app/bronze_ingestion.py",
    "silver": "/spark-app/silver_transform.py",
    "clickhouse": "/spark-app/silver_to_clickhouse.py",
}

SPARK_APP_NAMES = {
    "bronze": "BronzeIngestion",
    "silver": "SilverStreaming",
    "clickhouse": "SilverToClickHouse",
}


def get_spark_active_apps() -> list[dict]:
    resp = requests.get(f"{SPARK_MASTER_URL}/json/", timeout=10)
    resp.raise_for_status()
    data = resp.json()
    if not data:
        return []
    apps = data.get("activeapps", [])
    if isinstance(apps, str):
        return []
    return apps


def is_app_running(app_name: str) -> bool:
    apps = get_spark_active_apps()
    return any(
        a.get("name") == app_name and a.get("state") == "RUNNING"
        for a in apps
    )


def get_clickhouse_row_count(database: str = "zumboww", table: str = "prices_tick") -> Optional[int]:
    query = f"SELECT count() FROM {database}.{table}"
    resp = requests.post(
        f"{CLICKHOUSE_URL}/?database={database}&query={query}",
        timeout=10,
    )
    if resp.status_code == 200:
        return int(resp.text.strip())
    return None


def get_clickhouse_latest_ts(database: str = "zumboww", table: str = "prices_tick") -> Optional[str]:
    query = f"SELECT formatDateTime(max(timestamp), '%T') FROM {database}.{table}"
    resp = requests.post(
        f"{CLICKHOUSE_URL}/?database={database}&query={query}",
        timeout=10,
    )
    if resp.status_code == 200:
        return resp.text.strip()
    return None


def submit_spark_job(job_name: str) -> str:
    script = SPARK_SCRIPTS.get(job_name)
    if not script:
        raise ValueError(f"Unknown job: {job_name}. Choose from: {list(SPARK_SCRIPTS.keys())}")

    app_name = SPARK_APP_NAMES.get(job_name)
    if app_name and is_app_running(app_name):
        return f"App '{app_name}' already running, skipping submit"

    cmd = [
        *BASE_CMD,
        PACKAGES,
        *STREAMING_CONF,
        script,
    ]

    client = docker.from_env()
    container = client.containers.get("spark-master")
    container.exec_run(cmd=cmd, detach=True, user="root")
    return f"Submitted {job_name} via spark-submit"


def restart_spark_job(job_name: str) -> str:
    return submit_spark_job(job_name)
