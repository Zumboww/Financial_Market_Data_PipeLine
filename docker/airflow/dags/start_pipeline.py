from __future__ import annotations

from datetime import datetime

from airflow.sdk import DAG
from airflow.sdk import task

from pipeline_utils import submit_spark_job


with DAG(
    dag_id="start_pipeline",
    description="Start all 3 Spark streaming jobs (Bronze -> Silver -> ClickHouse sink)",
    schedule=None,
    start_date=datetime(2026, 6, 1),
    catchup=False,
    tags=["pipeline", "start"],
    default_args={
        "owner": "zumboww",
        "retries": 1,
    },
) as dag:

    @task(task_id="start_bronze")
    def start_bronze():
        return submit_spark_job("bronze")

    @task(task_id="start_silver")
    def start_silver():
        return submit_spark_job("silver")

    @task(task_id="start_clickhouse")
    def start_clickhouse():
        return submit_spark_job("clickhouse")

    bronze = start_bronze()
    silver = start_silver()
    clickhouse = start_clickhouse()

    bronze >> silver >> clickhouse
