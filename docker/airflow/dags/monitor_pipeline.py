from __future__ import annotations

from datetime import datetime, timedelta

from airflow.sdk import DAG
from airflow.sdk import task

from pipeline_utils import (
    get_clickhouse_latest_ts,
    get_clickhouse_row_count,
    is_app_running,
    restart_spark_job,
    SPARK_APP_NAMES,
)


with DAG(
    dag_id="monitor_pipeline",
    description="Check pipeline health every 5 min, auto-restart dead streaming jobs",
    schedule="*/5 * * * *",
    start_date=datetime(2026, 6, 1),
    catchup=False,
    tags=["pipeline", "monitor"],
    default_args={
        "owner": "zumboww",
        "retries": 2,
        "retry_delay": timedelta(minutes=1),
    },
) as dag:

    @task(task_id="check_pipeline_health")
    def check_pipeline():
        results = {}
        for name, app_name in SPARK_APP_NAMES.items():
            running = is_app_running(app_name)
            results[name] = {"expected": app_name, "running": running}
            if not running:
                print(f"[WARN] {app_name} is DEAD", flush=True)
            else:
                print(f"[OK] {app_name} is RUNNING", flush=True)

        rows = get_clickhouse_row_count()
        latest = get_clickhouse_latest_ts()
        if rows is not None:
            print(f"[OK] ClickHouse: {rows} rows, last at {latest}", flush=True)
            results["clickhouse_rows"] = rows
            results["clickhouse_latest_ts"] = latest
        else:
            print("[WARN] ClickHouse unreachable", flush=True)

        return results

    @task(task_id="restart_dead_jobs")
    def restart_dead(results: dict):
        restarted = []
        for name in ["bronze", "silver", "clickhouse"]:
            if not results.get(name, {}).get("running", False):
                print(f"Restarting {name}...", flush=True)
                restart_spark_job(name)
                restarted.append(name)
        if not restarted:
            print("All jobs healthy - no restart needed", flush=True)
        return restarted

    health = check_pipeline()
    restart_dead(health)
