from __future__ import annotations

from datetime import datetime

import requests
from airflow.sdk import DAG
from airflow.sdk import task

from pipeline_utils import CLICKHOUSE_URL


with DAG(
    dag_id="daily_maintenance",
    description="Daily ClickHouse maintenance: OPTIMIZE, system health, summary",
    schedule="0 3 * * *",
    start_date=datetime(2026, 6, 1),
    catchup=False,
    tags=["pipeline", "maintenance"],
    default_args={
        "owner": "zumboww",
        "retries": 1,
    },
) as dag:

    @task(task_id="optimize_tables")
    def optimize_tables():
        results = []
        for table in ["prices_tick", "mv_candles_1m", "mv_daily_summary"]:
            qry = f"OPTIMIZE TABLE zumboww.{table} FINAL"
            resp = requests.post(f"{CLICKHOUSE_URL}/", data=qry, timeout=300)
            ok = resp.status_code == 200
            results.append({"table": table, "optimized": ok})
            print(f"{'[OK]' if ok else '[FAIL]'} OPTIMIZE zumboww.{table}", flush=True)
        return results

    @task(task_id="system_health")
    def system_health():
        checks = {}
        queries = {
            "total_rows": "SELECT count() FROM zumboww.prices_tick",
            "unique_assets": "SELECT uniq(asset_name) FROM zumboww.prices_tick",
            "disk_usage": "SELECT formatReadableSize(sum(bytes_on_disk)) FROM system.parts WHERE active AND database='zumboww'",
            "last_timestamp": "SELECT formatDateTime(max(timestamp), '%Y-%m-%d %T') FROM zumboww.prices_tick",
        }
        for name, qry in queries.items():
            resp = requests.post(f"{CLICKHOUSE_URL}/", data=qry, timeout=30)
            if resp.status_code == 200:
                val = resp.text.strip()
                checks[name] = val
                print(f"[OK] {name}: {val}", flush=True)
            else:
                checks[name] = None
                print(f"[FAIL] {name}", flush=True)
        return checks

    @task(task_id="check_partitions")
    def check_partitions():
        qry = """
            SELECT table, partition, formatReadableSize(sum(bytes_on_disk))
            FROM system.parts
            WHERE active AND database='zumboww'
            GROUP BY table, partition
            ORDER BY table, partition
        """
        resp = requests.post(f"{CLICKHOUSE_URL}/", data=qry, timeout=30)
        if resp.status_code == 200:
            lines = [l for l in resp.text.strip().split("\n") if l.strip()]
            print(f"Found {len(lines)} active partitions across zumboww", flush=True)
            return {"partitions": len(lines), "detail": resp.text.strip()}
        return {"partitions": 0}

    optimize_tables() >> system_health() >> check_partitions()
