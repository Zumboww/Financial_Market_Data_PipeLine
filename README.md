# Zumboww Financial Market Data Pipeline

A **Medallion-architecture** (Bronze → Silver → ClickHouse → FastAPI) real-time data pipeline ingesting **gold, currency, and crypto** prices via Redpanda → Spark Structured Streaming → MinIO (Parquet) → ClickHouse OLAP, served through FastAPI REST endpoints and visualized in Grafana. Orchestrated with **Apache Airflow 3.2.1**.

---

## Architecture

![Architecture diagram](Architecture.png)

> A detailed PDF version is available at [`Manual_Architecture.pdf`](Manual_Architecture.pdf).

**Layers: Producers → Redpanda (Kafka) → Spark Structured Streaming (Bronze/Silver/Sink) → ClickHouse (MVs) → FastAPI → Grafana**

**Status:** Bronze ✅ · Silver ✅ · ClickHouse sink ✅ · MVs ✅ · FastAPI ✅ · Grafana ✅ · Airflow ✅

---

## Data Sources

| Source      | Producer                    | Interval  | Records/batch | Assets                                               |
| ----------- | --------------------------- | --------- | ------------- | ---------------------------------------------------- |
| `nerkh_api` | `price-fetcher-producer.py` | Every 60s | 23            | 14 gold + 5 currency + 4 crypto                      |
| `synthetic` | `fake_price_producer.py`    | Every 2s  | 6             | 2 gold (GOLD18K, SEKE_EMAMI) + 2 currency + 2 crypto |

---

## Tech Stack

| Component             | Technology                                   | Purpose                                    |
| --------------------- | -------------------------------------------- | ------------------------------------------ |
| **Real Producer**     | Python + kafka-python + Prometheus           | Nerkh API fetcher, idempotent, DLQ, gzip   |
| **Fake Producer**     | Python + kafka-python                        | Random-walk synthetic data                 |
| **Message Broker**    | Redpanda (Kafka-compatible)                  | Topics: prices.gold / .currency / .crypto  |
| **Stream Processing** | Apache Spark 4.1.1 / PySpark                 | 3 streaming jobs (Bronze, Silver, Sink)    |
| **Object Storage**    | MinIO (S3-compatible)                        | Buckets: raw-data (bronze), processed-data |
| **OLAP Database**     | ClickHouse 25.12.4.35                        | 5 materialized views, 90-day TTL           |
| **Serving Layer**     | FastAPI 0.136 + uvicorn + clickhouse-connect | 7 REST endpoints                           |
| **Orchestration**     | Apache Airflow 3.2.1 (LocalExecutor)         | 3 DAGs (start, monitor, maintenance)       |
| **Visualization**     | Grafana 12.3.3 + ClickHouse plugin v4.17.0   | Pre-provisioned datasource                 |
| **Container Runtime** | Docker Compose (Docker Desktop for Windows)  | 15 containers, shared zumboww_network      |

---

## Prerequisites

- **Docker Desktop** (Windows) with WSL2 backend
- At least **8 GB RAM** allocated to Docker
- [Optional] Nerkh API key for real data (set `API_KEY` in `.env`)

---

## Quick Start

### 1. Create the shared network

```bash
docker network create zumboww_network
```

### 2. Start infrastructure

```bash
cd docker
docker compose -f compose-minio.yaml -f compose-redpanda.yaml -f compose-spark.yaml up -d
```

> `compose-spark.yaml` depends on `minio` — always run them together or MinIO first.

### 3. Start ClickHouse and initialize

```bash
docker compose -f compose-clickhouse.yaml up -d

# Wait for healthy, then create DB/tables
docker exec clickhouse clickhouse-client --query "CREATE DATABASE IF NOT EXISTS zumboww"
docker exec -i clickhouse clickhouse-client --database=zumboww < clickhouse/init.sql
docker exec -i clickhouse clickhouse-client --database=zumboww < clickhouse/materialized_views.sql
```

### 4. Start producers

```bash
docker compose -f compose-producer.yaml up -d
```

### 5. Start Spark streaming jobs

Run in order with ~10s gaps:

```bash
docker exec -d spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 --deploy-mode client \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1,org.apache.hadoop:hadoop-aws:3.4.1,com.amazonaws:aws-java-sdk-bundle:1.12.780 \
  --conf spark.sql.streaming.metricsEnabled=false \
  --conf spark.cores.max=2 --conf spark.executor.cores=2 \
  --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 \
  --conf spark.hadoop.fs.s3a.access.key=zum_user \
  --conf spark.hadoop.fs.s3a.secret.key=zum_pass \
  --conf spark.hadoop.fs.s3a.path.style.access=true \
  --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem \
  /spark-app/bronze_ingestion.py
sleep 10

docker exec -d spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 --deploy-mode client \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1,org.apache.hadoop:hadoop-aws:3.4.1,com.amazonaws:aws-java-sdk-bundle:1.12.780 \
  --conf spark.sql.streaming.metricsEnabled=false \
  --conf spark.cores.max=2 --conf spark.executor.cores=2 \
  --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 \
  --conf spark.hadoop.fs.s3a.access.key=zum_user \
  --conf spark.hadoop.fs.s3a.secret.key=zum_pass \
  --conf spark.hadoop.fs.s3a.path.style.access=true \
  --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem \
  /spark-app/silver_transform.py
sleep 10

docker exec -d spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 --deploy-mode client \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1,org.apache.hadoop:hadoop-aws:3.4.1,com.amazonaws:aws-java-sdk-bundle:1.12.780 \
  --conf spark.sql.streaming.metricsEnabled=false \
  --conf spark.cores.max=2 --conf spark.executor.cores=2 \
  --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 \
  --conf spark.hadoop.fs.s3a.access.key=zum_user \
  --conf spark.hadoop.fs.s3a.secret.key=zum_pass \
  --conf spark.hadoop.fs.s3a.path.style.access=true \
  --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem \
  /spark-app/silver_to_clickhouse.py
```

> `--conf spark.sql.streaming.metricsEnabled=false` works around a Spark 4.1.1 Kafka NPE bug.

### 6. Start serving and visualization

```bash
docker compose -f compose-fastapi.yaml -f compose-grafana.yaml up -d
```

### 7. Verify

```bash
# Check Spark apps (should see 3 RUNNING)
curl http://localhost:9083/json/

# Check ClickHouse rows growing
docker exec clickhouse clickhouse-client --query "SELECT count() FROM zumboww.prices_tick"

# Check FastAPI
curl http://localhost:8100/health
curl http://localhost:8100/api/v1/latest
```

### 8. (Optional) Start Airflow

```bash
docker compose -f compose-airflow.yaml up -d
```

See [Airflow Orchestration](#airflow-orchestration) below for DAG details and API auth.

---

## Airflow Orchestration

Apache Airflow 3.2.1 runs 3 DAGs that automate the pipeline lifecycle. The Airflow stack is a **separate compose project** (`compose-airflow.yaml`) that connects to the existing `zumboww_network` and uses the Docker socket to launch Spark jobs.

### Architecture (Airflow 3)

```
┌─────────────────────────────┐
│  airflow-postgres           │  ← state database
└──────────┬──────────────────┘
           │
┌──────────▼──────────────────┐     ┌──────────────────────────────┐
│  airflow-apiserver (:8086)   │     │  airflow-scheduler           │
│  REST API (v2) + Execution   │────▶│  LocalExecutor + Docker SDK  │
│  JWT auth, Swagger           │     │  submits spark-submit via    │
└─────────────────────────────┘     │  /var/run/docker.sock          │
                                    └──────────────────────────────┘
┌─────────────────────────────┐
│  airflow-dag-processor       │  ← parses DAG files, syncs to DB
└─────────────────────────────┘
```

Key Airflow 3 differences from Airflow 2:

- **`dag-processor` is a separate service** (not built into the scheduler)
- **API version is `/api/v2/`** (v1 removed)
- **Auth is JWT-based** (`POST /ui/auth/token`), not HTTP Basic
- **Execution API** requires explicit `AIRFLOW__CORE__EXECUTION_API_SERVER_URL`

### DAGs

| DAG                 | Schedule       | Purpose                                                        |
| ------------------- | -------------- | -------------------------------------------------------------- |
| `start_pipeline`    | Manual trigger | Starts all 3 streaming jobs (Bronze → Silver → ClickHouse)     |
| `monitor_pipeline`  | `*/5 * * * *`  | Health checks Spark apps + ClickHouse, auto-restarts dead jobs |
| `daily_maintenance` | `0 3 * * *`    | `OPTIMIZE TABLE ... FINAL`, system health reports              |

### API Authentication

Airflow uses SimpleAuthManager with JWT tokens:

```bash
# Get token (24h expiry)
TOKEN=$(curl -s -X POST http://localhost:8086/ui/auth/token \
  -H "Content-Type: application/json" \
  -d '{"username":"azim","password":"azim"}' | python3 -c "import sys,json;print(json.load(sys.stdin)['access_token'])")

# Use token for API calls
curl -s http://localhost:8086/api/v2/dags \
  -H "Authorization: Bearer $TOKEN"

# Unpause a DAG
curl -s -X PATCH http://localhost:8086/api/v2/dags/start_pipeline \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"is_paused":false}'

# Trigger a DAG run
curl -s -X POST http://localhost:8086/api/v2/dags/start_pipeline/dagRuns \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{}'
```

### Known Airflow Quirks

1. **Docker socket permissions**: The Airflow container runs as UID 50000 but must access `/var/run/docker.sock` (owned by `root:docker`). The `airflow-init` service fixes this at startup via `chmod 666 /var/run/docker.sock`. If the socket permission error reappears, re-run: `docker exec -u root docker-airflow-scheduler-1 chmod 666 /var/run/docker.sock`

2. **DAGs are paused at creation**: Airflow sets `is_paused=true` per `AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION`. Unpause via API v2 after starting the stack.

3. **Scheduled runs stuck "queued"**: Check that `is_paused=false` on the DagModel. The API v1 endpoint silently fails in Airflow 3 — always use v2.

---

## Access Points

| Service              | URL                          | Credentials                |
| -------------------- | ---------------------------- | -------------------------- |
| **FastAPI**          | http://localhost:8100/docs   | —                          |
| **Grafana**          | http://localhost:3000        | `admin` / `admin`          |
| **Spark Master UI**  | http://localhost:9083        | —                          |
| **Airflow API**      | http://localhost:8086/api/v2 | JWT token (see auth above) |
| **MinIO Console**    | http://localhost:9001        | `zum_user` / `zum_pass`    |
| **Redpanda Console** | http://localhost:9100        | —                          |
| **ClickHouse HTTP**  | http://localhost:8123        | (no auth)                  |
| **Jupyter Lab**      | http://localhost:9888        | token: `zumbowwtoken123`   |

---

## Data Storage Layout

```
MinIO buckets:
├── raw-data/
│   └── bronze/prices/                    # Parquet from BronzeIngestion
│       ├── gold/year=2026/month=6/day=4/
│       ├── currency/year=2026/month=6/day=4/
│       └── crypto/year=2026/month=6/day=4/
└── processed-data/
    └── silver/prices/                    # Parquet from SilverStreaming
        ├── category=Gold/
        ├── category=Currency/
        └── category=Crypto/

ClickHouse:
└── zumboww.prices_tick (MergeTree, 90-day TTL, 172K+ rows)
    ├── mv_latest_price      (AggregatingMergeTree, 23 rows)
    ├── mv_candles_1m        (AggregatingMergeTree, 12K+ rows)
    ├── mv_volatility_5m     (AggregatingMergeTree, 3K rows)
    ├── mv_top_movers        (AggregatingMergeTree, 23 rows)
    └── mv_daily_summary     (AggregatingMergeTree, 200+ rows)
```

---

## Visualization

Grafana is pre-configured with the ClickHouse datasource pointing to `clickhouse:8123`, database `zumboww`. Login at http://localhost:3000 with `admin` / `admin`.

### Available Tables for Dashboards

| Table              | Engine               | Key columns                               | Rows  | Description                 |
| ------------------ | -------------------- | ----------------------------------------- | ----- | --------------------------- |
| `prices_tick`      | MergeTree            | timestamp, asset_name, current_price, ... | 172K+ | Raw tick data               |
| `mv_latest_price`  | AggregatingMergeTree | latest_price, last_seen                   | 23    | Current price per asset     |
| `mv_candles_1m`    | AggregatingMergeTree | candle_time, open, high, low, close       | 12K+  | 1-minute OHLC candles       |
| `mv_volatility_5m` | AggregatingMergeTree | window_start, volatility, avg_price       | 3K    | 5-minute rolling volatility |
| `mv_top_movers`    | AggregatingMergeTree | current_price, change_1h_pct              | 23    | Assets ranked by % change   |
| `mv_daily_summary` | AggregatingMergeTree | day, daily_open/high/low/close/avg        | 200+  | Daily OHLC avg              |

### Materialized Views

All defined in `docker/clickhouse/materialized_views.sql`. They auto-populate as data lands in `prices_tick`:

- **`mv_latest_price`** — `argMax(current_price, timestamp)` per asset
- **`mv_candles_1m`** — `toStartOfMinute(timestamp)` OHLC with `tick_count`
- **`mv_volatility_5m`** — `stddevPop(current_price)` in 5-min windows
- **`mv_top_movers`** — Latest `change_1h_pct` per asset
- **`mv_daily_summary`** — `toDate(timestamp)` daily open/high/low/close/avg

---

## FastAPI Endpoints

All endpoints query ClickHouse MVs or `prices_tick` directly. Swagger at `http://localhost:8100/docs`.

| Method | Path                    | Description                     | Key params                        |
| ------ | ----------------------- | ------------------------------- | --------------------------------- |
| GET    | `/health`               | Health check                    | —                                 |
| GET    | `/api/v1/latest`        | Latest price per asset          | `category`                        |
| GET    | `/api/v1/candles`       | 1-minute OHLC candles           | `asset_name`, `category`, `since` |
| GET    | `/api/v1/volatility`    | 5-min rolling volatility        | `asset_name`, `category`          |
| GET    | `/api/v1/top-movers`    | Top gainers/losers by 1h change | `category`, `order` (asc\|desc)   |
| GET    | `/api/v1/daily-summary` | Daily aggregates                | `asset_name`, `category`          |
| GET    | `/api/v1/prices`        | Raw tick data                   | `asset_name`, `category`, `since` |

---

## Stopping the Pipeline

```bash
cd docker
docker compose -f compose-producer.yaml down
docker compose -f compose-fastapi.yaml down
docker compose -f compose-grafana.yaml down
docker compose -f compose-airflow.yaml down
docker compose -f compose-clickhouse.yaml down
docker compose -f compose-spark.yaml down
docker compose -f compose-redpanda.yaml down
docker compose -f compose-minio.yaml down
```

---

## Restart Procedure (Clean)

```bash
# 1. Kill streaming jobs
docker exec spark-master bash -c "pkill -f bronze_ingestion; pkill -f silver_transform; pkill -f silver_to_clickhouse"

# 2. Clear checkpoints
docker exec spark-master rm -rf /spark-data/checkpoints

# 3. Clear MinIO data
docker exec minio mc rm --recursive --force myminio/raw-data/ myminio/processed-data/

# 4. Restart Spark
docker compose -f compose-minio.yaml -f compose-spark.yaml restart

# 5. Re-submit jobs (in order)
```

---

## Known Issues & Workarounds

1. **Spark 4.1.1 Kafka NPE**: `spark.sql.streaming.metricsEnabled=false` required or Bronze crashes on offset catch-up.

2. **Spark master JSON API**: `/json/applications` returns empty. Use `/json/` root with `activeapps` field instead.

3. **Spark master web UI port**: Internal is 8080, external mapping is 9083. Airflow utils and code references use the **internal** `spark-master:8080`.

4. **Docker socket on Windows**: Permissions reset on daemon restart. The `airflow-init` service handles this, but if tasks fail with `PermissionError`, re-run: `docker exec -u root docker-airflow-scheduler-1 chmod 666 /var/run/docker.sock`

5. **Airflow API v1 removed**: Airflow 3 uses `/api/v2/`. The v1 endpoints return `410 Gone`.

6. **S3A duration strings**: Hadoop 3.4.1 cannot parse `"60s"` format. Always use integer milliseconds in `--conf` (e.g., `fs.s3a.connection.timeout=200000`).

7. **ClickHouse JDBC drops rows**: Replaced with `clickhouse-connect` HTTP insert. All rows land correctly.

---

## Project Structure

```
.
├── docker/
│   ├── compose-*.yaml                    # 8 compose files (one per service group)
│   ├── airflow/
│   │   ├── dags/                         # 3 Airflow DAGs
│   │   ├── plugins/pipeline_utils.py     # Shared Spark/ClickHouse helpers
│   │   └── config/                       # airflow.cfg, auth passwords
│   ├── clickhouse/
│   │   ├── init.sql                      # prices_tick DDL
│   │   └── materialized_views.sql        # 5 MV definitions
│   ├── grafana/
│   │   └── provisioning/datasources/     # ClickHouse datasource YAML
│   └── spark/
│       ├── Dockerfile                    # Custom Spark 4.1.1 image
│       └── jars/                         # Pre-downloaded dependency JARs
├── services/
│   ├── spark_jobs/                       # 3 streaming job scripts
│   ├── fastapi/                          # FastAPI app (Dockerfile + src)
│   ├── fake_price_producer.py
│   └── price-fetcher-producer.py
├── docs/
│   ├── archive/                          # Deprecated files (Metabase, old DAGs)
│   └── decisions/                        # Design decision records
├── BLUEPRINT.md                          # Architecture roadmap
├── README.md                             # ← You are here
└── .env.example                          # Configuration template
```
