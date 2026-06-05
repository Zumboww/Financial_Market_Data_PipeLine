# Pipeline Internal Documentation

Internal reference for developers working on the Zumboww Market Data Pipeline.
For getting-started instructions, see [README.md](README.md).

> Architecture overview: [`Manual_Architecture.pdf`](Manual_Architecture.pdf) · [`Architecture.png`](Architecture.png)

---

## 1. Data Flow

```
Redpanda (Kafka) → Bronze (Streaming) → Silver (Streaming) → ClickHouse Sink (Streaming) → ClickHouse
                   Parquet on MinIO     Parquet on MinIO     clickhouse-connect HTTP         MergeTree + MVs
```

### 1.1 Bronze — Streaming Ingestion

- **File:** `services/spark_jobs/bronze_ingestion.py`
- **Format:** Parquet
- **Write path:** `s3a://raw-data/bronze/prices/{category}/year={y}/month={m}/day={d}/`
- **Checkpoint:** `/spark-data/checkpoints/bronze/{gold,currency,crypto}/`
- **Trigger:** 30-second micro-batch
- **Kafka offset:** Auto-committed via checkpoint system

### 1.2 Silver — Streaming Transform

- **File:** `services/spark_jobs/silver_transform.py`
- **Format:** Parquet (partitioned by `category`)
- **Read:** Bronze subdirectories with `basePath` option
- **Write:** `s3a://processed-data/silver/prices/`
- **Checkpoint:** `/spark-data/checkpoints/silver/{gold,currency,crypto}/`
- **Watermark:** `event_time`, 5 minutes
- **New columns:** `spread_1h`, `spread_12h`, `volatility_ratio`, `ingestion_delay_ms`

> **basePath requirement:** Bronze writes nested day-partitioned directories (`year=2026/month=6/day=2/`). Silver must use `.option("basePath", bronze_cat_path).load(f"{bronze_cat_path}/{cat}")` to discover new files in subdirectories. Without this, Silver only sees files in the root partition.

### 1.3 ClickHouse Sink

- **File:** `services/spark_jobs/silver_to_clickhouse.py`
- **Read:** Silver Parquet partitions (Gold, Currency, Crypto)
- **Write:** `clickhouse-connect` HTTP client → `zumboww.prices_tick`
- **Method:** `foreachBatch` → type casting → `toPandas()` → `client.insert_df()`

> **JDBC replacement:** The original JDBC sink (`compatibility mode` with batches, coalesce, isolationLevel=NONE) silently dropped rows during inserts. Replaced with `clickhouse-connect` native HTTP protocol, which guarantees every Spark output row lands in ClickHouse.

### 1.4 Message Schema (Redpanda)

```json
{
  "asset_name":     "GOLD18K",
  "category":       "gold",
  "current_price":  18629700,
  "min_1h":        18424234,
  "max_1h":        18870706,
  "min_12h":       18680620,
  "max_12h":       19334544,
  "change_1h_pct": 43.32,
  "change_12h_pct": -9.63,
  "timestamp":     "2026-06-04 08:21:49",
  "ingestion_ts":  "2026-06-04T08:21:49",
  "source":        "nerkh_api"
}
```

---

## 2. ClickHouse Schema

### 2.1 prices_tick

```sql
CREATE TABLE IF NOT EXISTS zumboww.prices_tick (
    asset_name          LowCardinality(String),
    category            LowCardinality(String),
    current_price       Float64,
    min_1h              Float64,
    max_1h              Float64,
    min_12h             Float64,
    max_12h             Float64,
    change_1h_pct       Float32,
    change_12h_pct      Float32,
    spread_1h           Float64,
    spread_12h          Float64,
    volatility_ratio    Float32,
    ingestion_delay_ms  Float64,
    timestamp           DateTime,
    ingestion_ts        DateTime,
    source              LowCardinality(String),
    processing_ts       DateTime DEFAULT now()
)
ENGINE = MergeTree()
PARTITION BY toYYYYMM(timestamp)
ORDER BY (category, asset_name, timestamp)
TTL timestamp + INTERVAL 90 DAY;
```

### 2.2 Materialized Views

All 5 MVs use `AggregatingMergeTree` engine auto-populating from `prices_tick`:

| View               | GROUP BY                                                       | Key Aggregations                                                       |
| ------------------ | -------------------------------------------------------------- | ---------------------------------------------------------------------- |
| `mv_latest_price`  | category, asset_name                                           | `argMax(current_price, timestamp)`, `max(timestamp)`                   |
| `mv_candles_1m`    | category, asset_name, `toStartOfMinute(timestamp)`             | `argMin/Max`, `min`, `max`, `count`                                    |
| `mv_volatility_5m` | category, asset_name, `toStartOfInterval(timestamp, 5 MINUTE)` | `stddevPop`, `avg`, `count`                                            |
| `mv_top_movers`    | category, asset_name                                           | `argMax(current_price, timestamp)`, `argMax(change_1h_pct, timestamp)` |
| `mv_daily_summary` | category, asset_name, `toDate(timestamp)`                      | `min`, `max`, `avg`, `argMax`                                          |

---

## 3. Spark Configuration Details

### 3.1 S3A Duration Properties

Hadoop 3.4.1 cannot parse duration strings like `"60s"`. Use integer milliseconds:

```properties
fs.s3a.threads.keepalivetime=60000
fs.s3a.connection.establish.timeout=30000
fs.s3a.connection.timeout=200000
fs.s3a.connection.ttl=300000
fs.s3a.multipart.purge.age=86400000
```

### 3.2 Kafka NPE Workaround

Spark 4.1.1 has a `NullPointerException` in `KafkaMicroBatchStream$.metrics()` when the stream catches up to the latest offsets. Required flag:

```
--conf spark.sql.streaming.metricsEnabled=false
```

### 3.3 Resource Allocation

| Job                    | `spark.cores.max` | `spark.executor.cores` | Cores Used |
| ---------------------- | ----------------- | ---------------------- | ---------- |
| Bronze (3 streams)     | 2                 | 2                      | 2          |
| Silver (3 streams)     | 2                 | 2                      | 2          |
| ClickHouse (3 streams) | 2                 | 2                      | 2          |
| **Total**              |                   |                        | **6 of 8** |

2 cores reserved for cluster overhead and burst.

---

## 4. Airflow 3 Architecture

### 4.1 Services

| Service                 | Role                                      | Port       |
| ----------------------- | ----------------------------------------- | ---------- |
| `airflow-apiserver`     | REST API (v2) + Execution API + Swagger   | 8086       |
| `airflow-scheduler`     | LocalExecutor, task execution, Docker SDK | —          |
| `airflow-dag-processor` | Parses DAG files, syncs to DB             | —          |
| `airflow-postgres`      | State database (DagRun, TI, DagModel)     | 5454 (ext) |

### 4.2 Key Config

- `AIRFLOW__CORE__EXECUTOR=LocalExecutor` — tasks run as subprocesses on the scheduler
- `AIRFLOW__CORE__EXECUTION_API_SERVER_URL=http://airflow-apiserver:8086/execution/` — required for task SDK
- `AIRFLOW__API_AUTH__JWT_SECRET` — JWT signing key for auth tokens
- `AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS` — inline password JSON

### 4.3 Auth Flow

```
POST /ui/auth/token  {"username":"azim", "password":"azim"}
  → 200 {"access_token": "eyJ...", "expires_in_seconds": 86400}

Authorization: Bearer eyJ...
  → all API v2 endpoints
```

---

## 5. Docker Socket Integration

The Airflow scheduler mounts `/var/run/docker.sock` and uses the `docker` Python SDK to exec `spark-submit` in the `spark-master` container:

```python
# In pipeline_utils.py
client = docker.from_env()
container = client.containers.get("spark-master")
container.exec_run(cmd=cmd, detach=True, user="root")
```

**Permission fix:** The socket is owned by `root:docker` (GID 1001) but Airflow runs
as UID 50000 / GID 0. The `airflow-init` service runs `chmod 666 /var/run/docker.sock` as root before other services start.

---

## 6. FastAPI Serving Layer

### 6.1 Stack

- FastAPI 0.136 + uvicorn 0.48
- `clickhouse-connect` 0.15 (HTTP, port 8123)
- `pydantic-settings` 2.14 for config
- Container: `python:3.10-slim`, port 8100 (host) → 8000 (container)

### 6.2 Endpoints

| Method | Path                    | Query Params                               | Source Table       |
| ------ | ----------------------- | ------------------------------------------ | ------------------ |
| GET    | `/health`               | —                                          | —                  |
| GET    | `/api/v1/latest`        | `category`                                 | `mv_latest_price`  |
| GET    | `/api/v1/candles`       | `asset_name`, `category`, `since`, `limit` | `mv_candles_1m`    |
| GET    | `/api/v1/volatility`    | `asset_name`, `category`, `limit`          | `mv_volatility_5m` |
| GET    | `/api/v1/top-movers`    | `category`, `order`                        | `mv_top_movers`    |
| GET    | `/api/v1/daily-summary` | `asset_name`, `category`, `limit`          | `mv_daily_summary` |
| GET    | `/api/v1/prices`        | `asset_name`, `category`, `since`, `limit` | `prices_tick`      |

Limit defaults: 100. Max: 5000 (raw, candles, volatility), 365 (daily-summary).

---

## 7. Consumer Groups

Spark Structured Streaming manages Kafka consumer groups internally via checkpoint-based offset tracking. No manual consumer group configuration is needed. Each job stream uses its own checkpoint directory at `/spark-data/checkpoints/`.

---

## 8. File Reference

| Path                                                      | Purpose                                |
| --------------------------------------------------------- | -------------------------------------- |
| `docker/compose-*.yaml`                                   | 8 compose files, one per service group |
| `docker/airflow/dags/`                                    | 3 Airflow DAGs                         |
| `docker/airflow/plugins/pipeline_utils.py`                | Shared Spark/ClickHouse helpers        |
| `docker/airflow/config/airflow.cfg`                       | Airflow overrides                      |
| `docker/airflow/config/simple_auth_passwords.json`        | JWT auth: `{"azim":"azim"}`            |
| `docker/clickhouse/init.sql`                              | `prices_tick` DDL                      |
| `docker/clickhouse/materialized_views.sql`                | 5 MV DDL                               |
| `docker/grafana.dockerfile`                               | Custom image with ClickHouse plugin    |
| `docker/grafana/provisioning/datasources/clickhouse.yaml` | Datasource config                      |
| `services/spark_jobs/bronze_ingestion.py`                 | Bronze streaming job                   |
| `services/spark_jobs/silver_transform.py`                 | Silver streaming job                   |
| `services/spark_jobs/silver_to_clickhouse.py`             | ClickHouse sink job                    |
| `services/fastapi/`                                       | FastAPI application                    |
| `services/fake_price_producer.py`                         | Synthetic data producer                |
| `services/price-fetcher-producer.py`                      | Nerkh API real producer                |
| `docs/decisions/`                                         | Design decision records                |
| `.env.example`                                            | Configuration template                 |
| `BLUEPRINT.md`                                            | Architecture roadmap & scaling         |
| `README.md`                                               | Getting started guide                  |
