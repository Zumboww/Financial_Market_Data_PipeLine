# Project History & Development Journey

A narrative account of building the Zumboww Real-Time Market Data Pipeline — the
problems encountered, the decisions made, and the lessons learned along the way.

> Architecture diagrams: [`Manual_Architecture.pdf`](Manual_Architecture.pdf) · [`Architecture.png`](Architecture.png)

---

## Table of Contents

1. [Genesis](#1-genesis)
2. [Phase 0 — Foundation & Infrastructure](#2-phase-0--foundation--infrastructure)
3. [Phase A — Bronze Ingestion & the Kafka NPE](#3-phase-a--bronze-ingestion--the-kafka-npe)
4. [Phase B — ClickHouse Integration & the JDBC Trap](#4-phase-b--clickhouse-integration--the-jdbc-trap)
5. [Phase C — Materialized Views](#5-phase-c--materialized-views)
6. [Phase D — FastAPI Serving Layer](#6-phase-d--fastapi-serving-layer)
7. [Phase E — Grafana & the Geo-Blocked CDN](#7-phase-e--grafana--the-geo-blocked-cdn)
8. [Phase F — Airflow 3 Orchestration](#8-phase-f--airflow-3-orchestration)
9. [Phase F.2 — The Scheduler That Wouldn't Schedule](#9-phase-f2--the-scheduler-that-wouldnt-schedule)
10. [Spark 4.1.1 Deep Dive](#10-spark-411-deep-dive)
11. [Architecture Decisions Log](#11-architecture-decisions-log)
12. [What We'd Do Differently](#12-what-wed-do-differently)

---

## 1. Genesis

The goal was straightforward: build a real-time pipeline that fetches Iranian gold,
currency, and crypto prices from the Nerkh API and makes them queryable through a
REST API and dashboards.

**Initial requirements:**
- Ingest from Nerkh API (JSON) every 60 seconds
- Generate synthetic data for testing at higher frequency
- Process through a Medallion architecture (Bronze → Silver → Gold)
- Store in ClickHouse for OLAP analytics
- Serve via FastAPI REST endpoints
- Visualize in Grafana
- Orchestrate with Airflow

**Stack choices were deliberate:**
- **Redpanda** over Kafka — no ZooKeeper dependency, single binary, Kafka-compatible
- **Spark 4.1.1** — latest Spark at the time, needed for Structured Streaming
- **ClickHouse** — columnar, fast aggregations, perfect for time-series
- **MinIO** — S3-compatible, local development without cloud costs
- **Airflow 3** — wanted to try the latest, but this came with pain

---

## 2. Phase 0 — Foundation & Infrastructure

### 2.1 Docker Network Topology

Every service needed to talk to every other service. We created a single shared
Docker network (`zumboww_network`) and 8 compose files, one per service group:

```
compose-minio.yaml      (minio)
compose-spark.yaml      (spark-master, spark-worker1, spark-worker2, jupyter)
compose-redpanda.yaml   (redpanda, console)
compose-clickhouse.yaml (clickhouse)
compose-producer.yaml   (fake-producer, real-producer)
compose-fastapi.yaml    (fastapi)
compose-grafana.yaml    (grafana)
compose-airflow.yaml    (postgres, airflow-apiserver, scheduler, dag-processor, init)
```

**Lesson:** Separate compose files keep concerns isolated. Each can be `up`/`down`
independently. The tradeoff is dependency ordering — Spark references MinIO by
container name, so they must start together.

### 2.2 Spark Master Port Confusion

The Spark master web UI listens on port **8080** internally. We mapped it to **9083**
externally to avoid conflict with Airflow (which uses 8086) and Redpanda console.
But our `pipeline_utils.py` initially referenced port 8083 (the Spark master REST
API, not web UI). This caused confusing failures when checking app status.

**Root cause:** Spark has multiple ports:
- `8080` — web UI
- `7077` — RPC (spark:// URLs)
- `6066` — REST submission API
- `8081/8082` — worker web UIs

The `/json/` API lives on the web UI port (8080), not the REST API port. Also,
`/json/applications` returns empty on Spark 4.1.1 — the correct endpoint is the
root `/json/` with an `activeapps` field.

### 2.3 The Hadoop S3A Duration Parsing Bug

Hadoop 3.4.1 cannot parse duration strings like `"60s"` or `"5 minutes"` in S3A
configuration properties. It throws:

```
IllegalArgumentException: java.lang.IllegalArgumentException: java.lang.NumberFormatException:
For input string: "60s"
```

**Fix:** Always use integer milliseconds:
```properties
spark.hadoop.fs.s3a.connection.timeout=200000    # not "200s"
spark.hadoop.fs.s3a.threads.keepalivetime=60000  # not "60s"
```

---

## 3. Phase A — Bronze Ingestion & the Kafka NPE

### 3.1 The Bug

The Bronze streaming job (Kafka → MinIO Parquet) would crash consistently after
catching up to the latest Kafka offsets:

```
java.lang.NullPointerException
    at org.apache.spark.sql.kafka010.KafkaMicroBatchStream$.metrics(KafkaMicroBatchStream.scala:86)
```

This is a known Spark 4.1.1 issue. The `metrics()` method accesses a field that's
null when the stream has consumed all available data and is waiting for new messages.

**Fix:** `--conf spark.sql.streaming.metricsEnabled=false` disables the streaming
metrics reporter, which avoids the code path that triggers the NPE.

**Impact:** This flag is **required** for all 3 streaming jobs. Without it, Bronze
crashes within minutes of starting. Silver and ClickHouse sink don't need it but
it doesn't hurt.

### 3.2 Streaming Checkpoint Architecture

Each streaming job maintains its own checkpoint directory on the spark-master
container's local volume:

```
/spark-data/checkpoints/
├── bronze/gold/
├── bronze/currency/
├── bronze/crypto/
├── silver/gold/
├── silver/currency/
├── silver/crypto/
└── silver_to_ch/gold/
    silver_to_ch/currency/
    silver_to_ch/crypto/
```

**Critical:** Checkpoints contain offsets and batch metadata. If you clear MinIO
data but not checkpoints, Spark resumes from the checkpointed offset and writes
to paths that already exist, causing confusing behavior. Always clear both.

---

## 4. Phase B — ClickHouse Integration & the JDBC Trap

### 4.1 The JDBC Sink That Lost Data

The original ClickHouse sink used Spark's JDBC writer with the ClickHouse JDBC
driver (compatibility mode). It appeared to work — no errors, no exceptions —
but rows were silently dropped.

**Symptoms:**
- Spark reported `numOutputRows` matching expected counts
- ClickHouse showed far fewer rows
- No errors in either Spark or ClickHouse logs

**Investigation:**
1. Schema alignment verified — column names, types, order all matched
2. Type casting added — `LongType` → `Int64`, `StringType` → `String`
3. Batch size tuned — tried 100, 500, 1000, 5000
4. `coalesce(1)` added — single partition per micro-batch
5. `isolationLevel=NONE` — ClickHouse doesn't support transactions
6. Checked for Persian date overflow — year 1400+ in Persian calendar

**Root cause:** The ClickHouse JDBC driver 0.8.1 silently fails on certain data
patterns during `foreachBatch` inserts. The driver returns success even when some
rows are rejected.

**Fix:** Replaced JDBC with `clickhouse-connect` native HTTP client:

```python
# Before (broken): JDBC
df.write.mode("append").jdbc(url, table, properties=props)

# After (working): clickhouse-connect
client = clickhouse_connect.get_client(host="clickhouse", port=8123)
client.insert_df(table, pdf)  # pdf = pandas DataFrame
```

This was the single most frustrating bug in the entire project. Hours of debugging
a silent failure.

### 4.2 Spark IMAP & Networking

Spark workers couldn't reach ClickHouse initially because they were on different
Docker networks. The Spark compose file defined its own network. Moved all services
to the shared `zumboww_network`.

**Lesson:** When containers can't connect, always check they're on the same Docker
network first. Don't assume compose files share networks by default.

---

## 5. Phase C — Materialized Views

### 5.1 Design

Five materialized views on `prices_tick`, all using `AggregatingMergeTree`:

| View | Purpose |
|------|---------|
| `mv_latest_price` | Latest price per asset (argMax by timestamp) |
| `mv_candles_1m` | 1-minute OHLC candles |
| `mv_volatility_5m` | 5-minute rolling stddev |
| `mv_top_movers` | Assets ranked by 1h change % |
| `mv_daily_summary` | Daily open/high/low/close/avg |

### 5.2 The `basePath` Issue

Silver streaming reads from Bronze's Parquet output. Bronze writes to nested
day-partitioned directories:

```
bronze/prices/gold/year=2026/month=6/day=2/part-00001.parquet
```

Spark's `readStream.parquet()` doesn't recursively discover new files in nested
partitioned directories by default. Without the `basePath` option, Silver sees
only files at the root of the watched directory.

**Fix:**
```python
spark.readStream.option("basePath", bronze_cat_path).load(f"{bronze_cat_path}/gold")
```

This tells Spark to use `bronze/prices/gold` as the partition base and discover
new files in subdirectories.

### 5.3 INT96 Timestamp Handling

Spark 4.1.1 writes `timestamp` columns as Parquet INT96 in some configurations.
The Silver job needs:

```python
spark.conf.set("spark.sql.parquet.int96AsTimestamp", "true")
```

Without this, Silver reads garbled timestamps from Bronze's output.

---

## 6. Phase D — FastAPI Serving Layer

The FastAPI app was straightforward — 7 endpoints, each querying a materialized
view or `prices_tick` directly via `clickhouse-connect`.

**Key decisions:**
- Single file app (`services/fastapi/app/main.py`) — simple enough
- `pydantic-settings` for config — env-based ClickHouse host/port
- No ORM — raw SQL queries, returned as JSON
- `uvicorn` with `--reload` for development

**One gotcha:** ClickHouse HTTP query format. `clickhouse-connect` uses the
`?query=` parameter in the URL, which needs proper URL encoding for complex
queries with GROUP BY, ORDER BY, etc.

---

## 7. Phase E — Grafana & the Geo-Blocked CDN

### 7.1 ClickHouse Plugin Installation

Grafana's ClickHouse datasource plugin is distributed via the Grafana plugin CDN
and `grafana-cli plugins install grafana-clickhouse-datasource`. This failed with
HTTP 403 because the CDN was geo-blocked from our region.

**Fix:** Custom Dockerfile that downloads the plugin from GitHub releases directly:

```dockerfile
FROM docker.arvancloud.ir/grafana/grafana:12.3.3
ADD --chown=grafana:root https://github.com/grafana/clickhouse-datasource/releases/... /plugins/
```

### 7.2 Datasource Provisioning

Grafana's provisioning system uses YAML files. The ClickHouse datasource required
a specific configuration structure:

```yaml
jsonData:
  host: clickhouse     # not "server" or "url"
  port: 8123
  protocol: http
  defaultDatabase: zumboww
```

The `host` key was the right one for this plugin version — not `server`, not `url`.
This was found through trial and error and examining the plugin source.

### 7.3 Metabase Removed

Initially deployed Metabase alongside Grafana. It became clear that Grafana alone
was sufficient — ClickHouse plugin covers all needed visualizations. Metabase was
removed to reduce resource usage (we were tight on RAM). The compose file and docs
are archived in `docs/archive/`.

---

## 8. Phase F — Airflow 3 Orchestration

### 8.1 The Airflow 3 Surprise

We chose Airflow 3.2.1 thinking it would be "Airflow but newer." This was naive.
Airflow 3 introduced several breaking architectural changes from Airflow 2:

| Aspect | Airflow 2 | Airflow 3 |
|--------|-----------|-----------|
| API version | `/api/v1/` | `/api/v2/` (v1 returns 410) |
| DAG processor | Built into scheduler | Separate `dag-processor` service |
| Auth (SimpleAuthManager) | Session cookie | JWT token |
| Task SDK | Internal | External over HTTP |
| Scheduler loop | Monolithic | Timed event-driven |

Missing any one of these would break the setup silently.

### 8.2 The DAG-Processor Requirement

In Airflow 3, DAG parsing is handled by a separate `dag-processor` service. Without
it, DAG files are never parsed and never appear in the database. The `airflow-scheduler`
no longer parses DAGs.

**Fix:** Added a dedicated `airflow-dag-processor` service to `compose-airflow.yaml`.

### 8.3 The Execution API URL

Tasks failed with:

```
ConnectionRefusedError: [Errno 111] Connection refused
```

This came from the Airflow task SDK, which communicates with the api-server's
execution endpoint. The scheduler needs to know where the api-server lives:

```yaml
AIRFLOW__CORE__EXECUTION_API_SERVER_URL: 'http://airflow-apiserver:8086/execution/'
```

Without this, tasks can't report status back to Airflow.

### 8.4 JWT Authentication

Airflow 3's SimpleAuthManager issues JWT tokens, not session cookies:

```bash
curl -X POST http://host:8086/ui/auth/token \
  -H "Content-Type: application/json" \
  -d '{"username":"azim","password":"azim"}'
# → {"access_token": "eyJ...", "expires_in": 86400}
```

All subsequent API calls need `Authorization: Bearer <token>`.

The passwords file at `/opt/airflow/config/simple_auth_passwords.json` must contain
`{"username": "password"}` format.

### 8.5 Container Name Namespace

When we first deployed Airflow, all containers were prefixed with `zumboww-airflow-`.
After restarting compose, they changed to `docker-airflow-`. This is Docker Compose's
automatic project naming — the directory name becomes the prefix.

**Impact:** Our `pipeline_utils.py` uses `client.containers.get("spark-master")`,
which worked regardless of the namespace. But if you're debugging, the container
names change based on which directory you run `docker compose` from.

---

## 9. Phase F.2 — The Scheduler That Wouldn't Schedule

### 9.1 The Queued DAG Run Mystery

After unpausing DAGs and triggering runs, they stayed in `queued` state forever.
The scheduler logs showed only:

```
Adopting or resetting orphaned tasks for active dag runs
```

This repeated every ~5 minutes — the orphaned-task timer was firing, but the main
scheduling loop wasn't processing our DAG run.

**Investigation:**
1. Verified the DAG run existed in `dag_run` table — yes, state=`queued`
2. Checked `DagModel` — `is_paused=True` for all DAGs
3. The `get_queued_dag_runs_to_set_running()` query filters by `DagModel.is_paused == false()`

**Root cause:** The DAGs were paused, so the scheduler skipped them. We had
"unpaused" them earlier via the API, but we used `PATCH /api/v1/dags/...` which
returns 200 in Airflow 3 but does nothing — v1 endpoints are removed.

**Fix:** Use `PATCH /api/v2/dags/{dag_id} {"is_paused": false}`.

### 9.2 The Docker Socket Permission Denial

After unpausing, tasks failed:

```
PermissionError: [Errno 13] Permission denied
  at ... docker/transport/unixconn.py:26 connect()
```

The Airflow container runs as UID 50000 (airflow user) with GID 0 (root). The
Docker socket `/var/run/docker.sock` is owned by `root:docker` (GID 1001) with
permissions `660` — only owner and group can access it.

**Fix (permanent):** Added `chmod 666 /var/run/docker.sock` to the `airflow-init`
service, which runs as root before the scheduler starts.

**Fix (ad-hoc):** `docker exec -u root airflow-scheduler chmod 666 /var/run/docker.sock`

### 9.3 Why We Use Docker SDK Instead of SparkOperator

The Airflow tasks use `docker.from_env()` to exec `spark-submit` in the spark-master
container, rather than using Airflow's `DockerOperator` or Spark's REST API.

**Reason:** `DockerOperator` in Airflow 3 was experiencing compatibility issues,
and the Spark REST API (`/v1/submissions/create`) doesn't support Structured
Streaming jobs as reliably as `spark-submit`.

The `submit_spark_job()` function in `pipeline_utils.py`:
1. Connects to the Docker socket
2. Gets the `spark-master` container
3. Runs `exec_run(cmd=spark-submit ..., detach=True, user="root")`
4. Returns immediately (fire-and-forget)

Updated to skip submission if the app is already running (idempotency guard).

---

## 10. Spark 4.1.1 Deep Dive

### 10.1 Kafka NPE (Detailed)

The `NullPointerException` in `KafkaMicroBatchStream$.metrics()` occurs when:

1. The stream starts and reads all available Kafka offsets
2. It processes the initial data in micro-batches
3. It catches up to the latest offsets
4. The next `metrics()` call accesses `streamManager` which is null because
   the stream is idle (no new data)

**The exception stack:**
```
java.lang.NullPointerException
  at org.apache.spark.sql.kafka010.KafkaMicroBatchStream$.metrics(KafkaMicroBatchStream.scala:86)
  at org.apache.spark.sql.kafka010.KafkaMicroBatchStream.metrics(KafkaMicroBatchStream.scala:70)
  at org.apache.spark.sql.execution.streaming.StreamingQueryProgressFormatter.addSourceProgress(...)
```

Setting `spark.sql.streaming.metricsEnabled=false` prevents the progress reporter
from calling `metrics()` on the stream source, avoiding the null access entirely.

### 10.2 Master JSON API

Spark 4.1.1 master web UI provides a JSON API at `http://master:8080/json/`.
The response structure:

```json
{
  "activeapps": [
    {
      "id": "app-20260604081619-0001",
      "name": "BronzeIngestion",
      "starttime": 1780560979422,
      "state": "RUNNING",
      "duration": 3030157,
      "cores": 2,
      "user": "root",
      ...
    }
  ],
  "completedapps": [],
  "aliveworkers": 2,
  "cores": 8,
  "coresused": 6,
  ...
}
```

**Note:** `/json/applications` (with the subpath) returns an empty string in
Spark 4.1.1. Always use the root `/json/` endpoint and read `activeapps`.

### 10.3 Client Mode vs Cluster Mode

All 3 streaming jobs run in **client deploy-mode** — the driver process runs
on the machine that submitted the job (spark-master), not on a worker.

**Tradeoffs:**
- **Pro:** Simpler resource management, all drivers on one machine
- **Con:** spark-master becomes a bottleneck; if it goes down, all 3 drivers die
- **Alternative:** Cluster mode would distribute drivers to workers, but requires
  network accessibility from workers to the submission host for log retrieval

For production with larger scale, switch to cluster mode or Kubernetes.

---

## 11. Architecture Decisions Log

### Decision 1: Separate Compose Files vs Monolithic

**Context:** 15 containers across 8 service groups.

**Decision:** One compose file per service group, each referencing the shared
external network.

**Rationale:** Independent lifecycle management. You can restart producers without
touching Spark. Cleaner diff in version control.

**Tradeoff:** Dependency ordering must be handled manually (Spark needs MinIO).

### Decision 2: MinIO over S3 for Development

**Context:** Needed S3-compatible storage without cloud costs.

**Decision:** MinIO in Docker, local buckets.

**Rationale:** Same S3A Hadoop connector, same API. `mc` CLI for admin operations.

**Tradeoff:** No durability guarantees. Data lost on volume removal.

### Decision 3: clickhouse-connect over JDBC

**Context:** JDBC silently dropping rows.

**Decision:** Native ClickHouse HTTP client (`clickhouse-connect`) with
`insert_df()`.

**Rationale:** Every row lands. Pairs naturally with `foreachBatch` + `toPandas()`.

**Tradeoff:** Slightly more code in the sink job. HTTP protocol overhead vs native
TCP.

### Decision 4: Airflow 3 over Airflow 2

**Context:** Needed orchestration. Had no prior Airflow deployment.

**Decision:** Start with the latest Airflow (3.2.1).

**Rationale:** Future-proof. Wanted JWT auth, improved API.

**Tradeoff:** More bugs, less documentation, breaking changes from v2. Would not
recommend for production in this version without extensive testing.

### Decision 5: Docker Exec over Spark REST API for Job Submission

**Context:** Airflow tasks need to start Spark streaming jobs.

**Decision:** Mount Docker socket, use `docker exec` to run `spark-submit` in the
spark-master container.

**Rationale:** Reliable, same interface as manual submission, no extra services.

**Tradeoff:** Security (Docker socket exposure), single point of failure (spark-master
must be running).

---

## 12. What We'd Do Differently

### 12.1 Start with Airflow 2

Airflow 3 consumed disproportionate debugging effort for what it provides. The
breaking changes (v1 API removed, separate dag-processor, JWT auth, execution API)
added weeks of troubleshooting. For a new project, start with Airflow 2 (2.10.x)
and migrate to 3 when it's more mature.

### 12.2 Test ClickHouse Sink with a Small Dataset First

The JDBC sink bug cost the most time. A simple test like "write 10 rows, read them
back" would have caught it immediately. We assumed because there were no errors,
the data was landing.

### 12.3 Use Docker Compose Profiles Instead of Separate Files

Managing 8 compose files is tedious. Docker Compose supports profiles — one file
with profile-based service selection would be cleaner:

```yaml
services:
  spark-master:
    profiles: ["spark", "all"]
  clickhouse:
    profiles: ["clickhouse", "all"]
```

This eliminates the ordering dance between files.

### 12.4 Commit More Incrementally

Early development was done without version control. When things broke, there was
no "git bisect" to find what changed. Committing each working phase would have
saved time.

### 12.5 Monitor Data Flow from Day One

The ClickHouse row count should have been the first health check, not an afterthought.
Adding `docker exec clickhouse clickhouse-client --query "SELECT count() FROM ..."`
to the verification checklist from the start would have caught the JDBC sink issue
faster.

---

*This document is a living record. As the project evolves, add new chapters
capturing the challenges faced and the solutions found.*
