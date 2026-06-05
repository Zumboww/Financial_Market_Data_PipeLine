# Zumboww Real-Time Analytics Platform — Blueprint

## Vision

Evolve from "data engineering pipeline" into a production-grade "real-time analytical platform" capable of horizontal scaling, multi-tenant data ingestion, and self-service analytics.

**Design principle:** Keep raw data immutable. Push analytics downstream.

- Spark = streaming ETL engine (validate, clean, enrich)
- ClickHouse = analytical brain (aggregate, query, serve)
- Airflow = lifecycle orchestration (start, monitor, maintain)

> Full architecture diagram: [`Manual_Architecture.pdf`](Manual_Architecture.pdf)

---

## Current Infrastructure

| Component              | Spec                                                         |
| ---------------------- | ------------------------------------------------------------ |
| Spark Workers          | 2 workers × 4 cores × 4 GB each (8 cores total)              |
| `spark.cores.max`/job  | 2 (Bronze=2, Silver=2, ClickHouse=2)                         |
| ClickHouse             | `clickhouse:25.12.4.35`, HTTP port 8123, native port internal|
| Producers              | Fake (2s interval) + Real Nerkh API (60s interval)           |
| Airflow                | 3.2.1, LocalExecutor, 3 DAGs                                 |

---

## Phase A — Silver Streaming Refactor ✅ COMPLETED

Convert Silver from batch to Structured Streaming. 3 separate `readStream.parquet()` streams (one per category) with watermarking, feature engineering (`spread_1h`, `spread_12h`, `volatility_ratio`, `ingestion_delay_ms`), and `basePath` fix for nested day-partitioned Bronze directories.

---

## Phase B — ClickHouse Integration ✅ COMPLETED

Deploy ClickHouse, create `prices_tick` MergeTree table (90-day TTL), stream Silver → ClickHouse via `clickhouse-connect` HTTP insert. Replaced JDBC after discovering it silently drops rows.

---

## Phase C — Materialized Analytics ✅ COMPLETED

5 `AggregatingMergeTree` materialized views on `prices_tick`:
`mv_latest_price`, `mv_candles_1m`, `mv_volatility_5m`, `mv_top_movers`, `mv_daily_summary`. All auto-populating.

---

## Phase D — Serving Layer (FastAPI) ✅ COMPLETED

7 REST endpoints exposing ClickHouse MVs and raw data. Swagger at `/docs`.

---

## Phase E — Visualization ✅ COMPLETED

Grafana 12.3.3 with pre-provisioned ClickHouse datasource. Custom Dockerfile downloads ClickHouse plugin from GitHub (CDN geo-blocked).

---

## Phase F — Airflow Orchestration ✅ COMPLETED

Apache Airflow 3.2.1 deployed as a separate compose project with 3 DAGs:

| DAG | Schedule | Purpose |
|-----|----------|---------|
| `start_pipeline` | Manual | Start all 3 streaming jobs (depends-on chain) |
| `monitor_pipeline` | `*/5 * * * *` | Health check + auto-restart dead jobs |
| `daily_maintenance` | `0 3 * * *` | `OPTIMIZE TABLE FINAL` + system health |

### Architecture decisions

- **LocalExecutor** — single-node, tasks run as subprocesses on the scheduler
- **Docker SDK** — tasks call `docker exec spark-master spark-submit ...` via mounted `/var/run/docker.sock`
- **SimpleAuthManager** — JWT tokens via `POST /ui/auth/token`, 24h expiry
- **API v2** — Airflow 3 removed v1; all automation uses `/api/v2/`
- **separate dag-processor** — required in Airflow 3 (was embedded in scheduler in v2)

### Known quirks

1. Docker socket permissions: fixed at init via `chmod 666 /var/run/docker.sock`
2. DAGs paused at creation: unpause via API v2 PATCH
3. `AIRFLOW__CORE__EXECUTION_API_SERVER_URL` must point to `http://airflow-apiserver:8086/execution/`

---

## Phase G — Production Hardening 🚧 RECOMMENDED

### G1. High Availability

- **Multi-node Airflow**: Switch to `CeleryExecutor` with Redis broker + multiple workers
- **Spark HA**: Enable Spark master `ZooKeeper`-based leader election for standby masters
- **ClickHouse replication**: Deploy 2+ ClickHouse nodes with `ReplicatedMergeTree` tables

### G2. Monitoring & Alerting

- **Prometheus + Grafana**: Real-producer already exposes metrics on port 8000. Add exporters for Spark, ClickHouse, Airflow.
- **Alerting rules**: Disk usage >80%, Spark app restarts, ClickHouse insert latency >10s, Airflow task failures
- **SLI tracking**: Row latency (producer → ClickHouse), data completeness ratio

### G3. CI/CD

- **GitHub Actions**: Lint (`ruff`, `mypy`), test (`pytest` on FastAPI + Spark jobs), typecheck
- **Docker build**: Rebuild custom images (Airflow, Spark, Grafana) on version bumps
- **Infra as code**: Keep compose files versioned; use `.env.example` as the single source of truth for config

### G4. Security

- **Secrets management**: Replace `.env` with Docker secrets or HashiCorp Vault
- **Network isolation**: Separate compose networks for infra vs data vs public-facing services
- **TLS**: Add reverse proxy (nginx/traefik) with Let's Encrypt for exposed endpoints

---

## Scaling Recommendations

### Data Volume Growth

| Scale | Row count | Spark | ClickHouse | Storage |
|-------|-----------|-------|------------|---------|
| Current | 172K+ / day | 2 workers × 4 GB | Single node | MinIO (local) |
| 10× | 2M / day | 4 workers × 8 GB | 2 nodes Raft | MinIO cluster or S3 |
| 100× | 20M / day | 8 workers × 16 GB | 4 nodes Raft | AWS S3 / MinIO HA |
| 1000× | 200M / day | Spark on K8s (auto-scale) | 8+ nodes Raft | S3 + Tiered storage |

### Bottlenecks

1. **Spark driver memory**: All jobs run in client mode on spark-master. For scale, switch to cluster mode or external shuffle service.
2. **Checkpoint I/O**: Checkpoints on local volume. For production, use HDFS or S3-backed checkpoints.
3. **Kafka partitions**: 1 partition per topic. Increase to 3-6 for higher throughput.
4. **ClickHouse TTL merges**: 90-day TTL background merges may impact query performance. Schedule during low-activity windows.

### Future Architecture

```
                              ┌─────────────────┐
                              │   Iceberg /      │
                              │   Delta Lake     │
                              │   (Gold Layer)   │
                              └────────┬────────┘
                                       │
┌──────────┐   ┌──────────┐   ┌────────▼────────┐   ┌──────────────┐
│ Redpanda  │──▶│ Spark    │──▶│ ClickHouse       │──▶│ dbt           │
│ (Kafka)   │   │ Streaming│   │ (Replicated)     │   │ (transform)   │
└──────────┘   └──────────┘   └─────────────────┘   └──────┬───────┘
                                                            │
                                                   ┌────────▼────────┐
                                                   │ Superset /       │
                                                   │ Evidence         │
                                                   │ (self-service BI)│
                                                   └─────────────────┘
```

---

## Technology Radar

| Technology | Status | Notes |
|------------|--------|-------|
| Spark 4.1.1 | ✅ In use | Kafka NPE workaround required |
| ClickHouse 25.12 | ✅ In use | No auth, single node |
| Redpanda | ✅ In use | Kafka-compatible, no ZK |
| Airflow 3.2 | ✅ In use | API v2, JWT auth, separate dag-processor |
| MinIO | ✅ In use | S3-compatible, local dev |
| FastAPI | ✅ In use | 7 endpoints, clickhouse-connect |
| Grafana | ✅ In use | ClickHouse plugin via custom Dockerfile |
| dbt | 🔍 Evaluate | Transform-then-query pattern for Gold layer |
| Iceberg / Delta | 🔍 Evaluate | Spark 4.1.1 Delta incompatibility noted |
| Kubernetes | 🔍 Evaluate | For Spark auto-scaling & Airflow workers |
| Terraform | 📋 Future | Infra-as-code for cloud deployment |
| Superset | 📋 Future | Self-service BI alternative to Grafana |

---

## Decision Records

Key technical decisions and their rationale are documented in `docs/decisions/`.
