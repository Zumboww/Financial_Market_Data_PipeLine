# Project Archive — Historical Artifacts

Files documenting past debugging efforts, obsolete strategies, and deprecated code preserved for reference.

## Structure

```
archive/
├── README.md                    ← this file
├── bug.txt                      ← original JDBC debugging notes (ClickHouse JDBC silently drops rows)
├── gold_aggregation.py          ← deprecated batch Gold layer (replaced by ClickHouse MVs)
├── compose-metabase.yaml        ← deprecated Metabase visualization stack
└── debug_scripts/
    ├── check_bronze_dir.py      ← MinIO Bronze structure verification script
    ├── check_minio.py           ← MinIO connectivity debug script
    └── verify_gold.py           ← Gold layer data verification script
```

## Timeline

| Date | Event |
|------|-------|
| 2026-06-02 | JDBC debugging completed — documented in `bug.txt` |
| 2026-06-02 | Decision to freeze JDBC investigation — see `../decisions/` |
| 2026-06-02 | JDBC replaced with `clickhouse-connect` native insert path |
| 2026-06-02 | Gold batch layer deprecated — ClickHouse MVs are the new analytics layer |
| 2026-06-03 | Metabase stack removed — Grafana was sufficient for visualization needs |

## Deprecated Components

### Metabase (`compose-metabase.yaml`)

Metabase was initially added as a second visualization tool alongside Grafana. It featured:

- **ClickHouse driver built-in** (core since v54) — no manual plugin installation needed
- **Ad-hoc SQL questions** for non-technical users
- **Native ClickHouse support** at port 3040

**Why removed:** Grafana provided everything we needed — dashboards, alerting, pre-built ClickHouse plugin, and a single-pane-of-glass for the pipeline. Metabase was redundant overhead.

## Why Keep These?

These files show the engineering journey: what was attempted, what failed, and how we iterated to a working solution. They serve as reference for future debugging and architectural decisions.
