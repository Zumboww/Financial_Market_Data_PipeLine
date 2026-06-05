# Decision: Freeze JDBC Investigation

**Date:** 2026-06-02

## Context

ClickHouse JDBC 0.8.1 silently drops rows during `foreachBatch` inserts in Spark Structured Streaming.

## Evidence

Reproduced after all of the following were tried:
- Schema alignment (column order matching table DDL)
- Type casting (LongType → DoubleType)
- Batch size tuning (1000 → 500)
- `coalesce(1)` to single partition
- `isolationLevel=NONE`

**Native protocol works correctly** — confirmed via `clickhouse-client` subprocess test.

## Decision

JDBC is abandoned in favor of `clickhouse-connect` native insert path.

## Rationale

- `clickhouse-connect` uses ClickHouse-native insert logic (HTTP protocol)
- `pandas.DataFrame` → ClickHouse path is heavily tested
- No JDBC translation layer
- No Spark JDBC partition writer weirdness
- No silent Java batch failure

## Status

`silver_to_clickhouse.py` rewritten to use `clickhouse_connect.get_client()` → `client.insert_df()`.
Dependency added to `requirements-spark.txt` as `clickhouse-connect`.

Not every bug deserves solving. Some deserve bypassing.
