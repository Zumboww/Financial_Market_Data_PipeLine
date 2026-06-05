# Grafana Queries — Zumboww Pipeline

All queries target the `zumboww` database in ClickHouse.

> **Visualization type hints:** **Table** for raw data, **Time series** with `$__timeInterval()` (or `toStartOfMinute(timestamp)`) as time column, **Stat** for summaries, **Bar gauge** for rankings, **Candlestick** for OHLC.

---

## Queries against `prices_tick` (recommended for flexibility)

### Latest prices (Table)

```sql
SELECT timestamp, asset_name, current_price, change_1h_pct
FROM zumboww.prices_tick
WHERE $__timeFilter(timestamp)
ORDER BY timestamp DESC
LIMIT 50
```

### Top movers — last 5 min (Bar gauge / Table)

```sql
SELECT asset_name, current_price, change_1h_pct, volatility_ratio
FROM zumboww.prices_tick
WHERE timestamp > now() - INTERVAL 5 MINUTE
ORDER BY abs(change_1h_pct) DESC
LIMIT 10
```

### Price history — single asset (Time series)

Replace `'bitcoin'` with any asset name.

```sql
SELECT $__timeInterval(timestamp) AS time,
       avg(current_price) AS avg_price,
       min(min_1h) AS min_price,
       max(max_1h) AS max_price
FROM zumboww.prices_tick
WHERE asset_name = 'bitcoin' AND $__timeFilter(timestamp)
GROUP BY time
ORDER BY time
```

### Volatility ranking (Bar chart)

```sql
SELECT asset_name, avg(volatility_ratio) AS avg_volatility
FROM zumboww.prices_tick
WHERE $__timeFilter(timestamp)
GROUP BY asset_name
ORDER BY avg_volatility DESC
LIMIT 10
```

### Hourly OHLC candle (Time series → Candlestick)

```sql
SELECT $__timeInterval(timestamp) AS time,
       argMin(current_price, timestamp) AS open,
       max(current_price) AS high,
       min(current_price) AS low,
       argMax(current_price, timestamp) AS close
FROM zumboww.prices_tick
WHERE $__timeFilter(timestamp)
GROUP BY time
ORDER BY time
```

### Data volume per source (Pie / Stat)

```sql
SELECT source, count() AS rows
FROM zumboww.prices_tick
WHERE $__timeFilter(timestamp)
GROUP BY source
```

### Pipeline overview (Stat)

```sql
SELECT uniq(asset_name) AS assets,
       max(timestamp) AS last_update,
       count() AS total_rows
FROM zumboww.prices_tick
```

---

## Queries against materialized views (pre-aggregated)

### Live price table (Table)

```sql
SELECT asset_name, latest_price, last_seen
FROM zumboww.mv_latest_price
ORDER BY latest_price DESC
```

### Candlestick chart — 1-hour candles (Candlestick)

```sql
SELECT
  toStartOfHour(candle_time) AS t,
  argMin(open, candle_time) AS open,
  max(high) AS high,
  min(low) AS low,
  argMax(close, candle_time) AS close
FROM zumboww.mv_candles_1m
WHERE candle_time > now() - INTERVAL 24 HOUR
GROUP BY t ORDER BY t
```

### Top movers (Bar gauge)

```sql
SELECT asset_name, change_1h_pct, current_price
FROM zumboww.mv_top_movers
ORDER BY abs(change_1h_pct) DESC LIMIT 10
```

### Daily summary (Table / Time series)

```sql
SELECT day, asset_name, daily_low, daily_high, daily_avg, daily_close, tick_count
FROM zumboww.mv_daily_summary
WHERE day > today() - 7
ORDER BY day DESC, asset_name
```

### Volatility breakdown (Bar chart)

```sql
SELECT asset_name, window_start, volatility, avg_price, sample_count
FROM zumboww.mv_volatility_5m
WHERE window_start > now() - INTERVAL 1 HOUR
ORDER BY volatility DESC
LIMIT 20
```
