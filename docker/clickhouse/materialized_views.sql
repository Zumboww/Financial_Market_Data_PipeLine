-- ============================================================
-- ClickHouse Materialized Views
-- ============================================================
-- Run after the main prices_tick table is created and has data.
-- These MVs auto-update as new rows arrive in prices_tick.
-- ============================================================

-- C1: Latest price snapshot per asset
CREATE MATERIALIZED VIEW IF NOT EXISTS mv_latest_price
ENGINE = AggregatingMergeTree()
ORDER BY (category, asset_name)
AS SELECT
    category,
    asset_name,
    argMax(current_price, timestamp) AS latest_price,
    argMax(change_1h_pct, timestamp) AS latest_change_1h_pct,
    argMax(change_12h_pct, timestamp) AS latest_change_12h_pct,
    argMax(source, timestamp) AS source,
    max(timestamp) AS last_seen
FROM prices_tick
GROUP BY category, asset_name;

-- C2: 1-minute OHLC candles
CREATE MATERIALIZED VIEW IF NOT EXISTS mv_candles_1m
ENGINE = AggregatingMergeTree()
PARTITION BY toYYYYMM(candle_time)
ORDER BY (category, asset_name, candle_time)
AS SELECT
    category,
    asset_name,
    toStartOfMinute(timestamp) AS candle_time,
    argMin(current_price, timestamp) AS open,
    max(current_price) AS high,
    min(current_price) AS low,
    argMax(current_price, timestamp) AS close,
    count() AS tick_count
FROM prices_tick
GROUP BY category, asset_name, candle_time;

-- C3: 5-minute rolling volatility
CREATE MATERIALIZED VIEW IF NOT EXISTS mv_volatility_5m
ENGINE = AggregatingMergeTree()
ORDER BY (category, asset_name, window_start)
AS SELECT
    category,
    asset_name,
    toStartOfInterval(timestamp, INTERVAL 5 MINUTE) AS window_start,
    stddevPop(current_price) AS volatility,
    avg(current_price) AS avg_price,
    count() AS sample_count
FROM prices_tick
GROUP BY category, asset_name, window_start;

-- C4: Top movers (latest change_1h_pct per asset)
CREATE MATERIALIZED VIEW IF NOT EXISTS mv_top_movers
ENGINE = AggregatingMergeTree()
ORDER BY (category, asset_name)
AS SELECT
    category,
    asset_name,
    argMax(current_price, timestamp) AS current_price,
    argMax(change_1h_pct, timestamp) AS change_1h_pct,
    argMax(source, timestamp) AS source,
    max(timestamp) AS last_seen
FROM prices_tick
GROUP BY category, asset_name;

-- C5: Daily summary
CREATE MATERIALIZED VIEW IF NOT EXISTS mv_daily_summary
ENGINE = AggregatingMergeTree()
PARTITION BY toYYYYMM(day)
ORDER BY (category, asset_name, day)
AS SELECT
    category,
    asset_name,
    toDate(timestamp) AS day,
    min(current_price) AS daily_low,
    max(current_price) AS daily_high,
    avg(current_price) AS daily_avg,
    argMax(current_price, timestamp) AS daily_close,
    count() AS tick_count
FROM prices_tick
GROUP BY category, asset_name, day;
