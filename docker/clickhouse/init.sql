CREATE TABLE IF NOT EXISTS prices_tick
(
    asset_name      LowCardinality(String),
    category        LowCardinality(String),
    current_price   Float64,
    min_1h          Float64,
    max_1h          Float64,
    min_12h         Float64,
    max_12h         Float64,
    change_1h_pct   Float32,
    change_12h_pct  Float32,
    spread_1h       Float64,
    spread_12h      Float64,
    volatility_ratio Float32,
    ingestion_delay_ms Float64,
    timestamp       DateTime,
    ingestion_ts    DateTime,
    source          LowCardinality(String),
    processing_ts   DateTime DEFAULT now()
)
ENGINE = MergeTree()
PARTITION BY toYYYYMM(timestamp)
ORDER BY (category, asset_name, timestamp)
TTL timestamp + INTERVAL 90 DAY;
