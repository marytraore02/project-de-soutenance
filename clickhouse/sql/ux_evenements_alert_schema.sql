CREATE TABLE IF NOT EXISTS ux_analytics.ux_frictions (
    window_start DateTime64(3, 'UTC'),
    window_end DateTime64(3, 'UTC'),
    session_id String,
    country LowCardinality(String),
    network_type LowCardinality(String),
    operator LowCardinality(String),
    page_url String,
    element_id Nullable(String),
    friction_type LowCardinality(String),
    occurrence_count UInt32,
    avg_load_time_ms Float32
) ENGINE = MergeTree()
PARTITION BY toYYYYMMDD(window_start)
ORDER BY (friction_type, country, window_start);
