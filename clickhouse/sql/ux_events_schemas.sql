CREATE DATABASE IF NOT EXISTS ux_analytics;

CREATE TABLE IF NOT EXISTS ux_analytics.raw_events (
    event_id String,
    session_id String,
    user_id String,
    timestamp_client DateTime64(3, 'UTC'),
    timestamp_server DateTime64(3, 'UTC'),
    platform LowCardinality(String),
    device_tier LowCardinality(String),
    network_type LowCardinality(String),
    operator LowCardinality(String),
    country LowCardinality(String),
    event_type LowCardinality(String),
    page_url String,
    element_id Nullable(String),
    load_time_ms UInt32,
    payload_size_kb UInt32,
    http_status UInt16,
    is_offline_buffered UInt8
) ENGINE = MergeTree()
PARTITION BY toYYYYMMDD(timestamp_client)
ORDER BY (country, network_type, page_url, timestamp_client);
