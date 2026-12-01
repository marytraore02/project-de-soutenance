-- 1. Table tampon qui lit directement le topic Kafka
CREATE TABLE IF NOT EXISTS ux_analytics.kafka_raw_queue (
    event_id String,
    session_id String,
    user_id String,
    timestamp_client String,
    timestamp_server String,
    platform String,
    device_tier String,
    network_type String,
    operator String,
    country String,
    event_type String,
    page_url String,
    element_id Nullable(String),
    load_time_ms UInt32,
    payload_size_kb UInt32,
    http_status UInt16,
    is_offline_buffered UInt8
) ENGINE = Kafka()
SETTINGS 
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'ux-events',
    kafka_group_name = 'clickhouse_raw_consumer',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 2;

-- 2. Vue matérialisée qui transfère et convertit les dates vers raw_events
CREATE MATERIALIZED VIEW IF NOT EXISTS ux_analytics.mv_raw_events TO ux_analytics.raw_events AS
SELECT 
    event_id,
    session_id,
    user_id,
    parseDateTime64BestEffort(timestamp_client, 3, 'UTC') AS timestamp_client,
    parseDateTime64BestEffort(timestamp_server, 3, 'UTC') AS timestamp_server,
    platform,
    device_tier,
    network_type,
    operator,
    country,
    event_type,
    page_url,
    element_id,
    load_time_ms,
    payload_size_kb,
    http_status,
    is_offline_buffered
FROM ux_analytics.kafka_raw_queue;
