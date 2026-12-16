-- Cohérence des flux (topic -> ClickHouse -> Flink) :
--   * Le topic ux-events transporte le schéma riche du générateur JSONL (schéma A),
--     tel que produit par python/synthetic_ux_data/data/raw/events.jsonl.
--   * Ingestion brute canonique = CETTE vue matérialisée (kafka_raw_queue -> raw_events).
--   * Garde-fou MV : tout message sans event_id est rejeté.

-- 1. Table tampon qui lit directement le topic Kafka (tous les champs en String)
CREATE TABLE IF NOT EXISTS ux_analytics.kafka_raw_queue (
    event_id            String,
    event_name          String,
    event_timestamp     String,
    collector_timestamp String,
    distinct_id         String,
    user_id             String,
    device_id           String,
    session_id          String,
    session_index       String,
    event_index         String,
    platform            String,
    device_type         String,
    os_name             String,
    os_version          String,
    browser_name        String,
    browser_version     String,
    app_version         String,
    screen_width        String,
    screen_height       String,
    connection_type     String,
    language            String,
    timezone            String,
    geo_country         String,
    geo_city            String,
    page_url            String,
    page_path           String,
    referrer            String,
    utm_source          String,
    utm_medium          String,
    utm_campaign        String,
    consent_analytics   String,
    properties          String
) ENGINE = Kafka()
SETTINGS
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'ux-events',
    kafka_group_name = 'clickhouse_raw_consumer',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 2;

-- 2. Vue matérialisée qui transfère et convertit les types vers raw_events
--    Casts explicites via if() + CAST pour éviter les conflits de type (UInt8 vs UInt32/UInt16/Bool).
CREATE MATERIALIZED VIEW IF NOT EXISTS ux_analytics.mv_raw_events TO ux_analytics.raw_events AS
SELECT
    event_id,
    event_name,
    parseDateTime64BestEffort(event_timestamp, 3, 'UTC') AS event_timestamp,
    parseDateTime64BestEffort(collector_timestamp, 3, 'UTC') AS collector_timestamp,
    distinct_id,
    if(user_id = '', NULL, user_id) AS user_id,
    device_id,
    session_id,
    CAST(if(session_index = '', '0', session_index) AS UInt32) AS session_index,
    CAST(if(event_index = '', '0', event_index) AS UInt32) AS event_index,
    platform,
    device_type,
    os_name,
    os_version,
    if(browser_name = '', NULL, browser_name) AS browser_name,
    if(browser_version = '', NULL, browser_version) AS browser_version,
    if(app_version = '', NULL, app_version) AS app_version,
    CAST(if(screen_width = '', '0', screen_width) AS UInt16) AS screen_width,
    CAST(if(screen_height = '', '0', screen_height) AS UInt16) AS screen_height,
    connection_type,
    language,
    timezone,
    geo_country,
    geo_city,
    page_url,
    page_path,
    if(referrer = '', NULL, referrer) AS referrer,
    if(utm_source = '', NULL, utm_source) AS utm_source,
    if(utm_medium = '', NULL, utm_medium) AS utm_medium,
    if(utm_campaign = '', NULL, utm_campaign) AS utm_campaign,
    CAST(if(consent_analytics = 'true', true, false) AS Bool) AS consent_analytics,
    properties
FROM ux_analytics.kafka_raw_queue
WHERE event_id != '';
