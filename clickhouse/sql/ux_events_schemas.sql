CREATE DATABASE IF NOT EXISTS ux_analytics;

-- Schéma raw_events aligné sur le fichier source de vérité :
-- python/synthetic_ux_data/data/raw/events.jsonl (schéma A riche).
-- Les champs de premier niveau sont des colonnes dédiées ; properties
-- (objet JSON imbriqué, variable selon event_name) est stocke en texte.
CREATE TABLE IF NOT EXISTS ux_analytics.raw_events (
    event_id String,
    event_name LowCardinality(String),
    event_timestamp DateTime64(3, 'UTC'),
    collector_timestamp DateTime64(3, 'UTC'),
    distinct_id String,
    user_id Nullable(String),
    device_id String,
    session_id String,
    session_index UInt32,
    event_index UInt32,
    platform LowCardinality(String),
    device_type LowCardinality(String),
    os_name LowCardinality(String),
    os_version LowCardinality(String),
    browser_name LowCardinality(Nullable(String)),
    browser_version LowCardinality(Nullable(String)),
    app_version LowCardinality(Nullable(String)),
    screen_width UInt16,
    screen_height UInt16,
    connection_type LowCardinality(String),
    language LowCardinality(String),
    timezone LowCardinality(String),
    geo_country LowCardinality(String),
    geo_city LowCardinality(String),
    page_url String,
    page_path String,
    referrer Nullable(String),
    utm_source LowCardinality(Nullable(String)),
    utm_medium LowCardinality(Nullable(String)),
    utm_campaign LowCardinality(Nullable(String)),
    consent_analytics Bool,
    properties String
) ENGINE = MergeTree()
PARTITION BY toYYYYMMDD(event_timestamp)
ORDER BY (session_id, event_index, event_timestamp);
