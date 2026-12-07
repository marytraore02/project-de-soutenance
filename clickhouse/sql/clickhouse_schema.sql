-- Schéma ClickHouse. ATTENTION : NON exécuté dans l'environnement de génération (pas de ClickHouse disponible) — à valider chez vous.
-- Compatible ClickHouse 25.x. N'interfère pas avec une base existante : base dédiée `ux_synth`.

CREATE DATABASE IF NOT EXISTS ux_synth;

CREATE TABLE IF NOT EXISTS ux_synth.events_raw
(
    event_id            String,
    event_name          LowCardinality(String),
    event_timestamp     DateTime64(3, 'UTC'),
    collector_timestamp DateTime64(3, 'UTC'),
    distinct_id         String,
    user_id             Nullable(String),
    device_id           String,
    session_id          String,
    session_index       UInt32,
    event_index         UInt32,
    platform            LowCardinality(String),
    device_type         LowCardinality(String),
    os_name             LowCardinality(String),
    os_version          LowCardinality(String),
    browser_name        LowCardinality(Nullable(String)),
    browser_version     LowCardinality(Nullable(String)),
    app_version         LowCardinality(Nullable(String)),
    screen_width        UInt16,
    screen_height       UInt16,
    connection_type     LowCardinality(String),
    language            LowCardinality(String),
    timezone            LowCardinality(String),
    geo_country         LowCardinality(String),
    geo_city            LowCardinality(String),
    page_url            String,
    page_path           String,
    referrer            Nullable(String),
    utm_source          LowCardinality(Nullable(String)),
    utm_medium          LowCardinality(Nullable(String)),
    utm_campaign        LowCardinality(Nullable(String)),
    consent_analytics   Bool,
    properties          String          -- objet JSON stocké en texte ; lecture via JSONExtract*
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(event_timestamp)
ORDER BY (session_id, event_index, event_timestamp);

-- Table brute = reflet fidèle du flux (doublons d'envoi INCLUS). Vue dédoublonnée sur event_id :
CREATE OR REPLACE VIEW ux_synth.events AS
SELECT * FROM ux_synth.events_raw ORDER BY collector_timestamp LIMIT 1 BY event_id;

-- Vérité terrain (chargée à part, jamais jointe dans le flux d'ingestion) :
CREATE TABLE IF NOT EXISTS ux_synth.ground_truth_sessions
(
    session_id String, scenario_id LowCardinality(String), primary_issue LowCardinality(String), issue_stage LowCardinality(String),
    expected_friction Bool, expected_outcome LowCardinality(String), expected_detection_rule LowCardinality(String),
    recovered LowCardinality(String), attempts UInt16, final_stage LowCardinality(String), n_events UInt32
)
ENGINE = MergeTree ORDER BY session_id;

-- Exemple d'exploitation des propriétés JSON :
-- SELECT session_id, JSONExtractUInt(properties, 'load_time_ms') AS load_ms
-- FROM ux_synth.events WHERE event_name = 'page_view' AND load_ms > 3000;
