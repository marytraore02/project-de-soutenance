-- Schéma ClickHouse du moteur REES46.
-- ATTENTION : NON exécuté dans l'environnement de génération (pas de ClickHouse disponible) — à valider chez vous.
-- Base dédiée `rees46` : n'interfère ni avec ux_analytics ni avec ux_synth.
-- Chaîne :  topic Kafka rees46-events -> kafka_events_queue -> mv_events -> events
--           job Flink (à venir)       -> pattern_matches
--
-- Exécution (remplacer <conteneur> par le nom de votre conteneur ClickHouse, `docker ps` ; ajouter
-- --user/--password si votre instance en exige) :
--   docker exec -i <conteneur> clickhouse-client --multiquery < clickhouse/sql/rees46_schema.sql
--
-- ORDRE À RESPECTER : créer ce schéma AVANT de lancer le producteur. Un nouveau groupe de consommateurs
-- peut ignorer des messages déjà présents dans le topic selon la configuration de décalage (offset) ;
-- les requêtes de rees46_checks.sql détectent tout écart avec le bilan du producteur.

CREATE DATABASE IF NOT EXISTS rees46;

-- 1. Table finale des événements : reflet fidèle du flux, doublons d'envoi INCLUS (volontairement pas de
--    ReplacingMergeTree : un double envoi doit rester visible, voir rees46_checks.sql).
--    source_row identifie un événement de façon unique dans un mois de CSV.
CREATE TABLE IF NOT EXISTS rees46.events
(
    source_row    UInt64,
    event_time    DateTime64(3, 'UTC'),
    event_type    LowCardinality(String),
    product_id    UInt64,
    category_id   UInt64,
    category_code LowCardinality(Nullable(String)),
    brand         LowCardinality(Nullable(String)),
    price         Nullable(Float64),
    user_id       UInt64,
    user_session  String,
    ingested_at   DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(event_time)
ORDER BY (user_session, event_time, source_row);

-- 2. Table qui lit directement le topic Kafka. Les noms et l'ordre des champs sont ceux du message JSON
--    produit par python/rees46/producer_rees46_events.py (event_ts_ms = millisecondes UTC).
--    Un message illisible bloque le consommateur au lieu d'être ignoré en silence : c'est voulu.
CREATE TABLE IF NOT EXISTS rees46.kafka_events_queue
(
    source_row    UInt64,
    event_ts_ms   Int64,
    event_type    String,
    product_id    UInt64,
    category_id   UInt64,
    category_code Nullable(String),
    brand         Nullable(String),
    price         Nullable(Float64),
    user_id       UInt64,
    user_session  String
)
ENGINE = Kafka()
SETTINGS
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'rees46-events',
    kafka_group_name = 'clickhouse_rees46_v1',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 2;

-- 3. Vue matérialisée : convertit l'horodatage et alimente events.
CREATE MATERIALIZED VIEW IF NOT EXISTS rees46.mv_events TO rees46.events AS
SELECT
    source_row,
    fromUnixTimestamp64Milli(event_ts_ms, 'UTC') AS event_time,
    event_type,
    product_id,
    category_id,
    category_code,
    brand,
    price,
    user_id,
    user_session
FROM rees46.kafka_events_queue;

-- 4. Détections de motifs (alimentée par le job Flink). Mêmes champs que le moteur Python
--    (pattern_matches_*.parquet) ; les noms génériques case_id / item_id y deviennent
--    user_session / product_id, noms du jeu REES46. run_id distingue deux rejeux.
CREATE TABLE IF NOT EXISTS rees46.pattern_matches
(
    pattern_id        LowCardinality(String),
    pattern_type      LowCardinality(String),
    user_session      String,
    product_id        Nullable(UInt64),            -- null pour les motifs au niveau de la session (item_alternation)
    first_event_time  DateTime64(3, 'UTC'),
    last_event_time   DateTime64(3, 'UTC'),
    event_sequence    String,
    event_count       UInt32,
    time_difference_s Float64,
    threshold_used    Nullable(Float64),
    category_id       Nullable(UInt64),
    price             Nullable(Float64),
    until_observed    Nullable(Bool),
    first_source_row  UInt64,
    last_source_row   UInt64,
    run_id            LowCardinality(String) DEFAULT '',
    inserted_at       DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(first_event_time)
ORDER BY (pattern_id, user_session, first_source_row);

-- Réinitialisation pour un nouveau rejeu complet (décommenter après réflexion : supprime les données) :
--   1. supprimer ou recréer le topic rees46-events (Kafka UI, port 8040) ;
--   2. TRUNCATE TABLE rees46.events;  TRUNCATE TABLE rees46.pattern_matches;
--   3. changer kafka_group_name (clean : DROP TABLE rees46.mv_events; DROP TABLE rees46.kafka_events_queue;
--      puis recréer les deux avec un nouveau nom de groupe, par exemple clickhouse_rees46_v2).
