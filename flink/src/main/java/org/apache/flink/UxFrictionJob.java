package org.apache.flink;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.TableResult;


public class UxFrictionJob {

    private static final Logger LOG = LoggerFactory.getLogger(UxFrictionJob.class);

    /* ─── Configuration (env, valeurs par défaut pour Docker) ─── */
    private static final String KAFKA_BOOTSTRAP = env("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092");
    private static final String KAFKA_TOPIC = env("KAFKA_TOPIC_UX", "ux-events");
    private static final String KAFKA_GROUP = env("KAFKA_GROUP_ID", "flink-ux-analyzer");
    // "latest-offset" : temps réel pur (ignore l'historique). "earliest-offset" : relit tout le topic.
    private static final String KAFKA_STARTUP_MODE = env("KAFKA_STARTUP_MODE", "latest-offset");
    private static final String CH_JDBC_URL = env("CLICKHOUSE_JDBC_URL", "clickhouse://clickhouse:8123");
    private static final String CH_USER = env("CLICKHOUSE_USER", "default");
    private static final String CH_PASSWORD = env("CLICKHOUSE_PASSWORD", "");
    private static final int PARALLELISM = Integer.parseInt(env("FLINK_PARALLELISM", "2"));
    private static final String CHECKPOINT_INTERVAL = env("FLINK_CHECKPOINT_INTERVAL", "30s");
    // Ingestion brute canonique = MV ClickHouse (kafka_raw_queue -> mv_raw_events).
    // Le raw sink Flink est désactivé par défaut pour éviter les doublons dans
    // raw_events (les deux voies consommaient le même topic). Le remettre à
    // "true" seulement si la voie ClickHouse native est arrêtée.
    private static final boolean ENABLE_RAW_SINK = Boolean.parseBoolean(env("FLINK_ENABLE_RAW_SINK", "false"));

    private static String env(String key, String defaultValue) {
        String v = System.getenv(key);
        return (v == null || v.isBlank()) ? defaultValue : v;
    }

    /* ─── Colonnes physiques du schéma source (correspond à events.jsonl / raw_events, schéma A) ─── */
    private static final String[] RAW_COLUMNS = {
        "event_id", "event_name", "event_timestamp", "collector_timestamp",
        "distinct_id", "user_id", "device_id", "session_id", "session_index", "event_index",
        "platform", "device_type", "os_name", "os_version", "browser_name", "browser_version",
        "app_version", "screen_width", "screen_height", "connection_type", "language",
        "timezone", "geo_country", "geo_city", "page_url", "page_path", "referrer",
        "utm_source", "utm_medium", "utm_campaign", "consent_analytics", "properties"
    };

    /* ─── DDL : source Kafka (format JSON, événement par ligne, schéma A riche) ───
       Tous les identificateurs de colonnes sont protégés par des backticks car
       certains (ex: language, properties) sont des mots réservés de Flink SQL/Calcite. */
    private static String kafkaSourceDdl() {
        return String.join("\n",
            "CREATE TABLE IF NOT EXISTS kafka_ux_source (",
            "    `event_id` STRING,",
            "    `event_name` STRING,",
            "    `event_timestamp` STRING,",
            "    `collector_timestamp` STRING,",
            "    `distinct_id` STRING,",
            "    `user_id` STRING,",
            "    `device_id` STRING,",
            "    `session_id` STRING,",
            "    `session_index` INT,",
            "    `event_index` INT,",
            "    `platform` STRING,",
            "    `device_type` STRING,",
            "    `os_name` STRING,",
            "    `os_version` STRING,",
            "    `browser_name` STRING,",
            "    `browser_version` STRING,",
            "    `app_version` STRING,",
            "    `screen_width` INT,",
            "    `screen_height` INT,",
            "    `connection_type` STRING,",
            "    `language` STRING,",
            "    `timezone` STRING,",
            "    `geo_country` STRING,",
            "    `geo_city` STRING,",
            "    `page_url` STRING,",
            "    `page_path` STRING,",
            "    `referrer` STRING,",
            "    `utm_source` STRING,",
            "    `utm_medium` STRING,",
            "    `utm_campaign` STRING,",
            "    `consent_analytics` BOOLEAN,",
            "    `properties` STRING,",
            "    -- Temps de traitement : horloge de Flink à la réception de l'événement.",
            "    -- Pas de watermark : les fenêtres se ferment dès que le temps réel est écoulé.",
            "    `proc_time` AS PROCTIME()",
            ") WITH (",
            "    'connector' = 'kafka',",
            "    'topic' = '" + KAFKA_TOPIC + "',",
            "    'properties.bootstrap.servers' = '" + KAFKA_BOOTSTRAP + "',",
            "    'properties.group.id' = '" + KAFKA_GROUP + "',",
            "    'scan.startup.mode' = '" + KAFKA_STARTUP_MODE + "',",
            "    'format' = 'json',",
            "    -- Contrat de schéma STRICT : le topic ux-events transporte le schéma A riche",
            "    -- tel que produit par data/raw/events.jsonl. Un message hors schéma fait",
            "    -- échouer le job plutôt que de produire silencieusement des NULL.",
            "    'json.fail-on-missing-field' = 'true',",
            "    'json.ignore-parse-errors' = 'false'",
            ")");
    }

    /* ─── DDL : sink ClickHouse — événements bruts (schéma A riche) ───
       Tous les identificateurs de colonnes sont protégés par des backticks. */
    private static String clickhouseRawSinkDdl() {
        return String.join("\n",
            "CREATE TABLE IF NOT EXISTS clickhouse_raw_sink (",
            "    `event_id` STRING,",
            "    `event_name` STRING,",
            "    `event_timestamp` TIMESTAMP(3),",
            "    `collector_timestamp` TIMESTAMP(3),",
            "    `distinct_id` STRING,",
            "    `user_id` STRING,",
            "    `device_id` STRING,",
            "    `session_id` STRING,",
            "    `session_index` INT,",
            "    `event_index` INT,",
            "    `platform` STRING,",
            "    `device_type` STRING,",
            "    `os_name` STRING,",
            "    `os_version` STRING,",
            "    `browser_name` STRING,",
            "    `browser_version` STRING,",
            "    `app_version` STRING,",
            "    `screen_width` INT,",
            "    `screen_height` INT,",
            "    `connection_type` STRING,",
            "    `language` STRING,",
            "    `timezone` STRING,",
            "    `geo_country` STRING,",
            "    `geo_city` STRING,",
            "    `page_url` STRING,",
            "    `page_path` STRING,",
            "    `referrer` STRING,",
            "    `utm_source` STRING,",
            "    `utm_medium` STRING,",
            "    `utm_campaign` STRING,",
            "    `consent_analytics` BOOLEAN,",
            "    `properties` STRING",
            ") WITH (",
            "    'connector' = 'clickhouse',",
            "    'url' = '" + CH_JDBC_URL + "',",
            "    'database-name' = 'ux_analytics',",
            "    'table-name' = 'raw_events',",
            "    'username' = '" + CH_USER + "',",
            "    'password' = '" + CH_PASSWORD + "',",
            "    'sink.batch-size' = '500',",
            "    'sink.flush-interval' = '1000',",
            "    'sink.max-retries' = '3'",
            ")");
    }

    /* ─── DDL : sink ClickHouse — frictions détectées ───
       Tous les identificateurs de colonnes sont protégés par des backticks. */
    private static String clickhouseFrictionSinkDdl() {
        return String.join("\n",
            "CREATE TABLE IF NOT EXISTS clickhouse_friction_sink (",
            "    `window_start` TIMESTAMP(3),",
            "    `window_end` TIMESTAMP(3),",
            "    `session_id` STRING,",
            "    `country` STRING,",
            "    `connection_type` STRING,",
            "    `page_url` STRING,",
            "    `friction_type` STRING,",
            "    `occurrence_count` BIGINT,",
            "    `avg_load_time_ms` FLOAT",
            ") WITH (",
            "    'connector' = 'clickhouse',",
            "    'url' = '" + CH_JDBC_URL + "',",
            "    'database-name' = 'ux_analytics',",
            "    'table-name' = 'ux_frictions',",
            "    'username' = '" + CH_USER + "',",
            "    'password' = '" + CH_PASSWORD + "',",
            "    'sink.batch-size' = '500',",
            "    'sink.flush-interval' = '1000',",
            "    'sink.max-retries' = '3'",
            ")");
    }

    /* ─── DML : une seule déclaration STATEMENT SET (lecture Kafka partagée) ─── */
    private static String jobDml() {
        String rawSelect = "SELECT "
            + "`event_id`, `event_name`, "
            + "TO_TIMESTAMP(REPLACE(REPLACE(`event_timestamp`, 'T', ' '), 'Z', '')) AS `event_timestamp`, "
            + "TO_TIMESTAMP(REPLACE(REPLACE(`collector_timestamp`, 'T', ' '), 'Z', '')) AS `collector_timestamp`, "
            + "`distinct_id`, `user_id`, `device_id`, `session_id`, `session_index`, `event_index`, "
            + "`platform`, `device_type`, `os_name`, `os_version`, `browser_name`, `browser_version`, "
            + "`app_version`, `screen_width`, `screen_height`, `connection_type`, `language`, `timezone`, "
            + "`geo_country`, `geo_city`, `page_url`, `page_path`, `referrer`, "
            + "`utm_source`, `utm_medium`, `utm_campaign`, `consent_analytics`, `properties` "
            + "FROM kafka_ux_source";
        String rawInsert = ENABLE_RAW_SINK
            ? "INSERT INTO clickhouse_raw_sink " + rawSelect + ";"
            : "-- raw sink désactivé (FLINK_ENABLE_RAW_SINK=false)";

        return String.join("\n",
            "EXECUTE STATEMENT SET",
            "BEGIN",
            rawInsert,
            "",
            "-- Règle 1 : Rage Clicks (interactions répétées sur une même session, fenêtre 10s)",
            "INSERT INTO clickhouse_friction_sink",
            "SELECT",
            "    TUMBLE_START(`proc_time`, INTERVAL '10' SECOND) AS `window_start`,",
            "    TUMBLE_END(`proc_time`, INTERVAL '10' SECOND)   AS `window_end`,",
            "    `session_id`, `geo_country` AS `country`, `connection_type`, `page_url`,",
            "    'RAGE_CLICK' AS `friction_type`,",
            "    COUNT(*) AS `occurrence_count`,",
            "    CAST(AVG(COALESCE(CAST(JSON_VALUE(`properties`, '$.load_time_ms') AS INT), 0)) AS FLOAT) AS `avg_load_time_ms`",
            "FROM kafka_ux_source",
            "WHERE `event_name` IN ('select_item', 'add_to_cart', 'remove_from_cart')",
            "GROUP BY",
            "    TUMBLE(`proc_time`, INTERVAL '10' SECOND),",
            "    `session_id`, `geo_country`, `connection_type`, `page_url`",
            "HAVING COUNT(*) >= 4;",
            "",
            "-- Règle 2 : Latence critique (load_time_ms > 5000 ms extrait de properties)",
            "INSERT INTO clickhouse_friction_sink",
            "SELECT",
            "    TUMBLE_START(`proc_time`, INTERVAL '10' SECOND) AS `window_start`,",
            "    TUMBLE_END(`proc_time`, INTERVAL '10' SECOND)   AS `window_end`,",
            "    `session_id`, `geo_country` AS `country`, `connection_type`, `page_url`,",
            "    'CRITICAL_LATENCY' AS `friction_type`,",
            "    COUNT(*) AS `occurrence_count`,",
            "    CAST(AVG(COALESCE(CAST(JSON_VALUE(`properties`, '$.load_time_ms') AS INT), 0)) AS FLOAT) AS `avg_load_time_ms`",
            "FROM kafka_ux_source",
            "WHERE COALESCE(CAST(JSON_VALUE(`properties`, '$.load_time_ms') AS INT), 0) > 5000",
            "GROUP BY",
            "    TUMBLE(`proc_time`, INTERVAL '10' SECOND),",
            "    `session_id`, `geo_country`, `connection_type`, `page_url`;",
            "END");
    }

    public static void main(String[] args) throws Exception {
        LOG.info("🚀 Démarrage de UxFrictionJob (temps de traitement, schéma A enrichi)");
        LOG.info("   Kafka bootstrap   = {}", KAFKA_BOOTSTRAP);
        LOG.info("   Kafka topic       = {}", KAFKA_TOPIC);
        LOG.info("   Kafka group.id    = {}", KAFKA_GROUP);
        LOG.info("   Kafka startup     = {}", KAFKA_STARTUP_MODE);
        LOG.info("   ClickHouse JDBC   = {}", CH_JDBC_URL);
        LOG.info("   Parallelism       = {}", PARALLELISM);
        LOG.info("   Checkpoint        = {} (EXACTLY_ONCE)", CHECKPOINT_INTERVAL);
        LOG.info("   Raw sink enabled  = {}", ENABLE_RAW_SINK);

        EnvironmentSettings settings = EnvironmentSettings.newInstance()
                .inStreamingMode()
                .build();
        TableEnvironment tEnv = TableEnvironment.create(settings);

        // Parallélisme et nom du job (visible dans l'UI Flink)
        tEnv.getConfig().set("parallelism.default", String.valueOf(PARALLELISM));
        tEnv.getConfig().set("pipeline.name", "UX Frictions Analyzer");

        // Checkpoints : indispensables pour un sink fiable en streaming (EXACTLY_ONCE)
        tEnv.getConfig().set("execution.checkpointing.interval", CHECKPOINT_INTERVAL);
        tEnv.getConfig().set("execution.checkpointing.mode", "EXACTLY_ONCE");

        // 1) Déclaration des tables
        LOG.info("📋 Déclaration de la source Kafka (schéma A riche)...");
        tEnv.executeSql(kafkaSourceDdl());

        if (ENABLE_RAW_SINK) {
            LOG.info("📋 Déclaration du sink ClickHouse (événements bruts)...");
            tEnv.executeSql(clickhouseRawSinkDdl());
        }
        LOG.info("📋 Déclaration du sink ClickHouse (frictions)...");
        tEnv.executeSql(clickhouseFrictionSinkDdl());

        // 2) Exécution des deux règles d'insertion dans un seul job (lecture Kafka partagée)
        LOG.info("⚡ Exécution du STATEMENT SET (détection de frictions)...");
        TableResult result = tEnv.executeSql(jobDml());
        result.getJobClient().ifPresent(client -> {
            LOG.info("✅ Job Flink soumis — JobID: {}", client.getJobID());
        });
        result.await();

        LOG.info("✅ UxFrictionJob terminé.");
    }
}
