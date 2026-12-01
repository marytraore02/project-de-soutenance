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
    // private static final String CH_JDBC_URL = env("CLICKHOUSE_JDBC_URL", "jdbc:clickhouse://clickhouse:8123/ux_analytics");
    private static final String CH_JDBC_URL = env("CLICKHOUSE_JDBC_URL", "clickhouse://clickhouse:8123");
    private static final String CH_USER = env("CLICKHOUSE_USER", "default");
    private static final String CH_PASSWORD = env("CLICKHOUSE_PASSWORD", "");
    private static final int PARALLELISM = Integer.parseInt(env("FLINK_PARALLELISM", "2"));
    private static final String CHECKPOINT_INTERVAL = env("FLINK_CHECKPOINT_INTERVAL", "30s");
    private static final boolean ENABLE_RAW_SINK = Boolean.parseBoolean(env("FLINK_ENABLE_RAW_SINK", "true"));

    private static String env(String key, String defaultValue) {
        String v = System.getenv(key);
        return (v == null || v.isBlank()) ? defaultValue : v;
    }

    /* ─── Colonnes physiques du schéma source (correspond à raw_events de ClickHouse) ─── */
    private static final String[] RAW_COLUMNS = {
        "event_id", "session_id", "user_id", "timestamp_client", "timestamp_server",
        "platform", "device_tier", "network_type", "operator", "country",
        "event_type", "page_url", "element_id", "load_time_ms", "payload_size_kb",
        "http_status", "is_offline_buffered"
    };

    /* ─── DDL : source Kafka (format JSON, événement par ligne) ─── */
    private static String kafkaSourceDdl() {
        return String.join("\n",
            "CREATE TABLE IF NOT EXISTS kafka_ux_source (",
            "    event_id STRING,",
            "    session_id STRING,",
            "    user_id STRING,",
            "    timestamp_client STRING,",
            "    timestamp_server STRING,",
            "    platform STRING,",
            "    device_tier STRING,",
            "    network_type STRING,",
            "    operator STRING,",
            "    country STRING,",
            "    event_type STRING,",
            "    page_url STRING,",
            "    element_id STRING,",
            "    load_time_ms INT,",
            "    payload_size_kb INT,",
            "    http_status INT,",
            "    is_offline_buffered BOOLEAN,",
            "    -- Temps de traitement : horloge de Flink à la réception de l'événement.",
            "    -- Pas de watermark : les fenêtres se ferment dès que le temps réel est écoulé.",
            "    proc_time AS PROCTIME()",
            ") WITH (",
            "    'connector' = 'kafka',",
            "    'topic' = '" + KAFKA_TOPIC + "',",
            "    'properties.bootstrap.servers' = '" + KAFKA_BOOTSTRAP + "',",
            "    'properties.group.id' = '" + KAFKA_GROUP + "',",
            "    'scan.startup.mode' = '" + KAFKA_STARTUP_MODE + "',",
            "    'format' = 'json',",
            "    'json.fail-on-missing-field' = 'false',",
            "    'json.ignore-parse-errors' = 'false'",
            ")");
    }

    /* ─── DDL : sink ClickHouse — événements bruts ─── */
    private static String clickhouseRawSinkDdl() {
        return String.join("\n",
            "CREATE TABLE IF NOT EXISTS clickhouse_raw_sink (",
            "    event_id STRING,",
            "    session_id STRING,",
            "    user_id STRING,",
            "    timestamp_client TIMESTAMP(3),",
            "    timestamp_server TIMESTAMP(3),",
            "    platform STRING,",
            "    device_tier STRING,",
            "    network_type STRING,",
            "    operator STRING,",
            "    country STRING,",
            "    event_type STRING,",
            "    page_url STRING,",
            "    element_id STRING,",
            "    load_time_ms INT,",
            "    payload_size_kb INT,",
            "    http_status INT,",
            "    is_offline_buffered BOOLEAN",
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

    /* ─── DDL : sink ClickHouse — frictions détectées ─── */
    private static String clickhouseFrictionSinkDdl() {
        return String.join("\n",
            "CREATE TABLE IF NOT EXISTS clickhouse_friction_sink (",
            "    window_start TIMESTAMP(3),",
            "    window_end TIMESTAMP(3),",
            "    session_id STRING,",
            "    country STRING,",
            "    network_type STRING,",
            "    operator STRING,",
            "    page_url STRING,",
            "    element_id STRING,",
            "    friction_type STRING,",
            "    occurrence_count BIGINT,",
            "    avg_load_time_ms FLOAT",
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
            + "event_id, session_id, user_id, "
            + "TO_TIMESTAMP(REPLACE(REPLACE(timestamp_client, 'T', ' '), 'Z', '')) AS timestamp_client, "
            + "TO_TIMESTAMP(REPLACE(REPLACE(timestamp_server, 'T', ' '), 'Z', '')) AS timestamp_server, "
            + "platform, device_tier, network_type, operator, country, "
            + "event_type, page_url, element_id, load_time_ms, payload_size_kb, "
            + "http_status, is_offline_buffered "
            + "FROM kafka_ux_source";
        String rawInsert = ENABLE_RAW_SINK
            ? "INSERT INTO clickhouse_raw_sink " + rawSelect + ";"
            : "-- raw sink désactivé (FLINK_ENABLE_RAW_SINK=false)";

        return String.join("\n",
            "EXECUTE STATEMENT SET",
            "BEGIN",
            rawInsert,
            "",
            "-- Règle 1 : Rage Clicks (≥ 4 clics sur un même élément, même session, fenêtre 10s)",
            "INSERT INTO clickhouse_friction_sink",
            "SELECT",
            "    TUMBLE_START(proc_time, INTERVAL '10' SECOND) AS window_start,",
            "    TUMBLE_END(proc_time, INTERVAL '10' SECOND)   AS window_end,",
            "    session_id, country, network_type, operator,",
            "    page_url, element_id,",
            "    'RAGE_CLICK' AS friction_type,",
            "    COUNT(*) AS occurrence_count,",
            "    CAST(AVG(load_time_ms) AS FLOAT) AS avg_load_time_ms",
            "FROM kafka_ux_source",
            "WHERE event_type = 'click' AND element_id IS NOT NULL",
            "GROUP BY",
            "    TUMBLE(proc_time, INTERVAL '10' SECOND),",
            "    session_id, country, network_type, operator, page_url, element_id",
            "HAVING COUNT(*) >= 4;",
            "",
            "-- Règle 2 : Latence critique ou erreur HTTP",
            "INSERT INTO clickhouse_friction_sink",
            "SELECT",
            "    TUMBLE_START(proc_time, INTERVAL '10' SECOND) AS window_start,",
            "    TUMBLE_END(proc_time, INTERVAL '10' SECOND)   AS window_end,",
            "    session_id, country, network_type, operator,",
            "    page_url, element_id,",
            "    'CRITICAL_LATENCY_OR_ERROR' AS friction_type,",
            "    COUNT(*) AS occurrence_count,",
            "    CAST(AVG(load_time_ms) AS FLOAT) AS avg_load_time_ms",
            "FROM kafka_ux_source",
            "WHERE load_time_ms > 5000 OR http_status >= 400",
            "GROUP BY",
            "    TUMBLE(proc_time, INTERVAL '10' SECOND),",
            "    session_id, country, network_type, operator, page_url, element_id;",
            "END");
    }

    public static void main(String[] args) throws Exception {
        LOG.info("🚀 Démarrage de UxFrictionJob (temps de traitement)");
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
        LOG.info("📋 Déclaration de la source Kafka...");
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