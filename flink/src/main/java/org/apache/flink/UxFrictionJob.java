package org.apache.flink;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.TableResult;

/**
 * UxFrictionJob — job Flink de détection des frictions UX.
 * <p>
 * Pipeline : Kafka (topic {@code ux-events})  →  Flink (Table API/SQL)  →  ClickHouse.
 * <p>
 * Le job lit les événements UX produits par le producer Python, les (éventuellement)
 * persiste en brut dans ClickHouse, puis détecte deux règles de frictions sur des
 * fenêtres tumblantes de 10 secondes :
 *   1. Rage Clicks : ≥ 4 clics sur un même élément dans une session et une fenêtre
 *   2. Latence critique ou erreur HTTP : load_time_ms > 5000 ou http_status ≥ 400
 * <p>
 * Toute la configuration est externalisée via variables d'environnement (valeurs par
 * défaut adaptées à l'exécution dans Docker sur le réseau {@code shared_network_local}).
 *
 * <h3>Variables d'environnement</h3>
 * <table>
 *   <tr><th>Variable</th><th>Défaut</th><th>Rôle</th></tr>
 *   <tr><td>{@code KAFKA_BOOTSTRAP_SERVERS}</td><td>{@code kafka:9092}</td><td>Broker Kafka (interne Docker)</td></tr>
 *   <tr><td>{@code KAFKA_TOPIC_UX}</td><td>{@code ux-events}</td><td>Topic source lu par Flink</td></tr>
 *   <tr><td>{@code KAFKA_GROUP_ID}</td><td>{@code flink-ux-analyzer}</td><td>Groupe consommateur Kafka</td></tr>
 *   <tr><td>{@code CLICKHOUSE_JDBC_URL}</td><td>{@code jdbc:clickhouse://clickhouse:8123/ux_analytics}</td><td>JDBC ClickHouse</td></tr>
 *   <tr><td>{@code CLICKHOUSE_USER}</td><td>{@code default}</td><td>Utilisateur ClickHouse</td></tr>
 *   <tr><td>{@code CLICKHOUSE_PASSWORD}</td><td>(vide)</td><td>Mot de passe ClickHouse</td></tr>
 *   <tr><td>{@code FLINK_PARALLELISM}</td><td>{@code 2}</td><td>Parallélisme du job</td></tr>
 *   <tr><td>{@code FLINK_CHECKPOINT_INTERVAL}</td><td>{@code 30s}</td><td>Intervalle de checkpoint (EXACTLY_ONCE)</td></tr>
 *   <tr><td>{@code FLINK_ENABLE_RAW_SINK}</td><td>{@code true}</td><td>Écriture des événements bruts vers ClickHouse</td></tr>
 * </table>
 *
 * <h3>Build &amp; exécution</h3>
 * <pre>
 *   cd flink
 *   mvn clean package
 *   # Soumettre sur le cluster Flink (jobmanager:8082) :
 *   ./bin/flink run -c org.apache.flink.UxFrictionJob target/flink-1.0-SNAPSHOT.jar
 * </pre>
 */
public class UxFrictionJob {

    private static final Logger LOG = LoggerFactory.getLogger(UxFrictionJob.class);

    /* ─── Configuration (env, valeurs par défaut pour Docker) ─── */
    private static final String KAFKA_BOOTSTRAP = env("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092");
    private static final String KAFKA_TOPIC = env("KAFKA_TOPIC_UX", "ux-events");
    private static final String KAFKA_GROUP = env("KAFKA_GROUP_ID", "flink-ux-analyzer");
    private static final String CH_JDBC_URL = env("CLICKHOUSE_JDBC_URL", "jdbc:clickhouse://clickhouse:8123/ux_analytics");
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
            "    -- Heure d'événement pour le traitement en temps d'événement (event time)",
            "    event_time AS TO_TIMESTAMP(REPLACE(REPLACE(timestamp_client, 'T', ' '), 'Z', '')),",
            "    -- Watermark : tolère jusqu'à 5 min de retard (coupures réseau 2G/3G simulées)",
            "    WATERMARK FOR event_time AS event_time - INTERVAL '5' MINUTE",
            ") WITH (",
            "    'connector' = 'kafka',",
            "    'topic' = '" + KAFKA_TOPIC + "',",
            "    'properties.bootstrap.servers' = '" + KAFKA_BOOTSTRAP + "',",
            "    'properties.group.id' = '" + KAFKA_GROUP + "',",
            "    'scan.startup.mode' = 'earliest-offset',",
            "    'format' = 'json',",
            "    'json.fail-on-missing-field' = 'false',",
            "    'json.ignore-parse-errors' = 'false'",
            ")");
    }

    /* ─── DDL : sink JDBC ClickHouse — événements bruts ─── */
    private static String clickhouseRawSinkDdl() {
        return String.join("\n",
            "CREATE TABLE IF NOT EXISTS clickhouse_raw_sink (",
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
            "    is_offline_buffered BOOLEAN",
            ") WITH (",
            "    'connector' = 'clickhouse',",
            "    'url' = '" + CH_JDBC_URL + "',",
            "    'database-name' = 'ux_analytics',",
            "    'table-name' = 'raw_events',",
            "    'driver' = 'com.clickhouse.jdbc.ClickHouseDriver',",
            "    'username' = '" + CH_USER + "',",
            "    'password' = '" + CH_PASSWORD + "',",
            "    'sink.batch-size' = '500',",
            "    'sink.flush-interval' = '1000',",
            "    'sink.max-retries' = '3'",
            ")");
    }

    /* ─── DDL : sink JDBC ClickHouse — frictions détectées ─── */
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
            "    'driver' = 'com.clickhouse.jdbc.ClickHouseDriver',",
            "    'username' = '" + CH_USER + "',",
            "    'password' = '" + CH_PASSWORD + "',",
            "    'sink.batch-size' = '500',",
            "    'sink.flush-interval' = '1000',",
            "    'sink.max-retries' = '3'",
            ")");
    }

    /* ─── DML : une seule déclaration STATEMENT SET (lecture Kafka partagée) ─── */
    private static String jobDml() {
        String rawSelect = "SELECT " + String.join(", ", RAW_COLUMNS) + " FROM kafka_ux_source";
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
            "    TUMBLE_START(event_time, INTERVAL '10' SECOND) AS window_start,",
            "    TUMBLE_END(event_time, INTERVAL '10' SECOND)   AS window_end,",
            "    session_id, country, network_type, operator,",
            "    page_url, element_id,",
            "    'RAGE_CLICK' AS friction_type,",
            "    COUNT(*) AS occurrence_count,",
            "    CAST(AVG(load_time_ms) AS FLOAT) AS avg_load_time_ms",
            "FROM kafka_ux_source",
            "WHERE event_type = 'click' AND element_id IS NOT NULL",
            "GROUP BY",
            "    TUMBLE(event_time, INTERVAL '10' SECOND),",
            "    session_id, country, network_type, operator, page_url, element_id",
            "HAVING COUNT(*) >= 4;",
            "",
            "-- Règle 2 : Latence critique ou erreur HTTP",
            "INSERT INTO clickhouse_friction_sink",
            "SELECT",
            "    TUMBLE_START(event_time, INTERVAL '10' SECOND) AS window_start,",
            "    TUMBLE_END(event_time, INTERVAL '10' SECOND)   AS window_end,",
            "    session_id, country, network_type, operator,",
            "    page_url, element_id,",
            "    'CRITICAL_LATENCY_OR_ERROR' AS friction_type,",
            "    COUNT(*) AS occurrence_count,",
            "    CAST(AVG(load_time_ms) AS FLOAT) AS avg_load_time_ms",
            "FROM kafka_ux_source",
            "WHERE load_time_ms > 5000 OR http_status >= 400",
            "GROUP BY",
            "    TUMBLE(event_time, INTERVAL '10' SECOND),",
            "    session_id, country, network_type, operator, page_url, element_id;",
            "END");
    }

    public static void main(String[] args) throws Exception {
        LOG.info("🚀 Démarrage de UxFrictionJob");
        LOG.info("   Kafka bootstrap   = {}", KAFKA_BOOTSTRAP);
        LOG.info("   Kafka topic       = {}", KAFKA_TOPIC);
        LOG.info("   Kafka group.id    = {}", KAFKA_GROUP);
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

        // Checkpoints : indispensables pour un sink JDBC fiable en streaming (EXACTLY_ONCE)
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
