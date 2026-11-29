package org.apache.flink;

import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;

public class UxFrictionJob {

    // ─────────────────────────────────────────────────────────────
    // DDL Source Kafka
    // ─────────────────────────────────────────────────────────────
    private static final String KAFKA_SOURCE_DDL = String.join("\n",
        "CREATE TABLE kafka_ux_source (",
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
        "    event_time AS TO_TIMESTAMP(REPLACE(REPLACE(timestamp_client, 'T', ' '), 'Z', '')),",
        "    WATERMARK FOR event_time AS event_time - INTERVAL '5' MINUTE",
        ") WITH (",
        "    'connector' = 'kafka',",
        "    'topic' = 'ux-events',",
        "    'properties.bootstrap.servers' = 'kafka:29092',",
        "    'properties.group.id' = 'flink-ux-analyzer',",
        "    'scan.startup.mode' = 'earliest-offset',",
        "    'format' = 'json',",
        "    'json.ignore-parse-errors' = 'true'",
        ")"
    );

    // ─────────────────────────────────────────────────────────────
    // DDL Sink ClickHouse (notez le 'driver' explicite ajouté)
    // ─────────────────────────────────────────────────────────────
    private static final String CLICKHOUSE_SINK_DDL = String.join("\n",
        "CREATE TABLE clickhouse_frictions_sink (",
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
        "    'connector' = 'jdbc',",
        "    'url' = 'jdbc:clickhouse://clickhouse:8123/ux_analytics',",
        "    'table-name' = 'ux_frictions',",
        "    'driver' = 'com.clickhouse.jdbc.ClickHouseDriver',",
        "    'username' = 'default',",
        "    'password' = '',",
        "    'sink.buffer-flush.max-rows' = '1000',",
        "    'sink.buffer-flush.interval' = '2s'",
        ")"
    );

    // ─────────────────────────────────────────────────────────────
    // DML : les deux règles en un seul STATEMENT SET
    // ─────────────────────────────────────────────────────────────
    private static final String JOB_DML = String.join("\n",
        "EXECUTE STATEMENT SET",
        "BEGIN",
        // Règle 1 : Rage Clicks
        "INSERT INTO clickhouse_frictions_sink",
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
        // Règle 2 : Latence / erreurs critiques
        "INSERT INTO clickhouse_frictions_sink",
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
        "END"
    );

    public static void main(String[] args) throws Exception {
        EnvironmentSettings settings = EnvironmentSettings
                .newInstance()
                .inStreamingMode()
                .build();
        TableEnvironment tEnv = TableEnvironment.create(settings);

        // Parallélisme et nom du job (visible dans l'UI Flink)
        tEnv.getConfig().set("parallelism.default", "2");
        tEnv.getConfig().set("pipeline.name", "UX Frictions Analyzer");

        // Checkpoints : indispensable pour un sink JDBC fiable en streaming
        tEnv.getConfig().set("execution.checkpointing.interval", "30s");
        tEnv.getConfig().set("execution.checkpointing.mode", "EXACTLY_ONCE");

        // 1) Déclaration des tables
        tEnv.executeSql(KAFKA_SOURCE_DDL);
        tEnv.executeSql(CLICKHOUSE_SINK_DDL);

        // 2) Un seul job pour les deux règles (la lecture Kafka est partagée)
        tEnv.executeSql(JOB_DML).await();
    }
}