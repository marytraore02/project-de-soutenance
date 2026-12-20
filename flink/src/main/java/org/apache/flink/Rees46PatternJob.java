package com.demo.flink;

import org.apache.flink.api.common.eventtime.SerializableTimestampAssigner;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.DiscardingSink;

import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.HashMap;
import java.util.Map;

/**
 * Job de détection de motifs comportementaux sur le topic rees46-events : rejeu borné de l'historique.
 * Kafka (début -> fin actuelle du topic) -> état par session -> motifs -> ClickHouse (rees46.pattern_matches).
 *
 * Ce job est NOUVEAU et indépendant de UxFrictionJob (qui n'est pas modifié).
 *
 * Arguments (tous optionnels) : --bootstrap kafka:9092  --topic rees46-events  --group flink-rees46-patterns
 *   --clickhouse-url http://clickhouse-connect-clickhouse-server:8123  --ch-user default  --ch-password ""
 *   --ch-table rees46.pattern_matches  --parallelism 2  --batch-size 5000  --run-id <texte>
 *   --min-repeat 2  --min-returns 1  --view-value view  --add-value cart  --remove-value remove_from_cart
 *   --complete-value purchase  --no-sink   (--no-sink : ne rien écrire dans ClickHouse, compteurs visibles dans l'interface Flink)
 */
public class Rees46PatternJob {

    /** Clé = session ; classe nommée plutôt que lambda pour que Flink déduise le type sans ambiguïté. */
    public static class SessionKey implements KeySelector<RawEvent, String> {
        private static final long serialVersionUID = 1L;
        @Override
        public String getKey(RawEvent event) {
            return event.userSession;
        }
    }

    public static class EventTime implements SerializableTimestampAssigner<RawEvent> {
        private static final long serialVersionUID = 1L;
        @Override
        public long extractTimestamp(RawEvent event, long recordTimestamp) {
            return event.tsMs;
        }
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> a = parse(args);
        String bootstrap = get(a, "bootstrap", env("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"));
        String topic = get(a, "topic", env("KAFKA_TOPIC_REES46", "rees46-events"));
        String group = get(a, "group", "flink-rees46-patterns");
        String chUrl = get(a, "clickhouse-url", env("CLICKHOUSE_HTTP_URL", "http://clickhouse-connect-clickhouse-server:8123"));
        String chUser = get(a, "ch-user", env("CLICKHOUSE_USER", "default"));
        String chPassword = get(a, "ch-password", env("CLICKHOUSE_PASSWORD", ""));
        String chTable = get(a, "ch-table", "rees46.pattern_matches");
        int parallelism = Integer.parseInt(get(a, "parallelism", "2"));
        int batchSize = Integer.parseInt(get(a, "batch-size", "5000"));
        String runId = get(a, "run-id", "rees46-" + DateTimeFormatter.ofPattern("yyyyMMddHHmmss").format(LocalDateTime.now(ZoneOffset.UTC)));

        PatternParams params = new PatternParams();
        params.minRepeat = Long.parseLong(get(a, "min-repeat", String.valueOf(params.minRepeat)));
        params.minReturns = Long.parseLong(get(a, "min-returns", String.valueOf(params.minReturns)));
        params.viewValue = get(a, "view-value", params.viewValue);
        params.addValue = get(a, "add-value", params.addValue);
        params.removeValue = get(a, "remove-value", params.removeValue);
        params.completeValue = get(a, "complete-value", params.completeValue);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(parallelism);

        // Source BORNÉE : lit tout le topic depuis le début jusqu'à sa fin au démarrage, puis se termine.
        // À la fin, Flink émet le filigrane final : c'est lui qui déclenche l'émission des motifs « sans issue observée ».
        KafkaSource<RawEvent> source = KafkaSource.<RawEvent>builder()
                .setBootstrapServers(bootstrap)
                .setTopics(topic)
                .setGroupId(group)
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setBounded(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new RawEventSchema())
                .build();

        DataStream<RawEvent> events = env.fromSource(
                source, WatermarkStrategy.<RawEvent>forMonotonousTimestamps().withTimestampAssigner(new EventTime()), "kafka-" + topic);

        SingleOutputStreamOperator<Match> matches = events
                .keyBy(new SessionKey())
                .process(new SessionPatternFunction(params))
                .name("session-patterns");

        if (a.containsKey("no-sink")) {
            matches.addSink(new DiscardingSink<Match>()).name("no-sink");
        } else {
            matches.addSink(new ClickHouseHttpSink(chUrl, chTable, chUser, chPassword, runId, batchSize)).name("clickhouse-" + chTable);
        }

        System.out.println("Rees46PatternJob : topic=" + topic + " bootstrap=" + bootstrap + " run_id=" + runId
                + " minRepeat=" + params.minRepeat + " minReturns=" + params.minReturns + " sink="
                + (a.containsKey("no-sink") ? "aucun" : chUrl + " " + chTable));
        env.execute("REES46 patterns " + runId);
    }

    private static Map<String, String> parse(String[] args) {
        Map<String, String> out = new HashMap<String, String>();
        for (int i = 0; i < args.length; i++) {
            if (!args[i].startsWith("--")) throw new IllegalArgumentException("argument inattendu : " + args[i]);
            String key = args[i].substring(2);
            if (key.equals("no-sink")) { out.put(key, "true"); continue; }
            if (i + 1 >= args.length) throw new IllegalArgumentException("valeur manquante pour --" + key);
            out.put(key, args[++i]);
        }
        return out;
    }

    private static String get(Map<String, String> a, String key, String fallback) {
        String v = a.get(key);
        return v == null ? fallback : v;
    }

    private static String env(String key, String fallback) {
        String v = System.getenv(key);
        return (v == null || v.trim().isEmpty()) ? fallback : v;
    }
}
