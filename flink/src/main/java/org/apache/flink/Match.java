package com.demo.flink;

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;

/**
 * Une détection : mêmes champs que pattern_matches_*.parquet du moteur Python
 * (case_id -> user_session, item_id -> product_id). Classe POJO Flink.
 */
public class Match {
    private static final DateTimeFormatter TIME = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS").withZone(ZoneOffset.UTC);

    public String patternId;
    public String patternType;
    public String userSession;
    public Long productId;          // null pour les motifs au niveau de la session
    public long firstTs, lastTs;    // millisecondes UTC
    public String eventSequence;
    public long eventCount;
    public double timeDifferenceS;
    public Double thresholdUsed;
    public Long categoryId;
    public Double price;
    public Boolean untilObserved;
    public long firstSourceRow, lastSourceRow;

    public Match() { }

    /** Ligne JSONEachRow pour ClickHouse (heures en texte UTC, sans ambiguïté de fuseau). */
    public String toJson(String runId) {
        StringBuilder b = new StringBuilder(320);
        b.append("{\"pattern_id\":"); str(b, patternId);
        b.append(",\"pattern_type\":"); str(b, patternType);
        b.append(",\"user_session\":"); str(b, userSession);
        b.append(",\"product_id\":").append(productId == null ? "null" : productId.toString());
        b.append(",\"first_event_time\":"); str(b, TIME.format(Instant.ofEpochMilli(firstTs)));
        b.append(",\"last_event_time\":"); str(b, TIME.format(Instant.ofEpochMilli(lastTs)));
        b.append(",\"event_sequence\":"); str(b, eventSequence);
        b.append(",\"event_count\":").append(eventCount);
        b.append(",\"time_difference_s\":").append(timeDifferenceS);
        b.append(",\"threshold_used\":").append(thresholdUsed == null ? "null" : thresholdUsed.toString());
        b.append(",\"category_id\":").append(categoryId == null ? "null" : categoryId.toString());
        b.append(",\"price\":").append(price == null ? "null" : price.toString());
        b.append(",\"until_observed\":").append(untilObserved == null ? "null" : untilObserved.toString());
        b.append(",\"first_source_row\":").append(firstSourceRow);
        b.append(",\"last_source_row\":").append(lastSourceRow);
        b.append(",\"run_id\":"); str(b, runId);
        return b.append('}').toString();
    }

    private static void str(StringBuilder b, String v) {
        b.append('"');
        for (int k = 0; k < v.length(); k++) {
            char c = v.charAt(k);
            switch (c) {
                case '"': b.append("\\\""); break;
                case '\\': b.append("\\\\"); break;
                case '\n': b.append("\\n"); break;
                case '\r': b.append("\\r"); break;
                case '\t': b.append("\\t"); break;
                default:
                    if (c < 0x20) b.append(String.format("\\u%04x", (int) c)); else b.append(c);
            }
        }
        b.append('"');
    }
}
