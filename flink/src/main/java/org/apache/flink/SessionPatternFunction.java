package com.demo.flink;

import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Fonction à état par session (clé = user_session). Toute la logique est dans SessionPatterns ; cette classe ne fait que :
 *  - charger/ranger l'état de la session,
 *  - enregistrer UN minuteur de temps d'événement à Long.MAX_VALUE, qui se déclenche à la fin du flux
 *    (le source Kafka est borné : à la fin il émet le filigrane final, ce qui déclenche tous les minuteurs),
 *  - émettre les détections.
 */
public class SessionPatternFunction extends KeyedProcessFunction<String, RawEvent, Match> {
    private static final long serialVersionUID = 1L;

    private final PatternParams params;
    private transient ValueState<SessionState> state;
    private transient Map<String, Counter> counters;
    private transient Counter outOfOrder;
    private transient Counter ignored;

    public SessionPatternFunction(PatternParams params) {
        this.params = params;
    }

    @Override
    public void open(Configuration parameters) {
        state = getRuntimeContext().getState(new ValueStateDescriptor<SessionState>("session-patterns", SessionState.class));
        counters = new HashMap<String, Counter>();
        for (String id : new String[] {SessionPatterns.REPEATED_VIEW, SessionPatterns.CART_WITHOUT_PURCHASE, SessionPatterns.ITEM_ALTERNATION}) {
            counters.put(id, getRuntimeContext().getMetricGroup().counter("matches_" + id));
        }
        outOfOrder = getRuntimeContext().getMetricGroup().counter("events_out_of_order");
        ignored = getRuntimeContext().getMetricGroup().counter("events_ignored_unknown_action");
    }

    @Override
    public void processElement(RawEvent event, Context ctx, Collector<Match> out) throws Exception {
        SessionState s = state.value();
        if (s == null) {
            s = new SessionState();
            ctx.timerService().registerEventTimeTimer(Long.MAX_VALUE);
        }
        long before = s.outOfOrder;
        List<Match> matches = new ArrayList<Match>(2);
        if (!SessionPatterns.onEvent(params, s, event, matches)) ignored.inc();
        outOfOrder.inc(s.outOfOrder - before);
        state.update(s);
        emit(matches, out);
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<Match> out) throws Exception {
        SessionState s = state.value();
        if (s == null) return;
        List<Match> matches = new ArrayList<Match>();
        SessionPatterns.onEnd(params, ctx.getCurrentKey(), s, matches);
        state.clear();
        emit(matches, out);
    }

    private void emit(List<Match> matches, Collector<Match> out) {
        for (Match m : matches) {
            counters.get(m.patternId).inc();
            out.collect(m);
        }
    }
}
