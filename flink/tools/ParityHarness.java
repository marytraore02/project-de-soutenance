import com.demo.flink.EventJson;
import com.demo.flink.Match;
import com.demo.flink.PatternParams;
import com.demo.flink.RawEvent;
import com.demo.flink.SessionPatterns;
import com.demo.flink.SessionState;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Banc de parité (hors Flink) : rejoue un fichier de messages JSON, un par ligne, dans l'ordre du fichier,
 * en tenant l'état de chaque session comme le fait la clé Flink, puis écrit les détections au format JSONEachRow
 * exactement comme le puits ClickHouse. Utilisé par python/tests/test_flink_parity.py.
 *
 * Usage : java ParityHarness messages.ndjson matches.ndjson [minRepeat] [minReturns]
 */
public class ParityHarness {
    public static void main(String[] args) throws IOException {
        if (args.length < 2) { System.err.println("usage : ParityHarness messages.ndjson matches.ndjson [minRepeat] [minReturns]"); System.exit(2); }
        PatternParams params = new PatternParams();
        if (args.length > 2) params.minRepeat = Long.parseLong(args[2]);
        if (args.length > 3) params.minReturns = Long.parseLong(args[3]);

        Map<String, SessionState> sessions = new LinkedHashMap<String, SessionState>();
        List<Match> matches = new ArrayList<Match>();
        long read = 0, ignored = 0;
        try (BufferedReader in = Files.newBufferedReader(Paths.get(args[0]), StandardCharsets.UTF_8)) {
            String line;
            while ((line = in.readLine()) != null) {
                if (line.isEmpty()) continue;
                RawEvent e = EventJson.parse(line);
                read++;
                SessionState s = sessions.get(e.userSession);
                if (s == null) { s = new SessionState(); sessions.put(e.userSession, s); }
                if (!SessionPatterns.onEvent(params, s, e, matches)) ignored++;
            }
        }
        long outOfOrder = 0;
        for (Map.Entry<String, SessionState> entry : sessions.entrySet()) {
            outOfOrder += entry.getValue().outOfOrder;
            SessionPatterns.onEnd(params, entry.getKey(), entry.getValue(), matches);
        }
        try (BufferedWriter out = Files.newBufferedWriter(Paths.get(args[1]), StandardCharsets.UTF_8)) {
            for (Match m : matches) { out.write(m.toJson("parity-test")); out.newLine(); }
        }
        System.err.println("events=" + read + " ignored=" + ignored + " sessions=" + sessions.size()
                + " matches=" + matches.size() + " out_of_order=" + outOfOrder);
    }
}
