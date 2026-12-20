package com.demo.flink;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;

/**
 * Écrit les détections dans ClickHouse par l'interface HTTP (INSERT ... FORMAT JSONEachRow), par lots.
 * Pas de pilote JDBC : seul java.net est utilisé, donc rien à ajouter dans /opt/flink/lib.
 *
 * Garanties : au moins une fois. Le job est un rejeu borné : après un échec, relancer avec un nouveau run_id
 * (chaque ligne porte son run_id, ce qui permet de supprimer ou d'ignorer un run incomplet).
 */
public class ClickHouseHttpSink extends RichSinkFunction<Match> {
    private static final long serialVersionUID = 1L;
    private static final int MAX_ATTEMPTS = 3;

    private final String baseUrl;
    private final String table;
    private final String user;
    private final String password;
    private final String runId;
    private final int batchSize;

    private transient StringBuilder buffer;
    private transient int buffered;
    private transient long written;

    public ClickHouseHttpSink(String baseUrl, String table, String user, String password, String runId, int batchSize) {
        this.baseUrl = baseUrl.endsWith("/") ? baseUrl.substring(0, baseUrl.length() - 1) : baseUrl;
        this.table = table;
        this.user = user;
        this.password = password;
        this.runId = runId;
        this.batchSize = batchSize;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        buffer = new StringBuilder(1 << 20);
        buffered = 0;
        // Échec immédiat si ClickHouse est injoignable, plutôt qu'à la première écriture
        HttpURLConnection ping = connect(baseUrl + "/ping", "GET");
        int code = ping.getResponseCode();
        ping.disconnect();
        if (code != 200) throw new IOException("ClickHouse ne répond pas sur " + baseUrl + "/ping (HTTP " + code + ")");
    }

    @Override
    public void invoke(Match match, Context context) throws Exception {
        buffer.append(match.toJson(runId)).append('\n');
        buffered++;
        if (buffered >= batchSize) flush();
    }

    /** Fin de flux : écrit le dernier lot. */
    public void finish() throws Exception {
        flush();
    }

    @Override
    public void close() throws Exception {
        flush();
    }

    private void flush() throws IOException {
        if (buffered == 0) return;
        byte[] body = buffer.toString().getBytes(StandardCharsets.UTF_8);
        String query = "INSERT INTO " + table + " FORMAT JSONEachRow";
        String url = baseUrl + "/?query=" + URLEncoder.encode(query, "UTF-8") + "&date_time_input_format=best_effort";
        IOException last = null;
        for (int attempt = 1; attempt <= MAX_ATTEMPTS; attempt++) {
            try {
                post(url, body);
                written += buffered;
                buffer.setLength(0);
                buffered = 0;
                return;
            } catch (IOException e) {
                last = e;
                try { Thread.sleep(500L * attempt); } catch (InterruptedException ie) { Thread.currentThread().interrupt(); break; }
            }
        }
        throw new IOException("Écriture ClickHouse impossible après " + MAX_ATTEMPTS + " essais (" + buffered + " lignes, "
                + written + " déjà écrites) : " + (last == null ? "?" : last.getMessage()), last);
    }

    private void post(String url, byte[] body) throws IOException {
        HttpURLConnection c = connect(url, "POST");
        c.setDoOutput(true);
        c.setFixedLengthStreamingMode(body.length);
        c.setRequestProperty("Content-Type", "text/plain; charset=UTF-8");
        OutputStream out = c.getOutputStream();
        try { out.write(body); } finally { out.close(); }
        int code = c.getResponseCode();
        if (code != 200) {
            String message = read(c.getErrorStream());
            c.disconnect();
            throw new IOException("ClickHouse HTTP " + code + " : " + (message.length() > 500 ? message.substring(0, 500) : message));
        }
        read(c.getInputStream());
        c.disconnect();
    }

    private HttpURLConnection connect(String url, String method) throws IOException {
        HttpURLConnection c = (HttpURLConnection) new URL(url).openConnection();
        c.setRequestMethod(method);
        c.setConnectTimeout(10_000);
        c.setReadTimeout(120_000);
        c.setRequestProperty("X-ClickHouse-User", user);
        if (password != null && !password.isEmpty()) c.setRequestProperty("X-ClickHouse-Key", password);
        return c;
    }

    private static String read(InputStream in) throws IOException {
        if (in == null) return "";
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        byte[] chunk = new byte[4096];
        int n;
        try { while ((n = in.read(chunk)) > 0) bytes.write(chunk, 0, n); } finally { in.close(); }
        return new String(bytes.toByteArray(), StandardCharsets.UTF_8);
    }
}
