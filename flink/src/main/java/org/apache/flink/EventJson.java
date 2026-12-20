package com.demo.flink;

import java.util.HashMap;
import java.util.Map;

/**
 * Lecteur JSON minimal pour un objet PLAT (valeurs : texte, nombre, true/false, null), le seul format du topic.
 * Volontairement sans bibliothèque : aucune dépendance de plus dans le jar, comportement strict.
 * Tout message mal formé ou incomplet lève IllegalArgumentException : le job échoue plutôt que d'inventer des valeurs.
 */
public final class EventJson {
    private final String s;
    private int i;

    private EventJson(String s) { this.s = s; }

    public static RawEvent parse(String json) {
        Map<String, Object> fields = new EventJson(json).readObject();
        RawEvent e = new RawEvent();
        e.sourceRow = requiredLong(fields, "source_row");
        e.tsMs = requiredLong(fields, "event_ts_ms");
        e.eventType = requiredString(fields, "event_type");
        e.productId = requiredLong(fields, "product_id");
        e.categoryId = optionalLong(fields, "category_id");
        e.price = optionalDouble(fields, "price");
        e.userSession = requiredString(fields, "user_session");
        return e;
    }

    private static Object field(Map<String, Object> f, String name) {
        if (!f.containsKey(name)) throw new IllegalArgumentException("champ absent : " + name);
        return f.get(name);
    }
    private static long requiredLong(Map<String, Object> f, String name) {
        Object v = field(f, name);
        if (!(v instanceof Long)) throw new IllegalArgumentException("entier attendu pour " + name + " : " + v);
        return (Long) v;
    }
    private static Long optionalLong(Map<String, Object> f, String name) {
        Object v = field(f, name);
        if (v == null) return null;
        if (!(v instanceof Long)) throw new IllegalArgumentException("entier attendu pour " + name + " : " + v);
        return (Long) v;
    }
    private static Double optionalDouble(Map<String, Object> f, String name) {
        Object v = field(f, name);
        if (v == null) return null;
        if (v instanceof Long) return ((Long) v).doubleValue();
        if (v instanceof Double) return (Double) v;
        throw new IllegalArgumentException("nombre attendu pour " + name + " : " + v);
    }
    private static String requiredString(Map<String, Object> f, String name) {
        Object v = field(f, name);
        if (!(v instanceof String) || ((String) v).isEmpty()) throw new IllegalArgumentException("texte non vide attendu pour " + name);
        return (String) v;
    }

    private Map<String, Object> readObject() {
        Map<String, Object> out = new HashMap<String, Object>();
        skipSpaces();
        expect('{');
        skipSpaces();
        if (peek() == '}') { i++; return finish(out); }
        while (true) {
            skipSpaces();
            String key = readString();
            skipSpaces();
            expect(':');
            skipSpaces();
            out.put(key, readValue());
            skipSpaces();
            char c = next();
            if (c == '}') return finish(out);
            if (c != ',') throw error("',' ou '}' attendu");
        }
    }

    private Map<String, Object> finish(Map<String, Object> out) {
        skipSpaces();
        if (i != s.length()) throw error("texte après l'objet");
        return out;
    }

    private Object readValue() {
        char c = peek();
        if (c == '"') return readString();
        if (s.startsWith("null", i)) { i += 4; return null; }
        if (s.startsWith("true", i)) { i += 4; return Boolean.TRUE; }
        if (s.startsWith("false", i)) { i += 5; return Boolean.FALSE; }
        if (c == '-' || (c >= '0' && c <= '9')) return readNumber();
        throw error("valeur inattendue");
    }

    private Object readNumber() {
        int start = i;
        boolean integer = true;
        if (peek() == '-') i++;
        while (i < s.length()) {
            char c = s.charAt(i);
            if (c >= '0' && c <= '9') { i++; }
            else if (c == '.' || c == 'e' || c == 'E' || c == '+' || c == '-') { integer = false; i++; }
            else break;
        }
        String token = s.substring(start, i);
        try {
            return integer ? (Object) Long.valueOf(Long.parseLong(token)) : (Object) Double.valueOf(Double.parseDouble(token));
        } catch (NumberFormatException ex) {
            throw error("nombre illisible : " + token);
        }
    }

    private String readString() {
        expect('"');
        StringBuilder b = new StringBuilder();
        while (true) {
            if (i >= s.length()) throw error("texte non terminé");
            char c = s.charAt(i++);
            if (c == '"') return b.toString();
            if (c != '\\') { b.append(c); continue; }
            if (i >= s.length()) throw error("échappement incomplet");
            char e = s.charAt(i++);
            switch (e) {
                case '"': b.append('"'); break;
                case '\\': b.append('\\'); break;
                case '/': b.append('/'); break;
                case 'b': b.append('\b'); break;
                case 'f': b.append('\f'); break;
                case 'n': b.append('\n'); break;
                case 'r': b.append('\r'); break;
                case 't': b.append('\t'); break;
                case 'u':
                    if (i + 4 > s.length()) throw error("\\u incomplet");
                    try { b.append((char) Integer.parseInt(s.substring(i, i + 4), 16)); }
                    catch (NumberFormatException ex) { throw error("\\u illisible"); }
                    i += 4;
                    break;
                default: throw error("échappement inconnu \\" + e);
            }
        }
    }

    private void skipSpaces() { while (i < s.length() && Character.isWhitespace(s.charAt(i))) i++; }
    private char peek() { if (i >= s.length()) throw error("fin inattendue"); return s.charAt(i); }
    private char next() { char c = peek(); i++; return c; }
    private void expect(char c) { if (next() != c) throw error("'" + c + "' attendu"); }
    private IllegalArgumentException error(String why) {
        String extract = s.length() > 120 ? s.substring(0, 120) + "..." : s;
        return new IllegalArgumentException("JSON invalide (" + why + ", position " + i + ") : " + extract);
    }
}
