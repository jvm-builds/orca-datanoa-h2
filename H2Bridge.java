// JDBC bridge between the Datanoa H2 adapter (Node) and an H2 database.
// Protocol: one JSON object per line. The first line on stdin is
//   {"op":"open","url":...,"user":...,"password":...}
// and every later line is {"id":n,"op":...}. Each request gets one reply line
//   {"id":n,"ok":true,"result":...}  or  {"id":n,"ok":false,"error":{"message","code","sqlState"}}.
// Two JDBC connections: "main" (user SQL, edits, transactions) and "meta" (catalog and paging
// outside a transaction), each served in order by its own thread. "cancel" is handled at once.
// Run from source: java -cp h2.jar H2Bridge.java   (Java 11+)

import java.io.BufferedReader;
import java.io.FileDescriptor;
import java.io.FileOutputStream;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.io.Reader;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.sql.Array;
import java.sql.Blob;
import java.sql.Clob;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Savepoint;
import java.sql.Statement;
import java.sql.Types;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class H2Bridge {
    static final int CLOB_LIMIT = 64 * 1024;
    static final int HEX_LIMIT = 64;
    static final long MAX_SAFE = 9007199254740991L;

    static PrintStream out;
    static Connection main;
    static Connection meta;
    static final ExecutorService mainExec = Executors.newSingleThreadExecutor(daemon("h2-main"));
    static final ExecutorService metaExec = Executors.newSingleThreadExecutor(daemon("h2-meta"));
    static final Map<String, Statement> running = new ConcurrentHashMap<>();
    static final Map<String, Boolean> cancelled = new ConcurrentHashMap<>();

    public static void main(String[] args) throws Exception {
        out = new PrintStream(new FileOutputStream(FileDescriptor.out), true, "UTF-8");
        BufferedReader in = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
        String first = in.readLine();
        if (first == null) return;
        try {
            Map<String, Object> open = Json.obj(Json.parse(first));
            Properties props = new Properties();
            props.setProperty("user", str(open.get("user"), ""));
            props.setProperty("password", str(open.get("password"), ""));
            String url = str(open.get("url"), "");
            if (!url.startsWith("jdbc:h2:")) throw new SQLException("Not an H2 JDBC URL (expected jdbc:h2:...)", "08001");
            Class.forName("org.h2.Driver");
            main = DriverManager.getConnection(url, props);
            meta = DriverManager.getConnection(url, props);
            Map<String, Object> ready = new LinkedHashMap<>();
            ready.put("ready", true);
            ready.put("version", main.getMetaData().getDatabaseProductVersion());
            ready.put("schema", main.getSchema());
            send(ready);
        } catch (Throwable t) {
            Map<String, Object> fail = new LinkedHashMap<>();
            fail.put("ready", false);
            fail.put("error", errorOf(t));
            send(fail);
            System.exit(1);
        }

        String line;
        while ((line = in.readLine()) != null) {
            if (line.isBlank()) continue;
            final Map<String, Object> req;
            try {
                req = Json.obj(Json.parse(line));
            } catch (Throwable t) {
                System.err.println("bad request: " + t.getMessage());
                continue;
            }
            Object id = req.get("id");
            String op = str(req.get("op"), "");
            if (op.equals("cancel")) {
                reply(id, () -> cancel(str(req.get("queryId"), "")));
                continue;
            }
            if (op.equals("close")) break;
            boolean onMeta = "meta".equals(req.get("conn"));
            (onMeta ? metaExec : mainExec).submit(() -> reply(id, () -> handle(op, req, onMeta ? meta : main)));
        }
        // Finish what was asked before closing; a request still running after 5 s is abandoned.
        mainExec.shutdown();
        metaExec.shutdown();
        mainExec.awaitTermination(5, java.util.concurrent.TimeUnit.SECONDS);
        metaExec.awaitTermination(5, java.util.concurrent.TimeUnit.SECONDS);
        closeQuietly();
        System.exit(0);
    }

    interface Work { Object run() throws Exception; }

    static void reply(Object id, Work work) {
        Map<String, Object> res = new LinkedHashMap<>();
        res.put("id", id);
        try {
            Object result = work.run();
            res.put("ok", true);
            res.put("result", result);
        } catch (Throwable t) {
            res.put("ok", false);
            res.put("error", errorOf(t));
        }
        send(res);
    }

    static Object handle(String op, Map<String, Object> req, Connection conn) throws Exception {
        switch (op) {
            case "query": return query(conn, req);
            case "batch": return batch(conn, req);
            case "begin": conn.setAutoCommit(false); return txState(conn);
            case "commit": conn.commit(); conn.setAutoCommit(true); return txState(conn);
            case "rollback": conn.rollback(); conn.setAutoCommit(true); return txState(conn);
            case "state": return txState(conn);
            case "ping": try (Statement s = conn.createStatement()) { s.execute("SELECT 1"); } return true;
            default: throw new IllegalArgumentException("Unknown op: " + op);
        }
    }

    static Map<String, Object> txState(Connection conn) throws SQLException {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("autoCommit", conn.getAutoCommit());
        return m;
    }

    static Object cancel(String queryId) throws SQLException {
        cancelled.put(queryId, true);
        Statement s = running.get(queryId);
        if (s != null) s.cancel();
        return s != null;
    }

    /** One statement, optionally with parameters. Reads at most maxRows rows. */
    static Object query(Connection conn, Map<String, Object> req) throws Exception {
        String sql = str(req.get("sql"), "");
        List<Object> params = Json.arr(req.get("params"));
        int maxRows = num(req.get("maxRows"), 1000);
        int timeoutMs = num(req.get("timeoutMs"), 0);
        String queryId = req.get("queryId") == null ? null : String.valueOf(req.get("queryId"));
        boolean asObjects = Boolean.TRUE.equals(req.get("objects"));

        long started = System.nanoTime();
        Statement st = params.isEmpty() ? conn.createStatement() : conn.prepareStatement(sql);
        try {
            if (queryId != null) {
                running.put(queryId, st);
                if (cancelled.remove(queryId) != null) throw new SQLException("Query cancelled", "57014");
            }
            if (timeoutMs > 0) st.setQueryTimeout(Math.max(1, (timeoutMs + 999) / 1000));
            if (maxRows > 0) st.setMaxRows(maxRows + 1);
            boolean hasRs;
            if (st instanceof PreparedStatement) {
                PreparedStatement ps = (PreparedStatement) st;
                for (int i = 0; i < params.size(); i++) bind(ps, i + 1, params.get(i));
                hasRs = ps.execute();
            } else {
                hasRs = st.execute(sql);
            }
            Map<String, Object> res = new LinkedHashMap<>();
            if (hasRs) {
                try (ResultSet rs = st.getResultSet()) {
                    readResult(rs, maxRows, asObjects, res);
                }
                res.put("isSelect", true);
            } else {
                res.put("isSelect", false);
                res.put("affectedRows", Math.max(0, st.getUpdateCount()));
            }
            res.put("executionTimeMs", (System.nanoTime() - started) / 1_000_000);
            res.put("autoCommit", conn.getAutoCommit());
            return res;
        } catch (SQLException e) {
            if (queryId != null && (cancelled.containsKey(queryId) || "57014".equals(e.getSQLState()))) {
                throw new SQLException("Query cancelled", "57014", e);
            }
            throw e;
        } finally {
            if (queryId != null) {
                running.remove(queryId);
                cancelled.remove(queryId);
            }
            st.close();
        }
    }

    static void readResult(ResultSet rs, int maxRows, boolean asObjects, Map<String, Object> res) throws Exception {
        ResultSetMetaData md = rs.getMetaData();
        int n = md.getColumnCount();
        List<Object> columns = new ArrayList<>();
        String[] names = new String[n];
        for (int i = 1; i <= n; i++) {
            Map<String, Object> c = new LinkedHashMap<>();
            names[i - 1] = md.getColumnLabel(i);
            c.put("name", names[i - 1]);
            c.put("type", md.getColumnTypeName(i));
            columns.add(c);
        }
        List<Object> rows = new ArrayList<>();
        boolean truncated = false;
        while (rs.next()) {
            if (maxRows > 0 && rows.size() >= maxRows) { truncated = true; break; }
            if (asObjects) {
                Map<String, Object> row = new LinkedHashMap<>();
                for (int i = 1; i <= n; i++) row.put(names[i - 1], value(rs, i, md.getColumnType(i), md.getColumnTypeName(i)));
                rows.add(row);
            } else {
                List<Object> row = new ArrayList<>(n);
                for (int i = 1; i <= n; i++) row.add(value(rs, i, md.getColumnType(i), md.getColumnTypeName(i)));
                rows.add(row);
            }
        }
        res.put("columns", columns);
        res.put("rows", rows);
        res.put("truncated", truncated);
    }

    /**
     * Statements run as one unit: inside a savepoint when a transaction is open, otherwise in a
     * transaction of their own. A statement marked expectRows that touches no row is a conflict.
     */
    static Object batch(Connection conn, Map<String, Object> req) throws Exception {
        List<Object> stmts = Json.arr(req.get("statements"));
        boolean ownTx = conn.getAutoCommit();
        Savepoint sp = null;
        if (ownTx) conn.setAutoCommit(false);
        else sp = conn.setSavepoint();
        List<Object> counts = new ArrayList<>();
        try {
            for (int i = 0; i < stmts.size(); i++) {
                Map<String, Object> s = Json.obj(stmts.get(i));
                try (PreparedStatement ps = conn.prepareStatement(str(s.get("sql"), ""))) {
                    List<Object> params = Json.arr(s.get("params"));
                    for (int p = 0; p < params.size(); p++) bind(ps, p + 1, params.get(p));
                    int count = ps.executeUpdate();
                    if (Boolean.TRUE.equals(s.get("expectRows")) && count == 0) {
                        SQLException e = new SQLException(
                            "Record was modified or deleted by another session (optimistic lock conflict)", "40001");
                        throw new CodedException(e, "conflict", i);
                    }
                    counts.add(count);
                }
            }
            if (ownTx) conn.commit();
            else conn.releaseSavepoint(sp);
        } catch (Exception e) {
            try {
                if (ownTx) conn.rollback();
                else conn.rollback(sp);
            } catch (SQLException ignored) {
            }
            throw e;
        } finally {
            if (ownTx) conn.setAutoCommit(true);
        }
        Map<String, Object> res = new LinkedHashMap<>();
        res.put("counts", counts);
        return res;
    }

    static class CodedException extends Exception {
        final String code;
        final int index;
        CodedException(SQLException cause, String code, int index) {
            super(cause.getMessage(), cause);
            this.code = code;
            this.index = index;
        }
    }

    static void bind(PreparedStatement ps, int i, Object v) throws SQLException {
        if (v == null) ps.setNull(i, Types.NULL);
        else if (v instanceof Boolean) ps.setBoolean(i, (Boolean) v);
        else if (v instanceof Long) ps.setLong(i, (Long) v);
        else if (v instanceof BigDecimal) ps.setBigDecimal(i, (BigDecimal) v);
        else if (v instanceof Double) ps.setDouble(i, (Double) v);
        else if (v instanceof String) ps.setString(i, (String) v);
        else if (v instanceof Map && ((Map<?, ?>) v).get("$hex") instanceof String) {
            ps.setBytes(i, unhex((String) ((Map<?, ?>) v).get("$hex")));
        } else ps.setString(i, Json.write(v));
    }

    static byte[] unhex(String raw) throws SQLException {
        String h = raw.trim();
        if (h.startsWith("0x") || h.startsWith("0X")) h = h.substring(2);
        if (h.length() % 2 != 0 || !h.matches("[0-9a-fA-F]*")) {
            throw new SQLException("Binary values are edited as hex (e.g. 0a0b): " + raw, "22018");
        }
        byte[] b = new byte[h.length() / 2];
        for (int k = 0; k < b.length; k++) b[k] = (byte) Integer.parseInt(h.substring(2 * k, 2 * k + 2), 16);
        return b;
    }

    static Object value(ResultSet rs, int i, int type, String typeName) throws Exception {
        Object v = rs.getObject(i);
        if (v == null) return null;
        String tn = typeName == null ? "" : typeName.toUpperCase();
        if (tn.equals("JSON")) return rs.getString(i);
        switch (type) {
            case Types.DATE: return rs.getObject(i, LocalDate.class).toString();
            case Types.TIME: return rs.getObject(i, LocalTime.class).toString();
            case Types.TIMESTAMP: return rs.getObject(i, LocalDateTime.class).toString();
            case Types.TIME_WITH_TIMEZONE: return rs.getObject(i, OffsetTime.class).toString();
            case Types.TIMESTAMP_WITH_TIMEZONE: return rs.getObject(i, OffsetDateTime.class).toString();
            default: break;
        }
        return convert(v);
    }

    static Object convert(Object v) throws Exception {
        if (v == null) return null;
        if (v instanceof Boolean || v instanceof String) return v;
        if (v instanceof Integer || v instanceof Short || v instanceof Byte) return ((Number) v).longValue();
        if (v instanceof Long) {
            long l = (Long) v;
            return Math.abs(l) <= MAX_SAFE ? (Object) l : Long.toString(l);
        }
        if (v instanceof BigInteger) {
            BigInteger b = (BigInteger) v;
            return b.abs().compareTo(BigInteger.valueOf(MAX_SAFE)) <= 0 ? (Object) b.longValue() : b.toString();
        }
        if (v instanceof BigDecimal) {
            BigDecimal d = (BigDecimal) v;
            return d.precision() <= 15 ? (Object) d : d.toPlainString();
        }
        if (v instanceof Double || v instanceof Float) {
            double d = ((Number) v).doubleValue();
            return Double.isFinite(d) ? (Object) d : Double.toString(d);
        }
        if (v instanceof UUID) return v.toString();
        if (v instanceof byte[]) {
            byte[] b = (byte[]) v;
            return b.length <= HEX_LIMIT ? hex(b) : "[BLOB " + b.length + " B]";
        }
        if (v instanceof Blob) return "[BLOB " + ((Blob) v).length() + " B]";
        if (v instanceof Clob) {
            Clob c = (Clob) v;
            long len = c.length();
            return c.getSubString(1, (int) Math.min(len, CLOB_LIMIT));
        }
        if (v instanceof Array) {
            Object[] items = (Object[]) ((Array) v).getArray();
            List<Object> list = new ArrayList<>(items.length);
            for (Object o : items) list.add(convert(o));
            return list;
        }
        if (v instanceof Object[]) {
            List<Object> list = new ArrayList<>();
            for (Object o : (Object[]) v) list.add(convert(o));
            return list;
        }
        if (v instanceof java.sql.Timestamp) return ((java.sql.Timestamp) v).toLocalDateTime().toString();
        if (v instanceof java.sql.Date) return ((java.sql.Date) v).toLocalDate().toString();
        if (v instanceof java.sql.Time) return ((java.sql.Time) v).toLocalTime().toString();
        return v.toString();
    }

    static String hex(byte[] b) {
        StringBuilder sb = new StringBuilder(b.length * 2);
        for (byte x : b) sb.append(String.format("%02x", x));
        return sb.toString();
    }

    static Map<String, Object> errorOf(Throwable t) {
        Map<String, Object> e = new LinkedHashMap<>();
        Throwable root = t;
        String code = null;
        if (t instanceof CodedException) {
            code = ((CodedException) t).code;
            e.put("statementIndex", ((CodedException) t).index);
            root = t.getCause();
        }
        String msg = root.getMessage() == null ? root.toString() : root.getMessage();
        e.put("message", msg);
        if (root instanceof SQLException) {
            SQLException s = (SQLException) root;
            if (s.getSQLState() != null) e.put("sqlState", s.getSQLState());
            e.put("errorCode", s.getErrorCode());
            if (code == null && "57014".equals(s.getSQLState())) code = "cancelled";
        }
        e.put("code", code == null ? "H2_ERROR" : code);
        return e;
    }

    static synchronized void send(Object o) {
        out.println(Json.write(o));
        out.flush();
    }

    static void closeQuietly() {
        for (Connection c : new Connection[] { main, meta }) {
            try {
                if (c != null) c.close();
            } catch (SQLException ignored) {
            }
        }
    }

    static String str(Object o, String dflt) { return o == null ? dflt : String.valueOf(o); }

    static int num(Object o, int dflt) {
        if (o instanceof Number) return ((Number) o).intValue();
        return dflt;
    }

    static java.util.concurrent.ThreadFactory daemon(String name) {
        return r -> {
            Thread t = new Thread(r, name);
            t.setDaemon(true);
            return t;
        };
    }

    /** Minimal JSON: objects, arrays, strings, numbers (Long, BigDecimal or Double), booleans, null. */
    static final class Json {
        private final String s;
        private int p;

        private Json(String s) { this.s = s; }

        static Object parse(String text) {
            Json j = new Json(text);
            j.ws();
            Object v = j.value();
            j.ws();
            if (j.p != j.s.length()) throw new IllegalArgumentException("Trailing JSON at " + j.p);
            return v;
        }

        @SuppressWarnings("unchecked")
        static Map<String, Object> obj(Object o) {
            if (o instanceof Map) return (Map<String, Object>) o;
            throw new IllegalArgumentException("Expected a JSON object");
        }

        @SuppressWarnings("unchecked")
        static List<Object> arr(Object o) {
            if (o == null) return new ArrayList<>();
            if (o instanceof List) return (List<Object>) o;
            throw new IllegalArgumentException("Expected a JSON array");
        }

        private void ws() {
            while (p < s.length() && Character.isWhitespace(s.charAt(p))) p++;
        }

        private Object value() {
            if (p >= s.length()) throw new IllegalArgumentException("Unexpected end of JSON");
            char c = s.charAt(p);
            if (c == '{') {
                p++;
                Map<String, Object> m = new LinkedHashMap<>();
                ws();
                if (s.charAt(p) == '}') { p++; return m; }
                while (true) {
                    ws();
                    String k = string();
                    ws();
                    expect(':');
                    ws();
                    m.put(k, value());
                    ws();
                    if (s.charAt(p) == ',') { p++; continue; }
                    expect('}');
                    return m;
                }
            }
            if (c == '[') {
                p++;
                List<Object> l = new ArrayList<>();
                ws();
                if (s.charAt(p) == ']') { p++; return l; }
                while (true) {
                    ws();
                    l.add(value());
                    ws();
                    if (s.charAt(p) == ',') { p++; continue; }
                    expect(']');
                    return l;
                }
            }
            if (c == '"') return string();
            if (s.startsWith("true", p)) { p += 4; return Boolean.TRUE; }
            if (s.startsWith("false", p)) { p += 5; return Boolean.FALSE; }
            if (s.startsWith("null", p)) { p += 4; return null; }
            int start = p;
            while (p < s.length() && "+-0123456789.eE".indexOf(s.charAt(p)) >= 0) p++;
            String n = s.substring(start, p);
            if (n.isEmpty()) throw new IllegalArgumentException("Bad JSON at " + start);
            if (n.indexOf('.') < 0 && n.indexOf('e') < 0 && n.indexOf('E') < 0) {
                try { return Long.parseLong(n); } catch (NumberFormatException ignored) { return new BigDecimal(n); }
            }
            return new BigDecimal(n);
        }

        private void expect(char c) {
            if (p >= s.length() || s.charAt(p) != c) throw new IllegalArgumentException("Expected '" + c + "' at " + p);
            p++;
        }

        private String string() {
            expect('"');
            StringBuilder sb = new StringBuilder();
            while (true) {
                char c = s.charAt(p++);
                if (c == '"') return sb.toString();
                if (c != '\\') { sb.append(c); continue; }
                char e = s.charAt(p++);
                switch (e) {
                    case 'n': sb.append('\n'); break;
                    case 't': sb.append('\t'); break;
                    case 'r': sb.append('\r'); break;
                    case 'b': sb.append('\b'); break;
                    case 'f': sb.append('\f'); break;
                    case 'u': sb.append((char) Integer.parseInt(s.substring(p, p + 4), 16)); p += 4; break;
                    default: sb.append(e);
                }
            }
        }

        static String write(Object o) {
            StringBuilder sb = new StringBuilder();
            write(o, sb);
            return sb.toString();
        }

        @SuppressWarnings("unchecked")
        private static void write(Object o, StringBuilder sb) {
            if (o == null) sb.append("null");
            else if (o instanceof String) quote((String) o, sb);
            else if (o instanceof Boolean) sb.append(o);
            else if (o instanceof BigDecimal) sb.append(((BigDecimal) o).toPlainString());
            else if (o instanceof Double) {
                double d = (Double) o;
                if (d == Math.rint(d) && Math.abs(d) < 1e15) sb.append((long) d);
                else sb.append(d);
            } else if (o instanceof Number) sb.append(o);
            else if (o instanceof Map) {
                sb.append('{');
                boolean first = true;
                for (Map.Entry<String, Object> en : ((Map<String, Object>) o).entrySet()) {
                    if (!first) sb.append(',');
                    first = false;
                    quote(en.getKey(), sb);
                    sb.append(':');
                    write(en.getValue(), sb);
                }
                sb.append('}');
            } else if (o instanceof List) {
                sb.append('[');
                boolean first = true;
                for (Object x : (List<Object>) o) {
                    if (!first) sb.append(',');
                    first = false;
                    write(x, sb);
                }
                sb.append(']');
            } else quote(o.toString(), sb);
        }

        private static void quote(String str, StringBuilder sb) {
            sb.append('"');
            for (int i = 0; i < str.length(); i++) {
                char c = str.charAt(i);
                switch (c) {
                    case '"': sb.append("\\\""); break;
                    case '\\': sb.append("\\\\"); break;
                    case '\n': sb.append("\\n"); break;
                    case '\r': sb.append("\\r"); break;
                    case '\t': sb.append("\\t"); break;
                    default:
                        if (c < 0x20) sb.append(String.format("\\u%04x", (int) c));
                        else sb.append(c);
                }
            }
            sb.append('"');
        }
    }
}
