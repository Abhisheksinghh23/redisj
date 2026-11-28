package redisj;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/** Incremental RESP2 request parser (arrays of bulk strings + inline commands) and reply encoders. */
public final class Resp {
    public static final int MAX_BULK = 64 * 1024 * 1024;
    public static final int MAX_ARGS = 1_000_000;
    public static final int MAX_LINE = 64 * 1024;

    public static final class ProtocolException extends Exception {
        public ProtocolException(String m) { super(m); }
    }

    /** Result of a parse attempt. args == null means "need more bytes". */
    public static final class Parsed {
        public final List<String> args; public final int consumed;
        Parsed(List<String> a, int c) { args = a; consumed = c; }
    }

    private static final Parsed INCOMPLETE = new Parsed(null, 0);

    /** Strings are ISO-8859-1 so arbitrary bytes round-trip (binary safe). */
    public static String str(byte[] b, int off, int len) { return new String(b, off, len, StandardCharsets.ISO_8859_1); }

    /** Try to parse one command from buf[0..len). */
    public static Parsed parse(byte[] buf, int start, int len) throws ProtocolException {
        if (start >= len) return INCOMPLETE;
        if (buf[start] != '*') return parseInline(buf, start, len);
        int p = start;
        int eol = findCrlf(buf, p, len);
        if (eol < 0) { if (len - p > MAX_LINE) throw new ProtocolException("too big mbulk count string"); return INCOMPLETE; }
        int n = parseInt(buf, p + 1, eol, "invalid multibulk length");
        if (n > MAX_ARGS) throw new ProtocolException("invalid multibulk length");
        p = eol + 2;
        if (n <= 0) return new Parsed(new ArrayList<>(), p - start);
        List<String> args = new ArrayList<>(Math.min(n, 1024));
        for (int i = 0; i < n; i++) {
            if (p >= len) return INCOMPLETE;
            if (buf[p] != '$') throw new ProtocolException("expected '$', got '" + (char) (buf[p] & 0xff) + "'");
            eol = findCrlf(buf, p, len);
            if (eol < 0) { if (len - p > MAX_LINE) throw new ProtocolException("too big bulk count string"); return INCOMPLETE; }
            int bl = parseInt(buf, p + 1, eol, "invalid bulk length");
            if (bl < 0 || bl > MAX_BULK) throw new ProtocolException("invalid bulk length");
            p = eol + 2;
            if (len - p < bl + 2) return INCOMPLETE;
            if (buf[p + bl] != '\r' || buf[p + bl + 1] != '\n') throw new ProtocolException("bulk not terminated by CRLF");
            args.add(str(buf, p, bl));
            p += bl + 2;
        }
        return new Parsed(args, p - start);
    }

    private static Parsed parseInline(byte[] buf, int start, int len) throws ProtocolException {
        int nl = -1;
        for (int i = start; i < len; i++) if (buf[i] == '\n') { nl = i; break; }
        if (nl < 0) { if (len - start > MAX_LINE) throw new ProtocolException("too big inline request"); return INCOMPLETE; }
        int end = nl > start && buf[nl - 1] == '\r' ? nl - 1 : nl;
        List<String> args = new ArrayList<>();
        int i = start;
        while (i < end) {
            while (i < end && (buf[i] == ' ' || buf[i] == '\t')) i++;
            int s = i;
            while (i < end && buf[i] != ' ' && buf[i] != '\t') i++;
            if (i > s) args.add(str(buf, s, i - s));
        }
        return new Parsed(args, nl + 1 - start);
    }

    private static int findCrlf(byte[] b, int from, int len) {
        for (int i = from; i + 1 < len; i++) if (b[i] == '\r' && b[i + 1] == '\n') return i;
        return -1;
    }

    private static int parseInt(byte[] b, int s, int e, String err) throws ProtocolException {
        if (s >= e || e - s > 11) throw new ProtocolException(err);
        long v = 0; boolean neg = false; int i = s;
        if (b[i] == '-') { neg = true; i++; if (i >= e) throw new ProtocolException(err); }
        for (; i < e; i++) {
            if (b[i] < '0' || b[i] > '9') throw new ProtocolException(err);
            v = v * 10 + (b[i] - '0');
        }
        v = neg ? -v : v;
        if (v > Integer.MAX_VALUE || v < Integer.MIN_VALUE) throw new ProtocolException(err);
        return (int) v;
    }

    // ---------- encoders ----------
    public static void simple(ByteArrayOutputStream o, String s) { o.write('+'); w(o, s); crlf(o); }
    public static void error(ByteArrayOutputStream o, String s) { o.write('-'); w(o, s); crlf(o); }
    public static void integer(ByteArrayOutputStream o, long n) { o.write(':'); w(o, Long.toString(n)); crlf(o); }
    public static void bulk(ByteArrayOutputStream o, String s) {
        if (s == null) { w(o, "$-1\r\n"); return; }
        o.write('$'); w(o, Integer.toString(s.length())); crlf(o); w(o, s); crlf(o);
    }
    public static void arrayHeader(ByteArrayOutputStream o, int n) { o.write('*'); w(o, Integer.toString(n)); crlf(o); }
    public static void nullArray(ByteArrayOutputStream o) { w(o, "*-1\r\n"); }
    private static void w(ByteArrayOutputStream o, String s) { byte[] b = s.getBytes(StandardCharsets.ISO_8859_1); o.write(b, 0, b.length); }
    private static void crlf(ByteArrayOutputStream o) { o.write('\r'); o.write('\n'); }

    /** Encode a command as a RESP array (used by the AOF). */
    public static void command(ByteArrayOutputStream o, List<String> args) {
        arrayHeader(o, args.size());
        for (String a : args) bulk(o, a);
    }
}
