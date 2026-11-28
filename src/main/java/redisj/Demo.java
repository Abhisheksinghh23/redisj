package redisj;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;

/** Browser demo entry point: runs one command line through redisj's real RESP parser and command engine (Db), no sockets. */
public final class Demo {
    private static Db db = new Db();

    public static void reset() { db = new Db(); }

    /** Executes an inline command (e.g. "SET a 1") and returns the raw RESP reply, as a Redis server would send it. */
    public static String run(String line) {
        try {
            byte[] in = (line.trim() + "\r\n").getBytes(StandardCharsets.ISO_8859_1);
            Resp.Parsed p = Resp.parse(in, 0, in.length);
            if (p == null || p.args == null || p.args.isEmpty()) return "";
            List<String> args = p.args;
            if (args.get(0).equalsIgnoreCase("QUIT")) return "+OK\r\n";
            ByteArrayOutputStream o = new ByteArrayOutputStream();
            db.execute(args, o);
            return new String(o.toByteArray(), StandardCharsets.ISO_8859_1);
        } catch (Resp.ProtocolException e) {
            return "-ERR Protocol error: " + e.getMessage() + "\r\n";
        }
    }

    public static String size() { return Long.toString(db.size()); }
}
