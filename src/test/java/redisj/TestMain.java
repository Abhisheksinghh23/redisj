package redisj;

import java.io.*;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

/** Dependency-free test runner. Exit code 1 on any failure. */
public class TestMain {
    static int passed, failed;
    interface T { void run() throws Exception; }
    static void test(String name, T t) {
        try { t.run(); passed++; System.out.println("PASS " + name); }
        catch (Throwable e) { failed++; System.out.println("FAIL " + name + ": " + e); e.printStackTrace(System.out); }
    }
    static void eq(Object exp, Object act) { if (!Objects.equals(exp, act)) throw new AssertionError("expected <" + exp + "> got <" + act + ">"); }
    static void check(boolean b, String m) { if (!b) throw new AssertionError(m); }

    /** Minimal blocking RESP client. Replies: String (simple/bulk), Long, null, Err, List. */
    static final class Err { final String m; Err(String m) { this.m = m; } public String toString() { return "ERR(" + m + ")"; } public boolean equals(Object o) { return o instanceof Err e && e.m.equals(m); } public int hashCode() { return m.hashCode(); } }
    static final class Cli implements AutoCloseable {
        final Socket s; final InputStream in; final OutputStream out;
        Cli(int port) throws IOException { s = new Socket("127.0.0.1", port); s.setTcpNoDelay(true); s.setSoTimeout(10000); in = new BufferedInputStream(s.getInputStream(), 65536); out = new BufferedOutputStream(s.getOutputStream(), 65536); }
        void send(String... a) throws IOException { ByteArrayOutputStream b = new ByteArrayOutputStream(); Resp.command(b, Arrays.asList(a)); out.write(b.toByteArray()); out.flush(); }
        Object cmd(String... a) throws IOException { send(a); return read(); }
        String line() throws IOException { StringBuilder sb = new StringBuilder(); int c; while ((c = in.read()) != '\r') { if (c < 0) throw new EOFException(); sb.append((char) c); } in.read(); return sb.toString(); }
        Object read() throws IOException {
            int t = in.read(); if (t < 0) throw new EOFException();
            switch (t) {
                case '+': return line();
                case '-': return new Err(line());
                case ':': return Long.parseLong(line());
                case '$': { int n = Integer.parseInt(line()); if (n < 0) return null; byte[] b = in.readNBytes(n); in.read(); in.read(); return new String(b, StandardCharsets.ISO_8859_1); }
                case '*': { int n = Integer.parseInt(line()); if (n < 0) return null; List<Object> l = new ArrayList<>(); for (int i = 0; i < n; i++) l.add(read()); return l; }
                default: throw new IOException("bad type " + (char) t);
            }
        }
        public void close() throws IOException { s.close(); }
    }

    public static void main(String[] args) throws Exception {
        parserTests(); globTests(); commandTests(); expiryTests(); concurrencyTests(); aofTests(); robustnessTests(); regressionTests(); hardeningTests();
        System.out.println("\n" + passed + " passed, " + failed + " failed");
        System.exit(failed == 0 ? 0 : 1);
    }

    static void parserTests() {
        test("parser: array command", () -> { byte[] b = "*2\r\n$3\r\nGET\r\n$1\r\nk\r\n".getBytes(); var p = Resp.parse(b, 0, b.length); eq(List.of("GET", "k"), p.args); eq(b.length, p.consumed); });
        test("parser: every split point of a command is 'incomplete' until the end", () -> {
            byte[] b = "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$5\r\nhello\r\n".getBytes();
            for (int i = 0; i < b.length; i++) check(Resp.parse(b, 0, i).args == null, "split " + i);
            eq(List.of("SET", "k", "hello"), Resp.parse(b, 0, b.length).args);
        });
        test("parser: inline command", () -> { byte[] b = "PING  hi\r\n".getBytes(); eq(List.of("PING", "hi"), Resp.parse(b, 0, b.length).args); });
        test("parser: binary-safe bulk containing CRLF and NUL", () -> { byte[] b = "*1\r\n$4\r\n\r\n\0x\r\n".getBytes(StandardCharsets.ISO_8859_1); eq(4, Resp.parse(b, 0, b.length).args.get(0).length()); });
        test("parser: rejects bad lengths and missing terminators", () -> {
            for (String bad : new String[]{"*abc\r\n", "*1\r\n$-5\r\n", "*1\r\n$99999999999\r\n", "*1\r\n:5\r\n", "*1\r\n$1\r\nabXX", "*2000000\r\n"}) {
                try { Resp.parse(bad.getBytes(), 0, bad.length()); throw new AssertionError("accepted: " + bad); } catch (Resp.ProtocolException ok) {}
            }
        });
        test("parser: fuzz 200k random inputs never throw anything but ProtocolException", () -> {
            Random r = new Random(42); String alpha = "*$:+-\r\n0123456789abc ";
            for (int i = 0; i < 200_000; i++) {
                byte[] b = new byte[r.nextInt(40)]; for (int j = 0; j < b.length; j++) b[j] = r.nextInt(4) == 0 ? (byte) r.nextInt(256) : (byte) alpha.charAt(r.nextInt(alpha.length()));
                try { Resp.parse(b, 0, b.length); } catch (Resp.ProtocolException ok) {}
            }
        });
    }

    static void globTests() {
        test("glob", () -> {
            check(Glob.match("*", "anything"), "star"); check(Glob.match("h?llo", "hello"), "?"); check(Glob.match("h[ae]llo", "hallo"), "[ae]");
            check(!Glob.match("h[^e]llo", "hello"), "[^e]"); check(Glob.match("h[a-b]llo", "hbllo"), "range"); check(Glob.match("user:*:name", "user:42:name"), "mid star");
            check(!Glob.match("user:*:name", "user:42:nam"), "no match"); check(Glob.match("a\\*b", "a*b"), "escape"); check(Glob.match("", ""), "empty");
            check(!Glob.match("a*a*a*a*a*a*a*a*b", "a".repeat(5000)), "pathological pattern finishes");
        });
    }

    static Server mem() throws IOException { return new Server(0, null, null).start(); }

    static void commandTests() {
        test("strings, counters, errors", () -> { try (Server s = mem(); Cli c = new Cli(s.port)) {
            eq("PONG", c.cmd("PING")); eq("hi", c.cmd("PING", "hi")); eq("OK", c.cmd("SET", "a", "1")); eq("1", c.cmd("GET", "a"));
            eq(2L, c.cmd("INCR", "a")); eq(7L, c.cmd("INCRBY", "a", "5")); eq(6L, c.cmd("DECR", "a")); eq(8L, c.cmd("APPEND", "s", "abcdefgh")); eq(8L, c.cmd("STRLEN", "s"));
            eq(null, c.cmd("GET", "missing")); eq(new Err("ERR value is not an integer or out of range"), c.cmd("INCR", "s"));
            c.cmd("SET", "big", "9223372036854775807"); eq(new Err("ERR increment or decrement would overflow"), c.cmd("INCR", "big"));
            eq(null, c.cmd("SET", "a", "x", "NX")); eq("OK", c.cmd("SET", "n", "x", "NX")); eq(null, c.cmd("SET", "zz", "x", "XX"));
            eq(new Err("ERR syntax error"), c.cmd("SET", "a", "b", "NX", "XX"));
            eq(new Err("ERR wrong number of arguments for 'get' command"), c.cmd("GET"));
            check(c.cmd("NOPE").toString().startsWith("ERR(ERR unknown command"), "unknown");
            eq("OK", c.cmd("MSET", "m1", "a", "m2", "b")); eq(Arrays.asList("a", "b", null), c.cmd("MGET", "m1", "m2", "m3"));
            eq(2L, c.cmd("DEL", "m1", "m2", "m3")); eq(0L, c.cmd("EXISTS", "m1")); eq("string", c.cmd("TYPE", "s")); eq("none", c.cmd("TYPE", "zzz"));
            String bin = "a\r\n\0\u00ff\u0001b"; c.cmd("SET", "bin", bin); eq(bin, c.cmd("GET", "bin"));
        } });
        test("lists, hashes, sets, WRONGTYPE", () -> { try (Server s = mem(); Cli c = new Cli(s.port)) {
            eq(2L, c.cmd("RPUSH", "l", "a", "b")); eq(3L, c.cmd("LPUSH", "l", "z")); eq(Arrays.asList("z", "a", "b"), c.cmd("LRANGE", "l", "0", "-1"));
            eq(Arrays.asList("a", "b"), c.cmd("LRANGE", "l", "-2", "-1")); eq("a", c.cmd("LINDEX", "l", "1")); eq("z", c.cmd("LPOP", "l")); eq("b", c.cmd("RPOP", "l"));
            eq("a", c.cmd("LPOP", "l")); eq(null, c.cmd("LPOP", "l")); eq("none", c.cmd("TYPE", "l"));
            eq(2L, c.cmd("HSET", "h", "f1", "v1", "f2", "v2")); eq("v1", c.cmd("HGET", "h", "f1")); eq(1L, c.cmd("HDEL", "h", "f1")); eq(1L, c.cmd("HLEN", "h"));
            eq(Arrays.asList("f2", "v2"), c.cmd("HGETALL", "h"));
            eq(2L, c.cmd("SADD", "s", "x", "y", "x")); eq(2L, c.cmd("SCARD", "s")); eq(1L, c.cmd("SISMEMBER", "s", "x")); eq(1L, c.cmd("SREM", "s", "x"));
            eq(new Err("WRONGTYPE Operation against a key holding the wrong kind of value"), c.cmd("GET", "h"));
            eq(new Err("WRONGTYPE Operation against a key holding the wrong kind of value"), c.cmd("LPUSH", "s", "a"));
            c.cmd("SET", "key1", "1"); c.cmd("SET", "key2", "1"); c.cmd("SET", "other", "1");
            eq(new HashSet<>(Arrays.asList("key1", "key2")), new HashSet<>((List<?>) c.cmd("KEYS", "key*")));
            eq("OK", c.cmd("FLUSHALL")); eq(0L, c.cmd("DBSIZE"));
        } });
        test("pipelining: 50k commands in one write, replies in order", () -> { try (Server s = mem(); Cli c = new Cli(s.port)) {
            ByteArrayOutputStream b = new ByteArrayOutputStream(); int n = 50_000;
            for (int i = 0; i < n; i++) Resp.command(b, List.of("INCR", "ctr"));
            Thread w = new Thread(() -> { try { c.out.write(b.toByteArray()); c.out.flush(); } catch (IOException e) { throw new UncheckedIOException(e); } }); w.start();
            for (int i = 1; i <= n; i++) eq((long) i, c.read());
            w.join();
        } });
    }

    static void expiryTests() {
        test("expiry: lazy + active, TTL/PTTL/PERSIST, SET EX/PX, overwrite clears TTL", () -> { try (Server s = mem(); Cli c = new Cli(s.port)) {
            c.cmd("SET", "k", "v", "PX", "150"); long p = (Long) c.cmd("PTTL", "k"); check(p > 0 && p <= 150, "pttl " + p);
            eq(null, waitFor(() -> c.cmd("GET", "k"), null, 2000)); eq(-2L, c.cmd("TTL", "k"));
            c.cmd("SET", "k2", "v"); eq(-1L, c.cmd("TTL", "k2")); eq(1L, c.cmd("EXPIRE", "k2", "100")); long t = (Long) c.cmd("TTL", "k2"); check(t >= 99 && t <= 100, "ttl " + t);
            eq(1L, c.cmd("PERSIST", "k2")); eq(-1L, c.cmd("TTL", "k2")); c.cmd("EXPIRE", "k2", "100"); c.cmd("SET", "k2", "new"); eq(-1L, c.cmd("TTL", "k2"));
            eq(0L, c.cmd("EXPIRE", "nokey", "5")); eq(1L, c.cmd("EXPIRE", "k2", "-1")); eq(null, c.cmd("GET", "k2"));
            eq(new Err("ERR invalid expire time in 'set' command"), c.cmd("SET", "x", "y", "EX", "0"));
            // active expiry: never read these keys; DBSIZE-independent check via INFO keys count
            for (int i = 0; i < 1000; i++) c.send("SET", "e" + i, "v", "PX", "100"); for (int i = 0; i < 1000; i++) c.read();
            Thread.sleep(400); check(s.db().expiredKeys >= 1000, "active expiry removed keys without access: " + s.db().expiredKeys);
        } });
    }

    static void regressionTests() {
        test("regression: emptying a list/hash/set drops its TTL so a recreated key has none (found by differential fuzz)", () -> { try (Server s = mem(); Cli c = new Cli(s.port)) {
            c.cmd("RPUSH", "l", "a"); c.cmd("EXPIRE", "l", "100"); c.cmd("LPOP", "l"); c.cmd("RPUSH", "l", "b"); eq(-1L, c.cmd("TTL", "l"));
            c.cmd("HSET", "h", "f", "v"); c.cmd("EXPIRE", "h", "100"); c.cmd("HDEL", "h", "f"); c.cmd("HSET", "h", "f", "v"); eq(-1L, c.cmd("TTL", "h"));
            c.cmd("SADD", "s", "m"); c.cmd("EXPIRE", "s", "100"); c.cmd("SREM", "s", "m"); c.cmd("SADD", "s", "m"); eq(-1L, c.cmd("TTL", "s"));
        } });
        test("regression: non-canonical integers rejected like Redis (007, -0, +5, ' 1')", () -> { try (Server s = mem(); Cli c = new Cli(s.port)) {
            c.cmd("SET", "a", "007"); for (String bad : new String[]{"007", "-0", "+5", " 1", "1 ", "", "-"}) { c.cmd("SET", "n", bad); eq(new Err("ERR value is not an integer or out of range"), c.cmd("INCR", "n")); }
            eq(1L, c.cmd("INCRBY", "fresh", "1")); eq(new Err("ERR value is not an integer or out of range"), c.cmd("INCRBY", "fresh", "01"));
        } });
    }

    static byte[] raw(Server s, byte[] req, boolean expectClose) throws Exception {
        try (Socket k = new Socket("127.0.0.1", s.port)) {
            k.setSoTimeout(5000); k.getOutputStream().write(req); k.getOutputStream().flush();
            ByteArrayOutputStream r = new ByteArrayOutputStream(); byte[] b = new byte[4096];
            try { int n; while ((n = k.getInputStream().read(b)) > 0) { r.write(b, 0, n); if (!expectClose) break; } } catch (java.net.SocketTimeoutException e) { if (expectClose) throw new AssertionError("connection not closed"); }
            return r.toByteArray();
        }
    }
    static String rs(byte[] b) { return new String(b, StandardCharsets.ISO_8859_1); }
    static Path aofWith(String content) throws IOException { Path f = Files.createTempFile("redisj", ".aof"); Files.write(f, content.getBytes(StandardCharsets.ISO_8859_1)); return f; }
    static String cmdText(String... a) { ByteArrayOutputStream b = new ByteArrayOutputStream(); Resp.command(b, Arrays.asList(a)); return rs(b.toByteArray()); }

    static void hardeningTests() {
        test("bind: listens on loopback only; a non-loopback local address is refused", () -> { try (Server s = mem()) {
            boolean tried = false;
            for (var ni : Collections.list(java.net.NetworkInterface.getNetworkInterfaces())) for (var ia : Collections.list(ni.getInetAddresses()))
                if (!ia.isLoopbackAddress() && ia instanceof java.net.Inet4Address) { tried = true;
                    try (Socket k = new Socket()) { k.connect(new java.net.InetSocketAddress(ia, s.port), 1000); throw new AssertionError("reachable on " + ia); } catch (java.net.ConnectException ok) {} }
            System.out.println("   (non-loopback addresses probed: " + tried + ")");
            try (Cli c = new Cli(s.port)) { eq("PONG", c.cmd("PING")); }
        } });
        test("limits: oversized bulk, huge arg count, endless inline line, bad framing all get an error and a closed connection", () -> { try (Server s = mem()) {
            String[] bad = {"*1\r\n$67108865\r\n", "*1000001\r\n", "*1\r\n$-2\r\n", "*1\r\n$3\r\nabcde\r\n", "*x\r\n", "a".repeat(70_000)};
            for (String b : bad) { String r = rs(raw(s, b.getBytes(StandardCharsets.ISO_8859_1), true)); check(r.startsWith("-ERR Protocol error"), "no protocol error for " + b.substring(0, Math.min(20, b.length())) + " got " + r); }
            try (Cli c = new Cli(s.port)) { eq("PONG", c.cmd("PING")); }
        } });
        test("limits: exactly 64MB bulk accepted, 64MB+1 refused", () -> { try (Server s = mem(); Cli c = new Cli(s.port)) {
            eq("OK", c.cmd("SET", "k", "x".repeat(Resp.MAX_BULK))); eq((long) Resp.MAX_BULK, c.cmd("STRLEN", "k"));
        } });
        test("AOF: mid-file corruption is NOT treated as a torn tail: startup refused, file byte-identical", () -> {
            String good = cmdText("SET", "a", "1") + cmdText("SET", "b", "2");
            for (String bad : new String[]{"*3\r\n$3\r\nSET\r\n$1\r\nc\r\nXX\r\n", "GARBAGE\r\n", "*2\r\n$4\r\nNOPE\r\n$1\r\nx\r\n", "*2\r\n$3\r\nSET\r\n$1\r\nk\r\n"}) {
                Path f = aofWith(good + bad + cmdText("SET", "after", "1")); byte[] before = Files.readAllBytes(f);
                try { new Server(0, f, Aof.Fsync.NO); throw new AssertionError("started on corrupt AOF: " + bad); }
                catch (IOException e) { check(e.getMessage().contains("Refusing to start"), e.getMessage()); }
                check(Arrays.equals(before, Files.readAllBytes(f)), "file modified");
            }
        });
        test("AOF: incomplete final record of every length is a torn tail: truncated, earlier data kept", () -> {
            String good = cmdText("SET", "a", "1"), full = cmdText("SET", "bbbb", "value");
            for (int cut = 1; cut < full.length(); cut++) {
                Path f = aofWith(good + full.substring(0, cut));
                try (Server s = new Server(0, f, Aof.Fsync.NO).start(); Cli c = new Cli(s.port)) { eq("1", c.cmd("GET", "a")); eq(null, c.cmd("GET", "bbbb")); eq((long) (cut), (long) s.aof().truncatedBytes); }
                eq(good, rs(Files.readAllBytes(f)));
            }
        });
        test("AOF rewrite atomicity: stale/partial .rewrite file from a crash is ignored and overwritten; live file intact", () -> {
            Path f = Files.createTempFile("redisj", ".aof"); Files.delete(f); Path tmp = f.resolveSibling(f.getFileName() + ".rewrite");
            try (Server s = new Server(0, f, Aof.Fsync.ALWAYS).start(); Cli c = new Cli(s.port)) { c.cmd("SET", "a", "1"); c.cmd("SET", "b", "2"); }
            Files.write(tmp, "*3\r\n$3\r\nSET\r\n$1\r\nzzz-partial-garbage".getBytes());
            try (Server s = new Server(0, f, Aof.Fsync.ALWAYS).start(); Cli c = new Cli(s.port)) {
                eq("1", c.cmd("GET", "a")); eq(null, c.cmd("GET", "zzz")); c.cmd("BGREWRITEAOF"); check(!Files.exists(tmp), "tmp renamed away"); c.cmd("SET", "c", "3");
            }
            try (Server s = new Server(0, f, Aof.Fsync.ALWAYS).start(); Cli c = new Cli(s.port)) { eq("1", c.cmd("GET", "a")); eq("2", c.cmd("GET", "b")); eq("3", c.cmd("GET", "c")); }
        });
        test("AOF write failure: server stops serving instead of acknowledging non-durable writes", () -> {
            Path f = Files.createTempFile("redisj", ".aof"); Files.delete(f);
            Server s = new Server(0, f, Aof.Fsync.ALWAYS).start();
            try (Cli c = new Cli(s.port)) { eq("OK", c.cmd("SET", "a", "1")); }
            java.lang.reflect.Field fld = Aof.class.getDeclaredField("ch"); fld.setAccessible(true); ((java.nio.channels.FileChannel) fld.get(s.aof())).close(); // simulate I/O failure
            try (Cli c = new Cli(s.port)) { c.send("SET", "b", "2"); try { Object r = c.read(); throw new AssertionError("got ack " + r); } catch (IOException ok) {} }
            check(s.failure != null, "failure recorded");
        });
        test("robustness: 150k random commands with hostile args never crash the server or leave it corrupted", () -> { try (Server s = mem(); Cli c = new Cli(s.port)) {
            Random r = new Random(7); String[] names = {"SET","GET","INCRBY","DECRBY","LRANGE","LINDEX","LPUSH","RPOP","HSET","HDEL","SADD","SREM","EXPIRE","PEXPIREAT","TTL","KEYS","MSET","MGET","APPEND","DEL","TYPE","SETNX","PERSIST","HGETALL","SMEMBERS","FLUSHALL","SELECT","ECHO","NOSUCH"};
            String[] atoms = {"", "0", "-1", "9223372036854775807", "-9223372036854775808", "99999999999999999999", "abc", "k1", "k2", "*", "[", "\\", "NX", "EX", "PX", "PXAT", "x".repeat(200), "\r\n", "\0"};
            for (int i = 0; i < 150_000; i++) { String[] a = new String[1 + r.nextInt(6)]; a[0] = names[r.nextInt(names.length)]; for (int j = 1; j < a.length; j++) a[j] = atoms[r.nextInt(atoms.length)]; c.send(a); if (i % 500 == 499) for (int j = 0; j < 500; j++) c.read(); }
            for (int j = 0; j < 150_000 % 500; j++) c.read();
            eq("PONG", c.cmd("PING")); check(s.failure == null, "loop alive");
        } });
    }

    static Object waitFor(Callable<Object> f, Object want, long ms) throws Exception {
        long end = System.currentTimeMillis() + ms; Object v;
        do { v = f.call(); if (Objects.equals(v, want)) return v; Thread.sleep(20); } while (System.currentTimeMillis() < end);
        return v;
    }

    static void concurrencyTests() {
        test("concurrency: 64 clients x 2000 INCR on one key == exactly 128000 (atomic)", () -> { try (Server s = mem()) {
            int clients = 64, per = 2000; ExecutorService ex = Executors.newFixedThreadPool(clients); List<Future<?>> fs = new ArrayList<>();
            for (int i = 0; i < clients; i++) fs.add(ex.submit(() -> { try (Cli c = new Cli(s.port)) { for (int j = 0; j < per; j++) c.send("INCR", "shared"); for (int j = 0; j < per; j++) c.read(); } return null; }));
            for (Future<?> f : fs) f.get(60, TimeUnit.SECONDS); ex.shutdown();
            try (Cli c = new Cli(s.port)) { eq("128000", c.cmd("GET", "shared")); }
        } });
        test("concurrency: per-client lists stay ordered while 32 clients interleave", () -> { try (Server s = mem()) {
            int clients = 32, per = 500; ExecutorService ex = Executors.newFixedThreadPool(clients); List<Future<?>> fs = new ArrayList<>();
            for (int i = 0; i < clients; i++) { final int id = i; fs.add(ex.submit(() -> { try (Cli c = new Cli(s.port)) { for (int j = 0; j < per; j++) c.cmd("RPUSH", "list:" + id, Integer.toString(j)); } return null; })); }
            for (Future<?> f : fs) f.get(60, TimeUnit.SECONDS); ex.shutdown();
            try (Cli c = new Cli(s.port)) { for (int i = 0; i < clients; i++) { List<?> l = (List<?>) c.cmd("LRANGE", "list:" + i, "0", "-1"); eq(per, l.size()); for (int j = 0; j < per; j++) eq(Integer.toString(j), l.get(j)); } }
        } });
        test("concurrency: 1000 idle connections + traffic still served", () -> { try (Server s = mem()) {
            List<Cli> idle = new ArrayList<>(); for (int i = 0; i < 1000; i++) idle.add(new Cli(s.port));
            try (Cli c = new Cli(s.port)) { eq("OK", c.cmd("SET", "a", "b")); } for (Cli c : idle) c.close();
        } });
    }

    static void aofTests() {
        test("AOF: data, lists, hashes, sets, TTL survive restart", () -> {
            Path f = Files.createTempFile("redisj", ".aof"); Files.delete(f);
            try (Server s = new Server(0, f, Aof.Fsync.ALWAYS).start(); Cli c = new Cli(s.port)) {
                c.cmd("SET", "a", "1"); c.cmd("INCR", "a"); c.cmd("RPUSH", "l", "x", "y"); c.cmd("LPOP", "l"); c.cmd("HSET", "h", "f", "v"); c.cmd("SADD", "s", "m");
                c.cmd("SET", "t", "v", "EX", "1000"); c.cmd("SET", "gone", "x"); c.cmd("DEL", "gone"); c.cmd("SET", "short", "x", "PX", "100");
                Thread.sleep(300); c.cmd("GET", "short");
            }
            try (Server s = new Server(0, f, Aof.Fsync.ALWAYS).start(); Cli c = new Cli(s.port)) {
                eq("2", c.cmd("GET", "a")); eq(Arrays.asList("y"), c.cmd("LRANGE", "l", "0", "-1")); eq("v", c.cmd("HGET", "h", "f")); eq(1L, c.cmd("SISMEMBER", "s", "m"));
                long ttl = (Long) c.cmd("TTL", "t"); check(ttl > 990 && ttl <= 1000, "ttl kept (absolute time) " + ttl); eq(null, c.cmd("GET", "gone")); eq(null, c.cmd("GET", "short"));
            }
        });
        test("AOF fsync=always: record is on disk before the reply arrives", () -> {
            Path f = Files.createTempFile("redisj", ".aof"); Files.delete(f);
            try (Server s = new Server(0, f, Aof.Fsync.ALWAYS).start(); Cli c = new Cli(s.port)) {
                for (int i = 0; i < 200; i++) { c.cmd("SET", "k" + i, "v"); check(new String(Files.readAllBytes(f), StandardCharsets.ISO_8859_1).contains("k" + i), "k" + i + " not in file at ack"); }
            }
        });
        test("AOF: torn tail (crash mid-write) is dropped, earlier data intact, appends continue cleanly", () -> {
            Path f = Files.createTempFile("redisj", ".aof"); Files.delete(f);
            try (Server s = new Server(0, f, Aof.Fsync.ALWAYS).start(); Cli c = new Cli(s.port)) { for (int i = 0; i < 100; i++) c.cmd("SET", "k" + i, "v" + i); }
            byte[] all = Files.readAllBytes(f);
            for (int cut : new int[]{1, 5, 13, 30}) {
                Files.write(f, Arrays.copyOf(all, all.length - cut));
                try (Server s = new Server(0, f, Aof.Fsync.ALWAYS).start(); Cli c = new Cli(s.port)) {
                    eq("v98", c.cmd("GET", "k98")); eq(null, c.cmd("GET", "k99")); eq(99L, c.cmd("DBSIZE")); check(s.aof().truncatedBytes > 0, "truncated"); c.cmd("SET", "after", "ok");
                }
                try (Server s = new Server(0, f, Aof.Fsync.ALWAYS).start(); Cli c = new Cli(s.port)) { eq("ok", c.cmd("GET", "after")); eq(0L, (long) s.aof().truncatedBytes); }
                Files.write(f, all);
            }
        });
        test("AOF rewrite: file shrinks, same dataset after restart, writes during/after still logged", () -> {
            Path f = Files.createTempFile("redisj", ".aof"); Files.delete(f);
            long before, after;
            try (Server s = new Server(0, f, Aof.Fsync.EVERYSEC).start(); Cli c = new Cli(s.port)) {
                for (int i = 0; i < 5000; i++) c.send("INCR", "counter"); for (int i = 0; i < 5000; i++) c.read();
                c.cmd("RPUSH", "l", "a", "b", "c"); c.cmd("SET", "t", "v", "EX", "500"); Thread.sleep(1100); before = Files.size(f);
                check(((String) c.cmd("BGREWRITEAOF")).startsWith("Background"), "rewrite"); after = Files.size(f); c.cmd("SET", "post", "1"); Thread.sleep(1100);
            }
            check(after < before / 20, "shrunk " + before + " -> " + after);
            try (Server s = new Server(0, f, Aof.Fsync.ALWAYS).start(); Cli c = new Cli(s.port)) {
                eq("5000", c.cmd("GET", "counter")); eq(Arrays.asList("a", "b", "c"), c.cmd("LRANGE", "l", "0", "-1")); eq("1", c.cmd("GET", "post")); check((Long) c.cmd("TTL", "t") > 490, "ttl");
            }
        });
    }

    static void robustnessTests() {
        test("protocol error: error reply then connection closed, server keeps serving others", () -> { try (Server s = mem(); Cli bad = new Cli(s.port); Cli ok = new Cli(s.port)) {
            bad.out.write("*1\r\n$abc\r\n".getBytes()); bad.out.flush(); check(bad.read().toString().contains("Protocol error"), "err"); check(bad.in.read() == -1, "closed");
            eq("PONG", ok.cmd("PING"));
        } });
        test("slow client: command dribbled one byte at a time", () -> { try (Server s = mem(); Cli c = new Cli(s.port)) {
            ByteArrayOutputStream b = new ByteArrayOutputStream(); Resp.command(b, List.of("SET", "slow", "value"));
            for (byte x : b.toByteArray()) { c.out.write(x); c.out.flush(); Thread.sleep(2); } eq("OK", c.read()); eq("value", c.cmd("GET", "slow"));
        } });
        test("large value (10MB) round-trips; client that never reads a huge reply doesn't stall others", () -> { try (Server s = mem(); Cli c = new Cli(s.port); Cli other = new Cli(s.port)) {
            String big = "x".repeat(10_000_000); eq("OK", c.cmd("SET", "big", big)); eq(big.length(), ((String) c.cmd("GET", "big")).length());
            Cli lazy = new Cli(s.port); for (int i = 0; i < 5; i++) lazy.send("GET", "big"); // never read
            long t0 = System.nanoTime(); for (int i = 0; i < 100; i++) eq("PONG", other.cmd("PING")); check((System.nanoTime() - t0) < 3_000_000_000L, "others not stalled"); lazy.close();
        } });
        test("client disconnect mid-pipeline leaves server healthy", () -> { try (Server s = mem()) {
            for (int i = 0; i < 20; i++) { Cli c = new Cli(s.port); for (int j = 0; j < 1000; j++) c.send("SET", "k", "v"); c.s.setSoLinger(true, 0); c.close(); }
            try (Cli c = new Cli(s.port)) { eq("PONG", c.cmd("PING")); }
        } });
    }
}
