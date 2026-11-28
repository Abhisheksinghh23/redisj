package redisj;

import java.io.ByteArrayOutputStream;
import java.util.*;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

/** The keyspace and command executor. Not thread-safe by design: the server runs it on a single event-loop thread. */
public final class Db {
    private static final String WRONGTYPE = "WRONGTYPE Operation against a key holding the wrong kind of value";
    private static final String NOT_INT = "ERR value is not an integer or out of range";
    private static final String SYNTAX = "ERR syntax error";

    private final HashMap<String, Object> data = new HashMap<>();
    private final HashMap<String, Long> expires = new HashMap<>();
    private record Exp(long at, String key) {}
    private final PriorityQueue<Exp> expQueue = new PriorityQueue<>(Comparator.comparingLong(Exp::at));
    private final LongSupplier clock;
    /** Receives the deterministic form of every executed write (for the AOF). Null when not persisting. */
    public Consumer<List<String>> propagate;
    public Runnable rewriteHook;
    public long totalCommands, expiredKeys;

    public Db(LongSupplier clock) { this.clock = clock; }
    public Db() { this(System::currentTimeMillis); }

    static final class Err extends RuntimeException {
        Err(String m) { super(m, null, false, false); }
    }

    // ---------- keyspace helpers ----------
    private boolean expireIfNeeded(String k) {
        Long t = expires.get(k);
        if (t != null && t <= clock.getAsLong()) { data.remove(k); expires.remove(k); expiredKeys++; propagateDel(k); return true; }
        return false;
    }
    private void propagateDel(String k) { if (propagate != null) propagate.accept(List.of("DEL", k)); }

    private Object get(String k) { return expireIfNeeded(k) ? null : data.get(k); }

    private void setExpiry(String k, long at) { expires.put(k, at); expQueue.add(new Exp(at, k)); }

    /** Active expiry: remove up to {@code budget} due keys. Returns number removed. */
    public int activeExpire(int budget) {
        long now = clock.getAsLong(); int n = 0;
        while (n < budget && !expQueue.isEmpty() && expQueue.peek().at() <= now) {
            Exp e = expQueue.poll();
            Long cur = expires.get(e.key());
            if (cur != null && cur == e.at()) { data.remove(e.key()); expires.remove(e.key()); expiredKeys++; propagateDel(e.key()); n++; }
        }
        return n;
    }
    public long nextExpiryAt() { return expQueue.isEmpty() ? Long.MAX_VALUE : expQueue.peek().at(); }
    public int size() { return data.size(); }

    @SuppressWarnings("unchecked") private <T> T typed(String k, Class<T> c) {
        Object v = get(k);
        if (v == null) return null;
        if (!c.isInstance(v)) throw new Err(WRONGTYPE);
        return (T) v;
    }
    /** Strict like Redis: canonical base-10 only ("007", "+5", "-0", " 1" are errors). */
    private static long toLong(String s) {
        int n = s.length();
        if (n == 0 || n > 20) throw new Err(NOT_INT);
        int i = s.charAt(0) == '-' ? 1 : 0;
        if (i == n) throw new Err(NOT_INT);
        char f = s.charAt(i);
        if (f < '0' || f > '9' || (f == '0' && n - i > 1) || (f == '0' && i == 1)) throw new Err(NOT_INT);
        for (int j = i + 1; j < n; j++) { char c = s.charAt(j); if (c < '0' || c > '9') throw new Err(NOT_INT); }
        try { return Long.parseLong(s); } catch (NumberFormatException e) { throw new Err(NOT_INT); }
    }
    private void write(String... a) { if (propagate != null) propagate.accept(Arrays.asList(a)); }
    private void write(List<String> a) { if (propagate != null) propagate.accept(a); }
    private static void arity(List<String> a, int min, int max) {
        if (a.size() < min || a.size() > max)
            throw new Err("ERR wrong number of arguments for '" + a.get(0).toLowerCase() + "' command");
    }

    // ---------- dispatch ----------
    public void execute(List<String> a, ByteArrayOutputStream o) {
        if (a.isEmpty()) return;
        totalCommands++;
        String cmd = a.get(0).toUpperCase(Locale.ROOT);
        try { run(cmd, a, o); }
        catch (Err e) { Resp.error(o, e.getMessage()); }
        catch (RuntimeException e) { // a bug must never take the whole server down
            System.err.println("internal error in " + cmd + ": " + e);
            Resp.error(o, "ERR internal error");
        }
    }

    private void run(String cmd, List<String> a, ByteArrayOutputStream o) {
        switch (cmd) {
            case "PING" -> { arity(a, 1, 2); if (a.size() == 2) Resp.bulk(o, a.get(1)); else Resp.simple(o, "PONG"); }
            case "ECHO" -> { arity(a, 2, 2); Resp.bulk(o, a.get(1)); }
            case "SELECT" -> { arity(a, 2, 2); if (!a.get(1).equals("0")) throw new Err("ERR DB index is out of range"); Resp.simple(o, "OK"); }
            case "COMMAND", "CLIENT" -> Resp.simple(o, "OK");
            case "CONFIG" -> Resp.arrayHeader(o, 0);
            case "INFO" -> Resp.bulk(o, "# Server\r\nredisj_version:1.0\r\n# Stats\r\ntotal_commands_processed:" + totalCommands
                    + "\r\nexpired_keys:" + expiredKeys + "\r\n# Keyspace\r\nkeys:" + data.size() + "\r\n");
            case "DBSIZE" -> { arity(a, 1, 1); purgeAll(); Resp.integer(o, data.size()); }
            case "FLUSHALL", "FLUSHDB" -> { data.clear(); expires.clear(); expQueue.clear(); write("FLUSHALL"); Resp.simple(o, "OK"); }
            case "BGREWRITEAOF" -> { if (rewriteHook == null) throw new Err("ERR AOF is not enabled"); rewriteHook.run(); Resp.simple(o, "Background append only file rewriting started"); }
            case "SET" -> set(a, o);
            case "SETNX" -> { arity(a, 3, 3); if (get(a.get(1)) != null) Resp.integer(o, 0); else { data.put(a.get(1), a.get(2)); expires.remove(a.get(1)); write(a); Resp.integer(o, 1); } }
            case "GET" -> { arity(a, 2, 2); String v = typed(a.get(1), String.class); Resp.bulk(o, v); }
            case "MSET" -> { if (a.size() < 3 || a.size() % 2 == 0) arity(a, 99, 0); for (int i = 1; i < a.size(); i += 2) { data.put(a.get(i), a.get(i + 1)); expires.remove(a.get(i)); } write(a); Resp.simple(o, "OK"); }
            case "MGET" -> { arity(a, 2, Integer.MAX_VALUE); Resp.arrayHeader(o, a.size() - 1); for (int i = 1; i < a.size(); i++) { Object v = get(a.get(i)); Resp.bulk(o, v instanceof String s ? s : null); } }
            case "APPEND" -> { arity(a, 3, 3); String v = typed(a.get(1), String.class); String n = (v == null ? "" : v) + a.get(2); data.put(a.get(1), n); write(a); Resp.integer(o, n.length()); }
            case "STRLEN" -> { arity(a, 2, 2); String v = typed(a.get(1), String.class); Resp.integer(o, v == null ? 0 : v.length()); }
            case "INCR" -> { arity(a, 2, 2); incr(a.get(1), 1, a, o); }
            case "DECR" -> { arity(a, 2, 2); incr(a.get(1), -1, a, o); }
            case "INCRBY" -> { arity(a, 3, 3); incr(a.get(1), toLong(a.get(2)), a, o); }
            case "DECRBY" -> { arity(a, 3, 3); long d = toLong(a.get(2)); if (d == Long.MIN_VALUE) throw new Err(NOT_INT); incr(a.get(1), -d, a, o); }
            case "DEL", "UNLINK" -> { arity(a, 2, Integer.MAX_VALUE); long n = 0; for (int i = 1; i < a.size(); i++) if (del(a.get(i))) n++; if (n > 0) write(a); Resp.integer(o, n); }
            case "EXISTS" -> { arity(a, 2, Integer.MAX_VALUE); long n = 0; for (int i = 1; i < a.size(); i++) if (get(a.get(i)) != null) n++; Resp.integer(o, n); }
            case "TYPE" -> { arity(a, 2, 2); Object v = get(a.get(1)); Resp.simple(o, v == null ? "none" : v instanceof String ? "string" : v instanceof ArrayDeque ? "list" : v instanceof HashMap ? "hash" : "set"); }
            case "KEYS" -> { arity(a, 2, 2); keys(a.get(1), o); }
            case "EXPIRE" -> { arity(a, 3, 3); expire(a, o, clock.getAsLong(), 1000); }
            case "PEXPIRE" -> { arity(a, 3, 3); expire(a, o, clock.getAsLong(), 1); }
            case "EXPIREAT" -> { arity(a, 3, 3); expire(a, o, 0, 1000); }
            case "PEXPIREAT" -> { arity(a, 3, 3); expire(a, o, 0, 1); }
            case "TTL" -> { arity(a, 2, 2); ttl(a.get(1), o, 1000); }
            case "PTTL" -> { arity(a, 2, 2); ttl(a.get(1), o, 1); }
            case "PERSIST" -> { arity(a, 2, 2); if (get(a.get(1)) != null && expires.remove(a.get(1)) != null) { write(a); Resp.integer(o, 1); } else Resp.integer(o, 0); }
            case "LPUSH", "RPUSH" -> { arity(a, 3, Integer.MAX_VALUE); ArrayDeque<String> l = typed(a.get(1), ArrayDeque.class); if (l == null) { l = new ArrayDeque<>(); data.put(a.get(1), l); }
                for (int i = 2; i < a.size(); i++) if (cmd.equals("LPUSH")) l.addFirst(a.get(i)); else l.addLast(a.get(i));
                write(a); Resp.integer(o, l.size()); }
            case "LPOP", "RPOP" -> { arity(a, 2, 2); ArrayDeque<String> l = typed(a.get(1), ArrayDeque.class); if (l == null) { Resp.bulk(o, null); break; }
                String v = cmd.equals("LPOP") ? l.pollFirst() : l.pollLast(); if (l.isEmpty()) removeKey(a.get(1)); write(a); Resp.bulk(o, v); }
            case "LLEN" -> { arity(a, 2, 2); ArrayDeque<String> l = typed(a.get(1), ArrayDeque.class); Resp.integer(o, l == null ? 0 : l.size()); }
            case "LINDEX" -> { arity(a, 3, 3); ArrayDeque<String> l = typed(a.get(1), ArrayDeque.class); long i = toLong(a.get(2)); if (l == null) { Resp.bulk(o, null); break; }
                if (i < 0) i += l.size(); if (i < 0 || i >= l.size()) { Resp.bulk(o, null); break; } Iterator<String> it = l.iterator(); for (long j = 0; j < i; j++) it.next(); Resp.bulk(o, it.next()); }
            case "LRANGE" -> { arity(a, 4, 4); lrange(a, o); }
            case "HSET" -> { if (a.size() < 4 || a.size() % 2 != 0) arity(a, 99, 0); HashMap<String, String> h = typed(a.get(1), HashMap.class); if (h == null) { h = new HashMap<>(); data.put(a.get(1), h); }
                long added = 0; for (int i = 2; i < a.size(); i += 2) if (h.put(a.get(i), a.get(i + 1)) == null) added++; write(a); Resp.integer(o, added); }
            case "HGET" -> { arity(a, 3, 3); HashMap<String, String> h = typed(a.get(1), HashMap.class); Resp.bulk(o, h == null ? null : h.get(a.get(2))); }
            case "HEXISTS" -> { arity(a, 3, 3); HashMap<String, String> h = typed(a.get(1), HashMap.class); Resp.integer(o, h != null && h.containsKey(a.get(2)) ? 1 : 0); }
            case "HLEN" -> { arity(a, 2, 2); HashMap<String, String> h = typed(a.get(1), HashMap.class); Resp.integer(o, h == null ? 0 : h.size()); }
            case "HDEL" -> { arity(a, 3, Integer.MAX_VALUE); HashMap<String, String> h = typed(a.get(1), HashMap.class); long n = 0; if (h != null) { for (int i = 2; i < a.size(); i++) if (h.remove(a.get(i)) != null) n++; if (h.isEmpty()) removeKey(a.get(1)); if (n > 0) write(a); } Resp.integer(o, n); }
            case "HGETALL" -> { arity(a, 2, 2); HashMap<String, String> h = typed(a.get(1), HashMap.class); Resp.arrayHeader(o, h == null ? 0 : h.size() * 2); if (h != null) for (var e : h.entrySet()) { Resp.bulk(o, e.getKey()); Resp.bulk(o, e.getValue()); } }
            case "SADD" -> { arity(a, 3, Integer.MAX_VALUE); LinkedHashSet<String> s = typed(a.get(1), LinkedHashSet.class); if (s == null) { s = new LinkedHashSet<>(); data.put(a.get(1), s); }
                long n = 0; for (int i = 2; i < a.size(); i++) if (s.add(a.get(i))) n++; write(a); Resp.integer(o, n); }
            case "SREM" -> { arity(a, 3, Integer.MAX_VALUE); LinkedHashSet<String> s = typed(a.get(1), LinkedHashSet.class); long n = 0; if (s != null) { for (int i = 2; i < a.size(); i++) if (s.remove(a.get(i))) n++; if (s.isEmpty()) removeKey(a.get(1)); if (n > 0) write(a); } Resp.integer(o, n); }
            case "SISMEMBER" -> { arity(a, 3, 3); LinkedHashSet<String> s = typed(a.get(1), LinkedHashSet.class); Resp.integer(o, s != null && s.contains(a.get(2)) ? 1 : 0); }
            case "SCARD" -> { arity(a, 2, 2); LinkedHashSet<String> s = typed(a.get(1), LinkedHashSet.class); Resp.integer(o, s == null ? 0 : s.size()); }
            case "SMEMBERS" -> { arity(a, 2, 2); LinkedHashSet<String> s = typed(a.get(1), LinkedHashSet.class); Resp.arrayHeader(o, s == null ? 0 : s.size()); if (s != null) for (String m : s) Resp.bulk(o, m); }
            default -> throw new Err("ERR unknown command '" + (a.get(0).length() > 64 ? a.get(0).substring(0, 64) : a.get(0)) + "'");
        }
    }

    private void removeKey(String k) { data.remove(k); expires.remove(k); }
    private boolean del(String k) { boolean had = get(k) != null; data.remove(k); expires.remove(k); return had; }
    private void purgeAll() { for (String k : new ArrayList<>(expires.keySet())) expireIfNeeded(k); }

    private void set(List<String> a, ByteArrayOutputStream o) {
        arity(a, 3, 8);
        String k = a.get(1), v = a.get(2);
        long at = -1; boolean nx = false, xx = false, keep = false;
        for (int i = 3; i < a.size(); i++) {
            String opt = a.get(i).toUpperCase(Locale.ROOT);
            switch (opt) {
                case "NX" -> nx = true;
                case "XX" -> xx = true;
                case "KEEPTTL" -> keep = true;
                case "EX", "PX", "EXAT", "PXAT" -> {
                    if (at != -1 || i + 1 >= a.size()) throw new Err(SYNTAX);
                    long n = toLong(a.get(++i));
                    if (n <= 0) throw new Err("ERR invalid expire time in 'set' command");
                    long ms = opt.startsWith("EX") ? mulExact(n, 1000) : n;
                    at = opt.endsWith("AT") ? ms : addExact(clock.getAsLong(), ms);
                }
                default -> throw new Err(SYNTAX);
            }
        }
        if ((nx && xx) || (keep && at != -1)) throw new Err(SYNTAX);
        boolean exists = get(k) != null;
        if ((nx && exists) || (xx && !exists)) { Resp.bulk(o, null); return; }
        data.put(k, v);
        if (at != -1) setExpiry(k, at); else if (!keep) expires.remove(k);
        if (at != -1) write("SET", k, v, "PXAT", Long.toString(at));
        else if (keep) write("SET", k, v, "KEEPTTL");
        else write("SET", k, v);
        Resp.simple(o, "OK");
    }
    private static long mulExact(long a, long b) { try { return Math.multiplyExact(a, b); } catch (ArithmeticException e) { throw new Err("ERR invalid expire time in 'set' command"); } }
    private static long addExact(long a, long b) { try { return Math.addExact(a, b); } catch (ArithmeticException e) { throw new Err("ERR invalid expire time in 'set' command"); } }

    private void incr(String k, long by, List<String> a, ByteArrayOutputStream o) {
        String v = typed(k, String.class);
        long cur = v == null ? 0 : toLong(v);
        long n;
        try { n = Math.addExact(cur, by); } catch (ArithmeticException e) { throw new Err("ERR increment or decrement would overflow"); }
        data.put(k, Long.toString(n));
        write("SET", k, Long.toString(n), "KEEPTTL");
        Resp.integer(o, n);
    }

    private void expire(List<String> a, ByteArrayOutputStream o, long base, long unit) {
        String k = a.get(1); long n = toLong(a.get(2));
        if (get(k) == null) { Resp.integer(o, 0); return; }
        long at;
        try { at = Math.addExact(base, Math.multiplyExact(n, unit)); } catch (ArithmeticException e) { throw new Err("ERR invalid expire time in '" + a.get(0).toLowerCase() + "' command"); }
        if (at <= clock.getAsLong()) { del(k); write("DEL", k); }
        else { setExpiry(k, at); write("PEXPIREAT", k, Long.toString(at)); }
        Resp.integer(o, 1);
    }

    private void ttl(String k, ByteArrayOutputStream o, long unit) {
        if (get(k) == null) { Resp.integer(o, -2); return; }
        Long t = expires.get(k);
        if (t == null) { Resp.integer(o, -1); return; }
        long ms = t - clock.getAsLong();
        Resp.integer(o, unit == 1 ? ms : (ms + 500) / 1000);
    }

    private void keys(String pat, ByteArrayOutputStream o) {
        List<String> out = new ArrayList<>();
        for (String k : new ArrayList<>(data.keySet())) if (!expireIfNeeded(k) && Glob.match(pat, k)) out.add(k);
        Resp.arrayHeader(o, out.size());
        for (String k : out) Resp.bulk(o, k);
    }

    private void lrange(List<String> a, ByteArrayOutputStream o) {
        ArrayDeque<String> l = typed(a.get(1), ArrayDeque.class);
        long s = toLong(a.get(2)), e = toLong(a.get(3));
        if (l == null) { Resp.arrayHeader(o, 0); return; }
        long n = l.size();
        if (s < 0) s = Math.max(0, s + n);
        if (e < 0) e += n;
        if (e >= n) e = n - 1;
        if (s > e || s >= n) { Resp.arrayHeader(o, 0); return; }
        Resp.arrayHeader(o, (int) (e - s + 1));
        long i = 0;
        for (String v : l) { if (i > e) break; if (i >= s) Resp.bulk(o, v); i++; }
    }

    /** Emit the commands that rebuild the current dataset (AOF rewrite). */
    @SuppressWarnings("unchecked")
    public void snapshot(Consumer<List<String>> sink) {
        purgeAll();
        for (var e : data.entrySet()) {
            String k = e.getKey(); Object v = e.getValue();
            if (v instanceof String s) sink.accept(List.of("SET", k, s));
            else if (v instanceof ArrayDeque<?> l) { List<String> c = new ArrayList<>(List.of("RPUSH", k)); c.addAll((Collection<String>) l); sink.accept(c); }
            else if (v instanceof HashMap<?, ?> h) { List<String> c = new ArrayList<>(List.of("HSET", k)); for (var x : ((HashMap<String, String>) h).entrySet()) { c.add(x.getKey()); c.add(x.getValue()); } sink.accept(c); }
            else if (v instanceof LinkedHashSet<?> s) { List<String> c = new ArrayList<>(List.of("SADD", k)); c.addAll((Collection<String>) s); sink.accept(c); }
            Long t = expires.get(k);
            if (t != null) sink.accept(List.of("PEXPIREAT", k, Long.toString(t)));
        }
    }
                                                   }
