"""Differential fuzz: send identical random command streams to redisj and real Redis, compare every reply.
Usage: diff_fuzz.py REDISJ_PORT REDIS_PORT [N] [SEED]"""
import socket, sys, random

class C:
    def __init__(s, port):
        s.s = socket.create_connection(("127.0.0.1", port)); s.f = s.s.makefile("rb")
    def cmd(s, *a):
        out = b"*%d\r\n" % len(a)
        for x in a:
            x = x if isinstance(x, bytes) else str(x).encode(); out += b"$%d\r\n%s\r\n" % (len(x), x)
        s.s.sendall(out); return s.read()
    def read(s):
        l = s.f.readline().rstrip(b"\r\n"); t, r = l[:1], l[1:]
        if t == b"+": return r.decode()
        if t == b"-": return ("ERR", r.decode())
        if t == b":": return int(r)
        if t == b"$":
            n = int(r)
            if n < 0: return None
            d = s.f.read(n + 2)[:-2]; return d.decode("latin1")
        if t == b"*":
            n = int(r); return None if n < 0 else [s.read() for _ in range(n)]
        raise Exception("bad " + repr(l))

def norm(cmd, r):
    c = cmd[0]
    if isinstance(r, tuple): return ("ERR", r[1].replace("'set' command", "set").replace("'expire' command", "expire").replace("'pexpire' command", "pexpire"))
    if c in ("SMEMBERS", "KEYS") and isinstance(r, list): return sorted(r)
    if c == "HGETALL" and isinstance(r, list): return sorted(zip(r[::2], r[1::2]))
    if c in ("TTL", "PTTL") and isinstance(r, int): return r if r < 0 else "positive"
    return r

def main():
    a, b = C(int(sys.argv[1])), C(int(sys.argv[2]))
    n = int(sys.argv[3]) if len(sys.argv) > 3 else 20000; rnd = random.Random(int(sys.argv[4]) if len(sys.argv) > 4 else 1)
    a.cmd("FLUSHALL"); b.cmd("FLUSHALL")
    keys = ["k%d" % i for i in range(6)]; vals = ["0", "1", "-5", "abc", "10", "9223372036854775807", "", "x y", "007", "1.5", "-0"]
    flds = ["f1", "f2", "f3"]
    def K(): return rnd.choice(keys)
    def V(): return rnd.choice(vals)
    gens = [
        lambda: ["SET", K(), V()], lambda: ["SET", K(), V(), rnd.choice(["NX", "XX", "KEEPTTL", "EX", "PX"]), rnd.choice(["100000", "0", "-3", "abc"])],
        lambda: ["GET", K()], lambda: ["INCR", K()], lambda: ["DECR", K()], lambda: ["INCRBY", K(), V()], lambda: ["DECRBY", K(), V()],
        lambda: ["APPEND", K(), V()], lambda: ["STRLEN", K()], lambda: ["DEL", K(), K()], lambda: ["EXISTS", K(), K()], lambda: ["TYPE", K()],
        lambda: ["MSET", K(), V(), K(), V()], lambda: ["MGET", K(), K(), K()], lambda: ["SETNX", K(), V()],
        lambda: ["LPUSH", K(), V(), V()], lambda: ["RPUSH", K(), V()], lambda: ["LPOP", K()], lambda: ["RPOP", K()], lambda: ["LLEN", K()],
        lambda: ["LRANGE", K(), rnd.randint(-5, 5), rnd.randint(-5, 5)], lambda: ["LINDEX", K(), rnd.randint(-4, 4)],
        lambda: ["HSET", K(), rnd.choice(flds), V()], lambda: ["HGET", K(), rnd.choice(flds)], lambda: ["HDEL", K(), rnd.choice(flds)],
        lambda: ["HEXISTS", K(), rnd.choice(flds)], lambda: ["HLEN", K()], lambda: ["HGETALL", K()],
        lambda: ["SADD", K(), V(), V()], lambda: ["SREM", K(), V()], lambda: ["SISMEMBER", K(), V()], lambda: ["SCARD", K()], lambda: ["SMEMBERS", K()],
        lambda: ["EXPIRE", K(), rnd.choice(["100", "0", "-1", "x"])], lambda: ["PEXPIRE", K(), "100000"], lambda: ["TTL", K()], lambda: ["PTTL", K()], lambda: ["PERSIST", K()],
        lambda: ["KEYS", rnd.choice(["*", "k?", "k[0-2]", "k[^0-2]", "zzz*"])], lambda: ["DBSIZE"],
    ]
    diffs = 0
    for i in range(n):
        cmd = rnd.choice(gens)(); ra, rb = norm(cmd, a.cmd(*cmd)), norm(cmd, b.cmd(*cmd))
        if ra != rb:
            diffs += 1
            if diffs <= 15: print("DIFF #%d %s\n  redisj: %r\n  redis : %r" % (i, cmd, ra, rb))
    print("commands=%d diffs=%d" % (n, diffs)); sys.exit(1 if diffs else 0)
main()
