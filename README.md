# redisj

**Live browser demo:** https://abhisheksinghh23.github.io/redisj/ . The real RESP parser and command engine (`Resp`, `Db`) running in your browser on CheerpJ, in memory. It has no socket server and no append-only file, which a browser cannot provide. Built from `Demo.java` and `web/` by the Pages workflow; page includes a "Built with CheerpJ" credit.

An in-memory data store written from scratch in Java 17 with no dependencies. It speaks RESP2 and implements the subset of Redis commands listed below, so `redis-cli`, `redis-benchmark` and Redis clients that use only those commands work against it. It is not a full Redis replacement.

```
sh build.sh
java -cp out redisj.Server --port 6380 --appendonly data.aof --fsync everysec
redis-cli -p 6380 set hello world
```

## What is implemented
- **Networking:** single-threaded NIO event loop (the same model as Redis). Commands run one at a time, so every command is atomic without locks. Handles pipelining, partial reads, slow clients, many connections, and slow readers (output is buffered and written when the socket is ready; a client with over 64 MB of unread replies is dropped).
- **Protocol:** an incremental RESP2 parser (arrays of bulk strings and inline commands) with limits on bulk size (64 MB), argument count and line length. Malformed input gets a protocol error and the connection is closed.
- **Commands:** strings (SET with EX/PX/EXAT/PXAT/NX/XX/KEEPTTL, GET, MSET, MGET, APPEND, STRLEN, INCR/DECR/INCRBY/DECRBY, SETNX), keys (DEL, EXISTS, TYPE, KEYS with glob, EXPIRE/PEXPIRE/EXPIREAT/PEXPIREAT, TTL, PTTL, PERSIST, DBSIZE, FLUSHALL), lists (LPUSH, RPUSH, LPOP, RPOP, LLEN, LRANGE, LINDEX), hashes (HSET, HGET, HDEL, HEXISTS, HLEN, HGETALL), sets (SADD, SREM, SISMEMBER, SCARD, SMEMBERS), plus PING, ECHO, INFO, BGREWRITEAOF.
- **Expiry:** lazy (checked on access) plus active (a min-heap of deadlines processed each loop turn, so unread keys are still removed).
- **Persistence:** append-only file with `always`, `everysec` and `no` fsync policies. Replies are sent only after the batch's AOF write (and fsync under `always`), so an acknowledged write survives `kill -9`. Expiries are logged as absolute times. On startup a torn final record from a crash is cut off. `BGREWRITEAOF` compacts the log from the live dataset and swaps it in atomically.

## Verification
- `sh run_tests.sh`: 32 tests, no framework. Parser (every split point, malformed input, 200k-input fuzz), glob, all command groups, expiry, 64 concurrent clients doing 128,000 INCRs on one key (exactly 128,000), 1,000 idle connections, AOF recovery, torn-tail recovery, rewrite, a 10 MB value, a client that never reads, and mid-pipeline disconnects.
- **Differential fuzz against real Redis 6.2.14** (`bench/diff_fuzz.py`): identical random command streams to both servers, every reply compared. 8 seeds x 40,000 commands = 320,000 commands, 0 differences after fixes. The fuzzer found two real bugs in this implementation (a stale TTL surviving when a list/hash/set emptied, and accepting non-canonical integers like `007`); both are fixed and have regression tests.
- **Crash test:** `kill -9` during a stream of INCRs with `--fsync always`. The client's last acknowledged value was 30,810; after restart the value was 30,811 (the extra one was written but not yet acknowledged). No acknowledged write was lost.

## Safety and failure behaviour (each point has a test in `TestMain.hardeningTests` or `TestMain.aofTests`)
- **Bind:** listens on 127.0.0.1 only; there is no option to change it. Test connects to the machine's non-loopback address and expects refusal.
- **Protocol limits:** bulk string max 64 MB (exactly 64 MB accepted, +1 refused), max 1,000,000 arguments, max 64 KB for a header or inline line. Bad framing, negative or non-numeric lengths, a missing CRLF, or a line that never ends get `-ERR Protocol error` and the connection is closed; other clients are unaffected. Fragmented input (every split point, and one byte at a time) is handled; pipelines of 50,000 commands in one write are answered in order.
- **Input buffer / backpressure:** a client may buffer at most 128 MB of unparsed input. Pending replies are capped at about 64 MB (plus one reply and one queued write); a client that does not read replies is disconnected, and the test shows others keep being served. Checked live with `-Xmx400m`: a client pipelining 60 GETs of a 10 MB value without reading was disconnected, the server stayed up (RSS about 200 MB).
- **AOF corruption vs torn tail:** an incomplete final record (crash mid-write, tested at every cut length) is truncated and startup continues, because it was never acknowledged. A malformed record in the middle, a record that is not a RESP array, or one that fails on replay makes startup refuse with the byte offset and leaves the file byte-identical (tested). Silently dropping everything after a bad record would lose acknowledged data.
- **Fsync semantics:** replies for a batch of commands are sent only after the batch's log write. `always`: fdatasync before replies, so acknowledged writes survive `kill -9` and power loss (kill -9 tested; power loss not tested). `everysec`: fsync at most once per second, so up to about 1 s of acknowledged writes can be lost on power loss or OS crash. `no`: left to the OS. A write or fsync failure stops the server (exit code 1) without acknowledging the failed batch (tested).
- **Rewrite:** the new log is written to `<file>.rewrite`, fsynced, atomically renamed over the live file, then the directory is fsynced. A crash before the rename leaves the old file untouched; a stale `.rewrite` file is ignored and overwritten (tested). Rewrite blocks the event loop while it runs.
- **Errors:** wrong arity, wrong type, bad integers and overflow return Redis-style errors; an unexpected exception in a command returns `-ERR internal error` and the loop keeps running (150,000 random hostile commands tested). An `OutOfMemoryError` stops the server cleanly rather than leaving it half-alive.

## Performance
Measured once on a 1 vCPU sandbox shared with redis-benchmark, against Redis 6.2.14 on the same machine: results ranged from close to Redis on unpipelined GET (129k/s vs 135k/s) to well below it for pipelined INCR (272k/s vs 657k/s) and for AOF writes (46k/s vs 84k/s with fsync always). Workload-dependent single runs, no warm-up separation: treat as a rough indication only, not a benchmark claim.

## Limits
- Not implemented: transactions (MULTI), pub/sub, blocking list ops, sorted sets, replication, RDB snapshots, auth/TLS, multiple databases, Lua, cluster. No RESP3.
- No authentication, no TLS, loopback-only. No `maxmemory`, `maxclients` or global memory cap: many clients each holding large partial requests can exhaust the heap (30 clients with 5 MB partial bulks each were fine at -Xmx400m; larger counts were not tested), in which case the server stops with exit code 1.
- Lists are `ArrayDeque`, so LINDEX/LRANGE walk from the head.
- BGREWRITEAOF runs on the event loop (blocks while it runs) rather than in a forked child.
- Keys and values are held as Java strings (ISO-8859-1, binary safe), so memory use is higher than Redis.
- Tested against Redis 6.2.14 behaviour only; error text for a few cases differs between Redis versions.

## License
All rights reserved. The code is published for viewing; no license to copy, modify or redistribute is granted.
