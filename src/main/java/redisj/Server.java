package redisj;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.*;
import java.nio.file.Path;
import java.util.*;

/** Single-threaded NIO event loop (same model as Redis): one selector, commands run serially, so no locks and atomic commands. */
public final class Server implements AutoCloseable {
    static final int MAX_QUERY_BUF = 128 * 1024 * 1024;
    static final int MAX_OUTPUT = 64 * 1024 * 1024;

    private static final class Client {
        final SocketChannel ch; byte[] in = new byte[16 * 1024]; int len;
        final ByteArrayOutputStream out = new ByteArrayOutputStream();
        ByteBuffer pending; boolean closeAfterWrite;
        Client(SocketChannel ch) { this.ch = ch; }
    }

    private final Db db;
    private final Aof aof;
    private final int requestedPort;
    private ServerSocketChannel server;
    private Selector selector;
    private volatile boolean running;
    private Thread thread;
    public volatile int port;
    public volatile Throwable failure;
    public long connections;

    public Server(int port, Path aofPath, Aof.Fsync fsync) throws IOException {
        this.requestedPort = port;
        this.db = new Db();
        if (aofPath != null) {
            aof = new Aof(aofPath, fsync);
            aof.load(db);
            db.propagate = aof::append;
            db.rewriteHook = () -> { try { aof.rewrite(db); } catch (IOException e) { throw new Db.Err("ERR rewrite failed: " + e.getMessage()); } };
        } else aof = null;
    }
    public Db db() { return db; }
    public Aof aof() { return aof; }

    public Server start() throws IOException {
        selector = Selector.open();
        server = ServerSocketChannel.open();
        server.bind(new InetSocketAddress("127.0.0.1", requestedPort), 1024);
        server.configureBlocking(false);
        server.register(selector, SelectionKey.OP_ACCEPT);
        port = ((InetSocketAddress) server.getLocalAddress()).getPort();
        running = true;
        thread = new Thread(this::loop, "redisj-loop");
        thread.start();
        return this;
    }

    private void loop() {
        ByteBuffer rb = ByteBuffer.allocateDirect(64 * 1024);
        List<Client> dirty = new ArrayList<>();
        try {
            while (running) {
                long wait = Math.min(100, Math.max(1, db.nextExpiryAt() - System.currentTimeMillis()));
                selector.select(wait);
                Iterator<SelectionKey> it = selector.selectedKeys().iterator();
                while (it.hasNext()) {
                    SelectionKey k = it.next(); it.remove();
                    if (!k.isValid()) continue;
                    try {
                        if (k.isAcceptable()) accept();
                        else {
                            Client c = (Client) k.attachment();
                            if (k.isReadable()) { if (readClient(c, rb)) dirty.add(c); }
                            if (k.isValid() && k.isWritable()) flushClient(c, k);
                        }
                    } catch (IOException | CancelledKeyException e) { close(k); }
                }
                db.activeExpire(1000);
                if (aof != null) aof.flush(System.currentTimeMillis()); // group commit: durable before any reply goes out
                for (Client c : dirty) {
                    SelectionKey k = c.ch.keyFor(selector);
                    if (k == null || !k.isValid()) continue;
                    try { flushClient(c, k); } catch (IOException e) { close(k); }
                }
                dirty.clear();
            }
        } catch (Throwable e) { // AOF write failure, OutOfMemoryError, ...: stop serving rather than ack writes that are not durable
            failure = e; running = false;
            System.err.println("fatal, shutting down: " + e);
        } finally {
            for (SelectionKey k : selector.keys()) try { k.channel().close(); } catch (IOException ignored) {}
            try { selector.close(); } catch (IOException ignored) {}
        }
    }

    private void accept() throws IOException {
        SocketChannel ch;
        while ((ch = server.accept()) != null) {
            ch.configureBlocking(false);
            ch.setOption(java.net.StandardSocketOptions.TCP_NODELAY, true);
            ch.register(selector, SelectionKey.OP_READ, new Client(ch));
            connections++;
        }
    }

    /** @return true if the client has output to flush */
    private boolean readClient(Client c, ByteBuffer rb) throws IOException {
        rb.clear();
        int n = c.ch.read(rb);
        if (n < 0) { close(c.ch.keyFor(selector)); return false; }
        if (n == 0) return false;
        if (c.len + n > MAX_QUERY_BUF) { close(c.ch.keyFor(selector)); return false; }
        if (c.len + n > c.in.length) c.in = Arrays.copyOf(c.in, Math.max(c.in.length * 2, c.len + n));
        rb.flip(); rb.get(c.in, c.len, n); c.len += n;
        int pos = 0;
        while (pos < c.len && !c.closeAfterWrite) {
            Resp.Parsed p;
            try { p = Resp.parse(c.in, pos, c.len); }
            catch (Resp.ProtocolException e) { Resp.error(c.out, "ERR Protocol error: " + e.getMessage()); c.closeAfterWrite = true; break; }
            if (p.args == null) break;
            pos += p.consumed;
            if (p.args.isEmpty()) continue;
            if (p.args.get(0).equalsIgnoreCase("QUIT")) { Resp.simple(c.out, "OK"); c.closeAfterWrite = true; break; }
            db.execute(p.args, c.out);
            if (c.out.size() > MAX_OUTPUT) { close(c.ch.keyFor(selector)); return false; }
        }
        if (pos > 0) { System.arraycopy(c.in, pos, c.in, 0, c.len - pos); c.len -= pos; }
        if (c.in.length > 1 << 20 && c.len < 1 << 16) c.in = Arrays.copyOf(c.in, 16 * 1024);
        return c.out.size() > 0 || c.closeAfterWrite;
    }

    private void flushClient(Client c, SelectionKey k) throws IOException {
        if (c.pending == null || !c.pending.hasRemaining()) {
            if (c.out.size() == 0) { if (c.closeAfterWrite) close(k); return; }
            c.pending = ByteBuffer.wrap(c.out.toByteArray()); c.out.reset();
        }
        while (c.pending.hasRemaining()) { if (c.ch.write(c.pending) == 0) break; }
        if (c.pending.hasRemaining()) k.interestOps(SelectionKey.OP_READ | SelectionKey.OP_WRITE);
        else {
            k.interestOps(SelectionKey.OP_READ); c.pending = null;
            if (c.out.size() > 0) flushClient(c, k); else if (c.closeAfterWrite) close(k);
        }
    }

    private void close(SelectionKey k) { if (k == null) return; try { k.channel().close(); } catch (IOException ignored) {} k.cancel(); }

    public void await() throws InterruptedException { thread.join(); }

    @Override public void close() throws IOException {
        running = false;
        if (selector != null) selector.wakeup();
        try { if (thread != null) thread.join(5000); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        try { if (server != null) server.close(); } catch (IOException ignored) {}
        if (aof != null) aof.close();
    }

    public static void main(String[] args) throws Exception {
        int port = 6380; Path aofPath = null; Aof.Fsync f = Aof.Fsync.EVERYSEC;
        for (int i = 0; i < args.length; i++) switch (args[i]) {
            case "--port" -> port = Integer.parseInt(args[++i]);
            case "--appendonly" -> aofPath = Path.of(args[++i]);
            case "--fsync" -> f = Aof.Fsync.valueOf(args[++i].toUpperCase());
            default -> { System.err.println("usage: Server [--port N] [--appendonly FILE] [--fsync always|everysec|no]"); System.exit(2); }
        }
        Server s = new Server(port, aofPath, f).start();
        System.out.println("redisj listening on 127.0.0.1:" + s.port + (aofPath != null ? " aof=" + aofPath + " fsync=" + f + " replayed=" + s.aof.replayed : ""));
        Runtime.getRuntime().addShutdownHook(new Thread(() -> { try { s.close(); } catch (IOException ignored) {} }));
        s.await();
        if (s.failure != null) System.exit(1);
    }
}
