package redisj;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.*;
import java.util.List;

/** Append-only file: every write command is logged in RESP form; replayed on startup; compacted by rewrite. */
public final class Aof implements AutoCloseable {
    public enum Fsync { ALWAYS, EVERYSEC, NO }

    private final Path path;
    private final Fsync policy;
    private FileChannel ch;
    private final ByteArrayOutputStream buf = new ByteArrayOutputStream(8192);
    private long lastSync = System.currentTimeMillis();
    private boolean dirtySinceSync;
    public long replayed, truncatedBytes;

    public Aof(Path path, Fsync policy) throws IOException {
        this.path = path; this.policy = policy;
        ch = FileChannel.open(path, StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.APPEND);
    }

    /**
     * Replay the file into db. Two different situations, handled differently (same distinction Redis makes):
     * - TORN TAIL: the file ends in the middle of a record (crash during write). The incomplete bytes were never
     *   acknowledged, so they are cut off and startup continues.
     * - CORRUPTION: a complete-looking record is malformed, is not a RESP array, or fails when replayed. Nothing is
     *   truncated or modified; startup is refused so a human decides. Silently dropping everything after a bad
     *   record would lose acknowledged data.
     */
    public void load(Db db) throws IOException {
        byte[] all = Files.readAllBytes(path);
        int pos = 0;
        ByteArrayOutputStream sink = new ByteArrayOutputStream();
        while (pos < all.length) {
            if (all[pos] != '*') throw new IOException("AOF corrupted at byte offset " + pos + ": record does not start with '*'. Refusing to start; file untouched.");
            Resp.Parsed p;
            try { p = Resp.parse(all, pos, all.length); }
            catch (Resp.ProtocolException e) { throw new IOException("AOF corrupted at byte offset " + pos + ": " + e.getMessage() + ". Refusing to start; file untouched."); }
            if (p.args == null) break; // incomplete final record = torn tail
            sink.reset();
            db.execute(p.args, sink);
            if (sink.size() > 0 && sink.toByteArray()[0] == '-')
                throw new IOException("AOF record at byte offset " + pos + " failed on replay (" + sink.toString(java.nio.charset.StandardCharsets.ISO_8859_1).trim() + "). Refusing to start; file untouched.");
            pos += p.consumed; replayed++;
        }
        if (pos < all.length) {
            truncatedBytes = all.length - pos;
            ch.close();
            try (FileChannel t = FileChannel.open(path, StandardOpenOption.WRITE)) { t.truncate(pos); t.force(true); }
            ch = FileChannel.open(path, StandardOpenOption.WRITE, StandardOpenOption.APPEND);
        }
    }

    public void append(List<String> cmd) { Resp.command(buf, cmd); }

    /** Write buffered commands. Called once per event-loop batch (group commit), before replies are sent. */
    public void flush(long now) throws IOException {
        if (buf.size() > 0) {
            ByteBuffer bb = ByteBuffer.wrap(buf.toByteArray());
            while (bb.hasRemaining()) ch.write(bb);
            buf.reset(); dirtySinceSync = true;
        }
        if (dirtySinceSync && (policy == Fsync.ALWAYS || (policy == Fsync.EVERYSEC && now - lastSync >= 1000))) {
            ch.force(false); dirtySinceSync = false; lastSync = now;
        }
    }

    /** Compact: write a fresh file from the live dataset, fsync, atomically replace. */
    public void rewrite(Db db) throws IOException {
        Path tmp = path.resolveSibling(path.getFileName() + ".rewrite");
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (FileChannel t = FileChannel.open(tmp, StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
            db.snapshot(cmd -> {
                Resp.command(out, cmd);
                if (out.size() > (1 << 20)) { try { t.write(ByteBuffer.wrap(out.toByteArray())); } catch (IOException e) { throw new java.io.UncheckedIOException(e); } out.reset(); }
            });
            t.write(ByteBuffer.wrap(out.toByteArray()));
            t.force(true);
        }
        buf.reset(); // snapshot already contains everything buffered
        // Atomic replace FIRST (old channel and old file stay valid if this throws), then switch channels.
        Files.move(tmp, path, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        try (FileChannel dir = FileChannel.open(path.toAbsolutePath().getParent(), StandardOpenOption.READ)) { dir.force(true); } catch (IOException ignored) { /* not supported on every OS */ }
        ch.close();
        ch = FileChannel.open(path, StandardOpenOption.WRITE, StandardOpenOption.APPEND);
        dirtySinceSync = false; lastSync = System.currentTimeMillis();
    }

    public long fileSize() throws IOException { return ch.size(); }
    @Override public void close() throws IOException { flush(Long.MAX_VALUE); if (policy != Fsync.NO) ch.force(false); ch.close(); }
}
