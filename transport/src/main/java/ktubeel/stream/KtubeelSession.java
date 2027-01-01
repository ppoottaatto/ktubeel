package ktubeel.stream;

import java.io.BufferedInputStream;
import java.io.EOFException;
import java.io.FilterInputStream;
import java.io.FilterOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

/**
 * Client endpoint of the Ktubeel stream protocol.
 *
 * <p>It sits between the local Minecraft connection (vanilla TCP bytes, read
 * and written by the game) and the transport to the gateway, and is completely
 * independent of the game: the game keeps using the vanilla protocol and
 * encryption, while this class re-encodes the same packet stream so the gateway
 * can compress and deduplicate it.</p>
 *
 * <p>Lifecycle of one connection:</p>
 * <ol>
 *   <li>send the {@code KTUB} hello with the manifest of hashes the client has
 *       cached on disk, and wait a short time for the gateway's ack;</li>
 *   <li>if both sides support resume, wrap the transport in a
 *       {@link ResumableLink} using the gateway's session token;</li>
 *   <li>forward serverbound frames as raw packet records and decode the
 *       clientbound records, resolving references from the session ring or the
 *       disk cache;</li>
 *   <li>when the backend asks for encryption, forward the Encryption Response
 *       and switch both directions to opaque raw passthrough (the gateway does
 *       the same on its side).</li>
 * </ol>
 *
 * <p>When the peer does not answer the greeting with a {@code KTBA} ack
 * within {@link Ktubeel#HANDSHAKE_TIMEOUT_MS}, {@link NotKtubeelException}
 * is thrown before anything else was written, so the caller can discard this
 * transport and reconnect without the Ktubeel layer.</p>
 */
public final class KtubeelSession {

    /** Shared timer for flushing partially filled uplink batches. */
    private static final ScheduledExecutorService BATCH_SCHEDULER =
            Executors.newSingleThreadScheduledExecutor(task -> {
                Thread thread = new Thread(task, "ktubeel-batch");
                thread.setDaemon(true);
                return thread;
            });

    /** Result of the hello/ack exchange. */
    private static final class Handshake {
        final byte[] token;
        final boolean batch;

        Handshake(byte[] token, boolean batch) {
            this.token = token;
            this.batch = batch;
        }
    }

    /**
     * Thrown when the peer does not speak the Ktubeel protocol (an old
     * gateway, a plain Minecraft server, ...). The caller should close the
     * transport and fall back to raw byte passthrough on a fresh connection.
     */
    public static final class NotKtubeelException extends IOException {
        private static final long serialVersionUID = 1L;

        public NotKtubeelException(String message) {
            super(message);
        }
    }

    private final BufferedInputStream localIn;
    private final OutputStream localOut;
    private final InputStream tunnelIn;
    private final OutputStream tunnelOut;
    private final ResumableLink link;
    private final PayloadCache cache;
    private final Runnable onAbort;
    private final Consumer<String> log;
    private final SessionStats stats;
    private final boolean batch;

    private final McFraming.State framing = new McFraming.State();
    private final SessionRing ring = new SessionRing(Ktubeel.SESSION_RING_BYTES);
    private final ConcurrentHashMap<String, byte[]> sessionPayloads = new ConcurrentHashMap<>();
    private final AtomicBoolean switchPending = new AtomicBoolean();
    private final AtomicBoolean aborted = new AtomicBoolean();

    private KtubeelSession(BufferedInputStream localIn, OutputStream localOut,
                           InputStream tunnelIn, OutputStream tunnelOut, ResumableLink link,
                           PayloadCache cache, Runnable onAbort, Consumer<String> log,
                           SessionStats stats, boolean batch) {
        this.localIn = localIn;
        this.localOut = localOut;
        this.tunnelIn = tunnelIn;
        this.tunnelOut = tunnelOut;
        this.link = link;
        this.cache = cache;
        this.onAbort = onAbort == null ? () -> {
        } : onAbort;
        this.log = log == null ? message -> {
        } : log;
        this.stats = stats;
        this.batch = batch;
    }

    /**
     * Runs one Ktubeel connection over plain streams (no session recovery).
     */
    public static void run(InputStream localIn, OutputStream localOut,
                           InputStream tunnelIn, OutputStream tunnelOut,
                           PayloadCache cache, Runnable onAbort, Consumer<String> log) throws IOException {
        run(localIn, localOut, tunnelIn, tunnelOut, cache, onAbort, log, Ktubeel.HANDSHAKE_TIMEOUT_MS);
    }

    /**
     * Same as {@link #run(InputStream, OutputStream, InputStream, OutputStream,
     * PayloadCache, Runnable, Consumer)} with an explicit handshake timeout.
     *
     * @param handshakeTimeoutMs how long to wait for the gateway's ack, 0 to
     *                           wait without a limit
     */
    public static void run(InputStream localIn, OutputStream localOut,
                           InputStream tunnelIn, OutputStream tunnelOut,
                           PayloadCache cache, Runnable onAbort, Consumer<String> log,
                           long handshakeTimeoutMs) throws IOException {
        LinkTransport transport = new LinkTransport() {
            @Override
            public InputStream in() {
                return tunnelIn;
            }

            @Override
            public OutputStream out() {
                return tunnelOut;
            }

            @Override
            public void close() {
                closeQuietly(tunnelOut);
                closeQuietly(tunnelIn);
            }
        };
        run(localIn, localOut, transport, null, cache, onAbort, log, handshakeTimeoutMs);
    }

    /**
     * Runs one Ktubeel connection over a swappable transport.
     *
     * @param tunnel     the initial physical transport
     * @param reopen     opens replacement transports for resume, or null to
     *                   disable session recovery
     * @param onAbort    called to unblock both directions when one direction ends
     */
    public static void run(InputStream localIn, OutputStream localOut,
                           LinkTransport tunnel, LinkTransport.Opener reopen,
                           PayloadCache cache, Runnable onAbort, Consumer<String> log,
                           long handshakeTimeoutMs) throws IOException {
        run(localIn, localOut, tunnel, reopen, cache, onAbort, log, handshakeTimeoutMs, null);
    }

    /**
     * Same as {@link #run(InputStream, OutputStream, LinkTransport,
     * LinkTransport.Opener, PayloadCache, Runnable, Consumer, long)} with a
     * transport label shown by the in-game overlay (for example
     * {@code "IPv4 P2P"} or {@code "TCP"}).
     */
    public static void run(InputStream localIn, OutputStream localOut,
                           LinkTransport tunnel, LinkTransport.Opener reopen,
                           PayloadCache cache, Runnable onAbort, Consumer<String> log,
                           long handshakeTimeoutMs, String transportLabel) throws IOException {
        SessionStats stats = SessionStats.open(transportLabel);
        try {
            runTracked(localIn, localOut, tunnel, reopen, cache, onAbort, log, handshakeTimeoutMs, stats);
        } finally {
            stats.finish();
        }
    }

    private static void runTracked(InputStream localIn, OutputStream localOut,
                                   LinkTransport tunnel, LinkTransport.Opener reopen,
                                   PayloadCache cache, Runnable onAbort, Consumer<String> log,
                                   long handshakeTimeoutMs, SessionStats stats) throws IOException {
        // Pin the advertised manifest for the whole session: the gateway keeps
        // treating those hashes as known, so cache eviction must not remove
        // them while this connection is alive.
        List<String> manifest = cache == null ? List.of() : cache.manifestAndPin(Ktubeel.MAX_MANIFEST);
        try {
            BufferedInputStream local = new BufferedInputStream(
                    new LocalCountingInput(localIn, stats), 65536);
            KtubeelSession probe = new KtubeelSession(local, localOut, tunnel.in(), tunnel.out(),
                    null, cache, onAbort, log, stats, false);
            boolean batch;
            ResumableLink link;
            if (reopen != null) {
                Handshake hs = probe.handshake(handshakeTimeoutMs, true, manifest);
                batch = hs.batch;
                if (hs.token != null) {
                    link = ResumableLink.client(hs.token, tunnel, reopen, probe.log);
                    stats.attachLink(link);
                } else {
                    // gateway does not support resume: keep using the transport streams
                    link = null;
                }
            } else {
                Handshake hs = probe.handshake(handshakeTimeoutMs, false, manifest);
                batch = hs.batch;
                link = null;
            }
            InputStream trackedIn;
            OutputStream trackedOut;
            if (link != null) {
                trackedIn = new CountingInput(link.input(), stats);
                trackedOut = new CountingOutput(link.output(), stats);
            } else {
                trackedIn = new CountingInput(tunnel.in(), stats);
                trackedOut = new CountingOutput(tunnel.out(), stats);
            }
            probe = new KtubeelSession(local, localOut, trackedIn, trackedOut,
                    link, cache, onAbort, log, stats, batch);
            try {
                probe.serve();
            } finally {
                if (link != null) {
                    link.closeNow();
                } else {
                    closeQuietly(tunnel.in());
                    closeQuietly(tunnel.out());
                }
            }
        } finally {
            if (cache != null) {
                cache.unpin(manifest);
            }
        }
    }

    /** Counts bytes read from the local Minecraft socket (vanilla upload baseline). */
    private static final class LocalCountingInput extends FilterInputStream {
        private final SessionStats stats;

        LocalCountingInput(InputStream in, SessionStats stats) {
            super(in);
            this.stats = stats;
        }

        @Override
        public int read() throws IOException {
            int b = super.read();
            if (b >= 0) {
                stats.addVanillaTx(1);
            }
            return b;
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            int n = super.read(b, off, len);
            if (n > 0) {
                stats.addVanillaTx(n);
            }
            return n;
        }
    }

    /** Counts plain wire bytes read from the tunnel. */
    private static final class CountingInput extends FilterInputStream {
        private final SessionStats stats;

        CountingInput(InputStream in, SessionStats stats) {
            super(in);
            this.stats = stats;
        }

        @Override
        public int read() throws IOException {
            int b = super.read();
            if (b >= 0) {
                stats.addWireRx(1);
            }
            return b;
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            int n = super.read(b, off, len);
            if (n > 0) {
                stats.addWireRx(n);
            }
            return n;
        }
    }

    /** Counts plain wire bytes written to the tunnel. */
    private static final class CountingOutput extends FilterOutputStream {
        private final SessionStats stats;

        CountingOutput(OutputStream out, SessionStats stats) {
            super(out);
            this.stats = stats;
        }

        @Override
        public void write(int b) throws IOException {
            out.write(b);
            stats.addWireTx(1);
        }

        @Override
        public void write(byte[] b, int off, int len) throws IOException {
            out.write(b, off, len);
            stats.addWireTx(len);
        }
    }

    /**
     * Performs the hello/ack exchange on the initial transport.
     *
     * @return the granted resume token (or null) and whether batching is on
     */
    private Handshake handshake(long timeoutMs, boolean requestResume, List<String> manifest)
            throws IOException {
        byte[] hello = new byte[4 + 10 + manifest.size() * 16];
        int p = 0;
        System.arraycopy(Ktubeel.MAGIC_HELLO, 0, hello, p, 4);
        p += 4;
        hello[p++] = (byte) (Ktubeel.PROTOCOL_VERSION >>> 8);
        hello[p++] = (byte) Ktubeel.PROTOCOL_VERSION;
        putU32(hello, p, (requestResume ? Ktubeel.FLAG_RESUME : 0) | Ktubeel.FLAG_BATCH | Ktubeel.FLAG_STATS);
        p += 4;
        putU32(hello, p, manifest.size());
        p += 4;
        for (String hash : manifest) {
            System.arraycopy(Hashes.bytes(hash), 0, hello, p, 16);
            p += 16;
        }
        tunnelOut.write(hello);
        tunnelOut.flush();

        byte[] ack = readAck(timeoutMs);
        for (int i = 0; i < 4; i++) {
            if (ack[i] != Ktubeel.MAGIC_ACK[i]) {
                throw new NotKtubeelException(
                        "ktubeel: the peer did not answer the Ktubeel hello (not a Ktubeel gateway?)");
            }
        }
        int version = ((ack[4] & 0xff) << 8) | (ack[5] & 0xff);
        int flags = ((ack[6] & 0xff) << 24) | ((ack[7] & 0xff) << 16)
                | ((ack[8] & 0xff) << 8) | (ack[9] & 0xff);
        int status = ack[10] & 0xff;
        if (status == Ktubeel.STATUS_VERSION_MISMATCH || version != Ktubeel.PROTOCOL_VERSION) {
            throw new IOException("ktubeel: gateway speaks protocol version " + version
                    + ", this client speaks version " + Ktubeel.PROTOCOL_VERSION);
        }
        if (status == Ktubeel.STATUS_MANIFEST_TOO_LARGE) {
            throw new IOException("ktubeel: gateway rejected the cache manifest (too large)");
        }
        if (status == Ktubeel.STATUS_BACKEND_UNAVAILABLE) {
            throw new IOException("ktubeel: gateway cannot reach the Minecraft server");
        }
        if (status != Ktubeel.STATUS_OK) {
            throw new IOException("ktubeel: gateway refused the session (status " + status + ")");
        }
        byte[] token = null;
        if (requestResume && (flags & Ktubeel.FLAG_RESUME) != 0) {
            token = new byte[16];
            McFraming.readFully(tunnelIn, token, 0, token.length);
        }
        boolean batch = (flags & Ktubeel.FLAG_BATCH) != 0;
        log.accept("ktubeel: session accepted, manifest=" + manifest.size()
                + (token != null ? ", resume=true" : "")
                + (batch ? ", batch=true" : ""));
        return new Handshake(token, batch);
    }

    private byte[] readAck(long timeoutMs) throws IOException {
        byte[] ack = new byte[11];
        if (timeoutMs <= 0) {
            McFraming.readFully(tunnelIn, ack, 0, ack.length);
            return ack;
        }
        IOException[] failure = new IOException[1];
        // The read runs on a helper thread so the same timeout logic works for
        // both KCP streams and plain TCP sockets; closing the transport in the
        // fallback path unblocks it.  The transport must not be wrapped in a
        // buffered stream here: bytes after the ack belong to the session.
        Thread reader = new Thread(() -> {
            try {
                McFraming.readFully(tunnelIn, ack, 0, ack.length);
            } catch (IOException e) {
                failure[0] = e;
            }
        }, "ktubeel-ack");
        reader.setDaemon(true);
        reader.start();
        try {
            reader.join(timeoutMs);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("ktubeel: interrupted while waiting for the gateway ack");
        }
        if (reader.isAlive()) {
            throw new NotKtubeelException(
                    "ktubeel: the peer did not answer the Ktubeel hello within " + timeoutMs + " ms");
        }
        if (failure[0] != null) {
            throw new NotKtubeelException(
                    "ktubeel: the peer did not answer the Ktubeel hello (" + failure[0].getMessage() + ")");
        }
        return ack;
    }

    private void serve() throws IOException {
        Thread up = new Thread(this::uplink, "ktubeel-up");
        up.setDaemon(true);
        up.start();
        IOException failure = null;
        try {
            downlink();
        } catch (IOException e) {
            if (!aborted.get()) {
                failure = e;
            }
        } finally {
            abort();
        }
        if (failure != null) {
            throw failure;
        }
    }

    private void uplink() {
        Records.Writer writer = new Records.Writer(tunnelOut);
        BatchUplink batcher = batch ? new BatchUplink(writer, tunnelOut) : null;
        try {
            while (!aborted.get()) {
                byte[] payload;
                try {
                    // The compression mode is sampled after the frame arrived:
                    // the client may switch to compressed framing while this
                    // thread is blocked waiting for its next frame.
                    payload = McFraming.readFrame(localIn, framing);
                } catch (IOException localEnd) {
                    if (link != null && !aborted.get()) {
                        // A clean local close (player leaves) should end the
                        // session on the gateway instead of starting recovery.
                        try {
                            if (batcher != null) {
                                batcher.flush();
                            }
                            writer.writeRecord(Ktubeel.RECORD_BYE);
                            tunnelOut.flush();
                            link.closeGraceful(2000L);
                        } catch (IOException ignored) {
                            // best effort; the gateway will time out otherwise
                        }
                    }
                    if (batcher != null) {
                        batcher.cancel();
                    }
                    abort();
                    return;
                }
                framing.observeServerbound(payload, 0, payload.length);
                boolean encryptionResponse = switchPending.get() && isEncryptionResponse(payload);
                if (batcher != null) {
                    batcher.addRaw(payload, 0, payload.length);
                } else {
                    writer.writeRecord(Ktubeel.RECORD_RAW_PACKET, payload, 0, payload.length);
                    tunnelOut.flush();
                }
                if (encryptionResponse) {
                    if (batcher != null) {
                        batcher.flush();
                    }
                    writer.writeRecord(Ktubeel.RECORD_RAW_SWITCH);
                    tunnelOut.flush();
                    if (batcher != null) {
                        batcher.cancel();
                    }
                    if (link != null) {
                        link.disableRecovery();
                    }
                    stats.markRawFallback();
                    log.accept("ktubeel: encryption response sent, switching to raw passthrough");
                    copy(localIn, tunnelOut);
                    abort();
                    return;
                }
            }
        } catch (IOException e) {
            if (batcher != null) {
                batcher.cancel();
            }
            // Link closed or local side closed.
            abort();
        }
    }

    private byte[] readRecordResilient(Records.Reader reader) throws IOException {
        while (true) {
            try {
                byte[] record = reader.readRecord();
                if (link != null) {
                    link.commitRead(reader.bytesRead());
                }
                return record;
            } catch (IOException e) {
                if (link != null && e instanceof ResumableLink.LinkInterruptedException) {
                    link.awaitRecovered();
                    continue;
                }
                throw e;
            }
        }
    }

    private void downlink() throws IOException {
        Records.Reader reader = new Records.Reader(tunnelIn);
        while (true) {
            byte[] record;
            try {
                record = readRecordResilient(reader);
            } catch (EOFException e) {
                return;
            } catch (IOException e) {
                if (aborted.get()) {
                    return;
                }
                throw e;
            }
            int type = record[0] & 0xff;
            if (type == (Ktubeel.RECORD_RAW_PACKET & 0xff)) {
                if (!deliverRawPacket(record, 1, record.length - 1)) {
                    return;
                }
            } else if (type == (Ktubeel.RECORD_REF & 0xff)) {
                deliverReference(record, 1);
            } else if (type == (Ktubeel.RECORD_BATCH & 0xff)) {
                if (!batch) {
                    throw new IOException("ktubeel: unexpected batch record");
                }
                if (record.length == 1) {
                    throw new IOException("ktubeel: empty batch record");
                }
                int p = 1;
                while (p < record.length) {
                    if (p + 5 > record.length) {
                        throw new IOException("ktubeel: truncated batch entry");
                    }
                    int subType = record[p] & 0xff;
                    long len = Records.getU32(record, p + 1);
                    p += 5;
                    if (len < 0 || len > record.length - p) {
                        throw new IOException("ktubeel: invalid batch entry length " + len);
                    }
                    int bodyLen = (int) len;
                    if (subType == (Ktubeel.RECORD_RAW_PACKET & 0xff)) {
                        if (!deliverRawPacket(record, p, bodyLen)) {
                            return;
                        }
                    } else if (subType == (Ktubeel.RECORD_REF & 0xff)) {
                        if (bodyLen != 16) {
                            throw new IOException("ktubeel: malformed reference entry");
                        }
                        deliverReference(record, p);
                    } else {
                        throw new IOException("ktubeel: invalid batch entry type " + subType);
                    }
                    p += bodyLen;
                }
            } else if (type == (Ktubeel.RECORD_SERVER_STATS & 0xff)) {
                if (record.length != 9) {
                    throw new IOException("ktubeel: malformed server stats record");
                }
                long vanillaWire = 0;
                for (int i = 1; i < 9; i++) {
                    vanillaWire = (vanillaWire << 8) | (record[i] & 0xff);
                }
                if (vanillaWire < 0) {
                    throw new IOException("ktubeel: invalid server stats value");
                }
                stats.recordServerStats(vanillaWire);
            } else if (type == (Ktubeel.RECORD_BYE & 0xff)) {
                // The gateway closed the Minecraft connection cleanly.
                return;
            } else {
                throw new IOException("ktubeel: unexpected record type " + type);
            }
        }
    }

    /**
     * Delivers one clientbound packet payload to the game.
     *
     * @return false when encryption was requested and the stream switched to
     *         opaque bytes, so the caller must stop reading records
     */
    private boolean deliverRawPacket(byte[] buf, int off, int len) throws IOException {
        // The mode in effect for THIS frame is the mode before its own effect
        // (a Set Compression frame is itself uncompressed).
        boolean compression = framing.compression();
        int threshold = framing.threshold();
        boolean encryptionRequest = framing.observe(buf, off, len);
        if (encryptionRequest) {
            switchPending.set(true);
        }
        if (framing.loginDone() && PayloadCache.isCacheable(len)) {
            remember(buf, off, len);
        }
        McFraming.writeFrame(localOut, compression, threshold, buf, off, len);
        localOut.flush();
        if (encryptionRequest) {
            if (link != null) {
                link.disableRecovery();
            }
            stats.markRawFallback();
            log.accept("ktubeel: encryption requested, switching to raw passthrough");
            copy(tunnelIn, localOut);
            return false;
        }
        return true;
    }

    private void deliverReference(byte[] buf, int off) throws IOException {
        String hash = Hashes.fromBytes(buf, off);
        byte[] payload = sessionPayloads.get(hash);
        if (payload == null && cache != null) {
            payload = cache.get(hash);
        }
        if (payload == null) {
            throw new IOException("ktubeel: gateway referenced a packet that is not cached: " + hash);
        }
        stats.addReference(payload.length);
        boolean compression = framing.compression();
        int threshold = framing.threshold();
        framing.observe(payload, 0, payload.length);
        McFraming.writeFrame(localOut, compression, threshold, payload, 0, payload.length);
        localOut.flush();
    }

    /**
     * Coalesces small serverbound packets into RecordBatch records so their
     * record headers and DEFLATE streams are shared. A partially filled batch
     * is flushed after {@link Ktubeel#BATCH_DELAY_MS}.
     */
    private final class BatchUplink {
        private final Records.Writer writer;
        private final OutputStream out;
        private byte[] pending = new byte[512];
        private int pendingLen;
        private ScheduledFuture<?> timer;
        private IOException error;
        private boolean closed;

        BatchUplink(Records.Writer writer, OutputStream out) {
            this.writer = writer;
            this.out = out;
        }

        void addRaw(byte[] payload, int off, int len) throws IOException {
            synchronized (this) {
                if (error != null) {
                    throw error;
                }
                if (closed) {
                    throw new IOException("ktubeel: batch stream closed");
                }
                int entrySize = 5 + len;
                if (1 + entrySize > Ktubeel.BATCH_MAX_PLAIN) {
                    flushLocked();
                    writer.writeRecord(Ktubeel.RECORD_RAW_PACKET, payload, off, len);
                    out.flush();
                    return;
                }
                if (pendingLen > 0 && 1 + pendingLen + entrySize > Ktubeel.BATCH_MAX_PLAIN) {
                    flushLocked();
                }
                ensureCapacity(pendingLen + entrySize);
                pending[pendingLen++] = Ktubeel.RECORD_RAW_PACKET;
                pending[pendingLen++] = (byte) (len >>> 24);
                pending[pendingLen++] = (byte) (len >>> 16);
                pending[pendingLen++] = (byte) (len >>> 8);
                pending[pendingLen++] = (byte) len;
                System.arraycopy(payload, off, pending, pendingLen, len);
                pendingLen += len;
                if (1 + pendingLen >= Ktubeel.BATCH_MAX_PLAIN) {
                    flushLocked();
                    return;
                }
                // Batch only packets that are already queued behind this one.
                // If nothing else is waiting in the local socket, flushing now
                // keeps interactive latency at zero; a lone packet otherwise
                // sat behind a timer for up to BATCH_DELAY_MS.
                if (localIn.available() <= 0) {
                    flushLocked();
                    return;
                }
                if (timer == null) {
                    timer = BATCH_SCHEDULER.schedule(this::onTimer,
                            Ktubeel.BATCH_DELAY_MS, TimeUnit.MILLISECONDS);
                }
            }
        }

        private void onTimer() {
            synchronized (this) {
                timer = null;
                if (error != null || closed) {
                    return;
                }
                try {
                    flushLocked();
                } catch (IOException e) {
                    error = e;
                }
            }
        }

        void flush() throws IOException {
            synchronized (this) {
                if (error != null) {
                    throw error;
                }
                flushLocked();
                out.flush();
            }
        }

        void cancel() {
            synchronized (this) {
                closed = true;
                if (timer != null) {
                    timer.cancel(false);
                    timer = null;
                }
            }
        }

        private void flushLocked() throws IOException {
            if (timer != null) {
                timer.cancel(false);
                timer = null;
            }
            if (pendingLen == 0) {
                return;
            }
            byte[] plain = new byte[1 + pendingLen];
            plain[0] = Ktubeel.RECORD_BATCH;
            System.arraycopy(pending, 0, plain, 1, pendingLen);
            pendingLen = 0;
            writer.writeRecord(plain);
            out.flush();
        }

        private void ensureCapacity(int needed) {
            if (pending.length >= needed) {
                return;
            }
            int size = pending.length;
            while (size < needed) {
                size *= 2;
            }
            pending = Arrays.copyOf(pending, size);
        }
    }

    private void remember(byte[] buf, int off, int len) {
        String hash = Hashes.of(buf, off, len);
        byte[] payload = Arrays.copyOfRange(buf, off, off + len);
        List<String> evicted = ring.add(hash, len);
        for (String old : evicted) {
            if (!old.equals(hash)) {
                sessionPayloads.remove(old);
            }
        }
        if (ring.has(hash)) {
            sessionPayloads.put(hash, payload);
        }
        if (cache != null) {
            cache.put(hash, payload, 0, payload.length);
        }
    }

    private void abort() {
        if (aborted.compareAndSet(false, true)) {
            try {
                onAbort.run();
            } catch (RuntimeException ignored) {
                // best effort
            }
            if (link != null) {
                link.closeNow();
            }
        }
    }

    private static void copy(InputStream in, OutputStream out) {
        byte[] buf = new byte[32 * 1024];
        try {
            int n;
            while ((n = in.read(buf)) >= 0) {
                if (n > 0) {
                    out.write(buf, 0, n);
                    out.flush();
                }
            }
        } catch (IOException ignored) {
            // connection closed
        }
    }

    /**
     * True when payload is a login-state Encryption Response: serverbound
     * packet id 0x01 in login state, the same in every version since 1.7.
     */
    static boolean isEncryptionResponse(byte[] payload) {
        if (payload.length == 0) {
            return false;
        }
        int id = 0;
        int shift = 0;
        for (int i = 0; i < payload.length && i < 5; i++) {
            int b = payload[i] & 0xff;
            id |= (b & 0x7f) << shift;
            if ((b & 0x80) == 0) {
                return id == 0x01;
            }
            shift += 7;
        }
        return false;
    }

    private static void putU32(byte[] b, int off, int value) {
        b[off] = (byte) (value >>> 24);
        b[off + 1] = (byte) (value >>> 16);
        b[off + 2] = (byte) (value >>> 8);
        b[off + 3] = (byte) value;
    }

    private static void closeQuietly(java.io.Closeable closeable) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (IOException ignored) {
            // nothing to do
        }
    }
}
