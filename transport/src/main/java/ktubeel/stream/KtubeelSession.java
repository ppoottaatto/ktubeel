package ktubeel.stream;

import java.io.BufferedInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

/**
 * Client endpoint of the Ktubeel stream protocol.
 *
 * <p>It sits between the local Minecraft connection (vanilla TCP bytes, read
 * and written by the game) and the tunnel stream (KCP), and is completely
 * independent of the game: the game keeps using the vanilla protocol and
 * encryption, while this class re-encodes the same packet stream so the gateway
 * can compress and deduplicate it.</p>
 *
 * <p>Lifecycle of one connection:</p>
 * <ol>
 *   <li>send the {@code KTUB} hello with the manifest of hashes the client has
 *       cached on disk, and check the gateway's ack;</li>
 *   <li>forward serverbound frames as raw packet records and decode the
 *       clientbound records, resolving references from the session ring or the
 *       disk cache;</li>
 *   <li>when the backend asks for encryption, forward the Encryption Response
 *       and switch both directions to opaque raw passthrough (the gateway does
 *       the same on its side).</li>
 * </ol>
 */
public final class KtubeelSession {

    private final BufferedInputStream localIn;
    private final OutputStream localOut;
    private final BufferedInputStream tunnelIn;
    private final OutputStream tunnelOut;
    private final PayloadCache cache;
    private final Runnable onAbort;
    private final Consumer<String> log;

    private final McFraming.State framing = new McFraming.State();
    private final SessionRing ring = new SessionRing(Ktubeel.SESSION_RING_BYTES);
    private final ConcurrentHashMap<String, byte[]> sessionPayloads = new ConcurrentHashMap<>();
    private final AtomicBoolean switchPending = new AtomicBoolean();
    private final AtomicBoolean aborted = new AtomicBoolean();

    private KtubeelSession(BufferedInputStream localIn, OutputStream localOut,
                           BufferedInputStream tunnelIn, OutputStream tunnelOut,
                           PayloadCache cache, Runnable onAbort, Consumer<String> log) {
        this.localIn = localIn;
        this.localOut = localOut;
        this.tunnelIn = tunnelIn;
        this.tunnelOut = tunnelOut;
        this.cache = cache;
        this.onAbort = onAbort == null ? () -> {
        } : onAbort;
        this.log = log == null ? message -> {
        } : log;
    }

    /**
     * Runs one Ktubeel connection until either side closes.
     *
     * @param localIn    bytes from the local Minecraft client
     * @param localOut   bytes towards the local Minecraft client
     * @param tunnelIn   bytes from the tunnel stream
     * @param tunnelOut  bytes towards the tunnel stream
     * @param cache      disk payload cache, or null for an in-memory session only
     * @param onAbort    called to unblock both directions when one direction ends
     * @param log        diagnostics sink, may be null
     */
    public static void run(InputStream localIn, OutputStream localOut,
                           InputStream tunnelIn, OutputStream tunnelOut,
                           PayloadCache cache, Runnable onAbort, Consumer<String> log) throws IOException {
        BufferedInputStream local = new BufferedInputStream(localIn, 65536);
        BufferedInputStream tunnel = new BufferedInputStream(tunnelIn, 65536);
        KtubeelSession session = new KtubeelSession(local, localOut, tunnel, tunnelOut, cache, onAbort, log);
        session.handshake();
        session.serve();
    }

    private void handshake() throws IOException {
        List<String> manifest = cache == null ? List.of() : cache.manifest(Ktubeel.MAX_MANIFEST);
        byte[] hello = new byte[4 + 10 + manifest.size() * 16];
        int p = 0;
        System.arraycopy(Ktubeel.MAGIC_HELLO, 0, hello, p, 4);
        p += 4;
        hello[p++] = (byte) (Ktubeel.PROTOCOL_VERSION >>> 8);
        hello[p++] = (byte) Ktubeel.PROTOCOL_VERSION;
        // flags (u32) = 0
        p += 4;
        putU32(hello, p, manifest.size());
        p += 4;
        for (String hash : manifest) {
            System.arraycopy(Hashes.bytes(hash), 0, hello, p, 16);
            p += 16;
        }
        tunnelOut.write(hello);
        tunnelOut.flush();

        byte[] ack = new byte[11];
        McFraming.readFully(tunnelIn, ack, 0, ack.length);
        for (int i = 0; i < 4; i++) {
            if (ack[i] != Ktubeel.MAGIC_ACK[i]) {
                throw new IOException("ktubeel: the gateway did not answer the Ktubeel hello; "
                        + "is ktubeeld running there and is this address using a Ktubeel scheme?");
            }
        }
        int version = ((ack[4] & 0xff) << 8) | (ack[5] & 0xff);
        int status = ack[10] & 0xff;
        if (status == Ktubeel.STATUS_VERSION_MISMATCH || version != Ktubeel.PROTOCOL_VERSION) {
            throw new IOException("ktubeel: gateway speaks protocol version " + version
                    + ", this client speaks version " + Ktubeel.PROTOCOL_VERSION);
        }
        if (status == Ktubeel.STATUS_MANIFEST_TOO_LARGE) {
            throw new IOException("ktubeel: gateway rejected the cache manifest (too large)");
        }
        if (status != Ktubeel.STATUS_OK) {
            throw new IOException("ktubeel: gateway refused the session (status " + status + ")");
        }
        log.accept("ktubeel: session accepted, manifest=" + manifest.size());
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
        try {
            while (!aborted.get()) {
                // The compression mode is sampled after the frame arrived: the
                // client may switch to compressed framing while this thread is
                // blocked waiting for its next frame.
                byte[] payload = McFraming.readFrame(localIn, framing);
                framing.observeServerbound(payload, 0, payload.length);
                writer.writeRecord(Ktubeel.RECORD_RAW_PACKET, payload, 0, payload.length);
                tunnelOut.flush();
                if (switchPending.get() && isEncryptionResponse(payload)) {
                    writer.writeRecord(Ktubeel.RECORD_RAW_SWITCH);
                    tunnelOut.flush();
                    if (log != null) {
                        log.accept("ktubeel: encryption response sent, switching to raw passthrough");
                    }
                    copy(localIn, tunnelOut);
                    abort();
                    return;
                }
            }
        } catch (IOException e) {
            // Local side closed or the tunnel went away.
            abort();
        }
    }

    private void downlink() throws IOException {
        Records.Reader reader = new Records.Reader(tunnelIn);
        while (true) {
            byte[] record;
            try {
                record = reader.readRecord();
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
                int len = record.length - 1;
                // The mode in effect for THIS frame is the mode before its own
                // effect (a Set Compression frame is itself uncompressed).
                boolean compression = framing.compression();
                int threshold = framing.threshold();
                boolean encryptionRequest = framing.observe(record, 1, len);
                if (encryptionRequest) {
                    switchPending.set(true);
                }
                if (framing.loginDone() && PayloadCache.isCacheable(len)) {
                    remember(record, 1, len);
                }
                McFraming.writeFrame(localOut, compression, threshold, record, 1, len);
                localOut.flush();
                if (encryptionRequest) {
                    if (log != null) {
                        log.accept("ktubeel: encryption requested, switching to raw passthrough");
                    }
                    copy(tunnelIn, localOut);
                    return;
                }
            } else if (type == (Ktubeel.RECORD_REF & 0xff)) {
                if (record.length != 1 + 16) {
                    throw new IOException("ktubeel: malformed reference record");
                }
                String hash = Hashes.fromBytes(record, 1);
                byte[] payload = sessionPayloads.get(hash);
                if (payload == null && cache != null) {
                    payload = cache.get(hash);
                }
                if (payload == null) {
                    throw new IOException("ktubeel: gateway referenced a packet that is not cached: " + hash);
                }
                boolean compression = framing.compression();
                int threshold = framing.threshold();
                framing.observe(payload, 0, payload.length);
                McFraming.writeFrame(localOut, compression, threshold, payload, 0, payload.length);
                localOut.flush();
            } else {
                throw new IOException("ktubeel: unexpected record type " + type);
            }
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
}
