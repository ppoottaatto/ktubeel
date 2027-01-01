package ktubeel.stream;

import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Live traffic counters of one local connection, read by the in-game overlay.
 *
 * <p>Baseline counters measure the vanilla TCP bytes the game itself would
 * exchange: the upload side counts bytes read from the local Minecraft socket
 * (vanilla frames, already compressed by the game when compression is on),
 * and the download side is the gateway's cumulative byte count read from the
 * Minecraft server, reported through {@code RecordServerStats}. Wire counters
 * sum the Ktubeel record stream bytes actually sent to and received from the
 * gateway. Neither figure includes KCP/UDP/IP or TCP/IP headers, so the savings
 * shown in the overlay use the same basis as the gateway's {@code saved_wire}
 * figure.</p>
 *
 * <p>{@link #current()} always points at the most recently opened session so
 * the overlay keeps showing the last numbers after a disconnect.</p>
 */
public final class SessionStats {

    private static final AtomicReference<SessionStats> CURRENT = new AtomicReference<>();

    private final String transport;
    private final boolean ktubeel;
    private final long openedAt = System.currentTimeMillis();

    /**
     * Download baseline and the matching record-layer bytes, captured together
     * when a gateway stats record arrives. Keeping the pair makes the two
     * download columns cover exactly the same packets, so a burst of chunk
     * packets cannot look like negative savings just because one counter
     * updated a moment earlier.
     */
    private record RxPair(long vanilla, long wire) {
    }

    /** Cumulative vanilla bytes read from the local Minecraft socket (upload baseline). */
    private final AtomicLong vanillaTx = new AtomicLong();
    private final AtomicReference<RxPair> serverRx = new AtomicReference<>();
    private final AtomicLong wireRx = new AtomicLong();
    private final AtomicLong wireTx = new AtomicLong();
    private final AtomicLong references = new AtomicLong();
    private final AtomicLong referencedBytes = new AtomicLong();

    private volatile ResumableLink link;
    private volatile boolean rawFallback;
    private volatile boolean ended;

    private SessionStats(String transport, boolean ktubeel) {
        this.transport = transport == null || transport.isBlank() ? "Ktubeel" : transport;
        this.ktubeel = ktubeel;
    }

    /** Starts tracking a Ktubeel session and makes it the one the overlay shows. */
    public static SessionStats open(String transport) {
        SessionStats stats = new SessionStats(transport, true);
        CURRENT.set(stats);
        return stats;
    }

    /** Starts tracking a raw passthrough connection (Ktubeel not in use). */
    public static SessionStats openRaw(String transport) {
        SessionStats stats = new SessionStats(transport, false);
        CURRENT.set(stats);
        return stats;
    }

    /** The most recently opened session, or null before the first connection. */
    public static SessionStats current() {
        return CURRENT.get();
    }

    public String transport() {
        return transport;
    }

    public boolean ktubeel() {
        return ktubeel;
    }

    public long openedAt() {
        return openedAt;
    }

    /** Counts bytes read from the local Minecraft socket (vanilla upload bytes). */
    public void addVanillaTx(long n) {
        if (n > 0) {
            vanillaTx.addAndGet(n);
        }
    }

    /**
     * Records the gateway's cumulative vanilla download byte count together
     * with the record-layer bytes read up to that same point in the stream.
     */
    public void recordServerStats(long n) {
        if (n >= 0) {
            serverRx.set(new RxPair(n, wireRx.get()));
        }
    }

    /** True once the gateway reported its vanilla download byte count. */
    public boolean hasServerStats() {
        return serverRx.get() != null;
    }

    public void addWireRx(long n) {
        if (n > 0) {
            wireRx.addAndGet(n);
        }
    }

    public void addWireTx(long n) {
        if (n > 0) {
            wireTx.addAndGet(n);
        }
    }

    /** One referenced payload was delivered instead of its bytes: count it as saved. */
    public void addReference(long payloadBytes) {
        if (payloadBytes > 0) {
            references.incrementAndGet();
            referencedBytes.addAndGet(payloadBytes);
        }
    }

    public void attachLink(ResumableLink link) {
        this.link = link;
    }

    /** True while the physical link is broken and the session is being resumed. */
    public boolean recovering() {
        ResumableLink active = link;
        return active != null && active.recovering();
    }

    public long resumptions() {
        ResumableLink active = link;
        return active == null ? 0 : active.resumptions();
    }

    public boolean rawFallback() {
        return rawFallback;
    }

    /** The connection switched to opaque bytes (encryption), savings no longer apply. */
    public void markRawFallback() {
        rawFallback = true;
    }

    public void finish() {
        ended = true;
    }

    public boolean ended() {
        return ended;
    }

    /** Vanilla download bytes reported by the gateway, or 0 before the first report. */
    public long vanillaRx() {
        RxPair pair = serverRx.get();
        return pair == null ? 0 : pair.vanilla();
    }

    /** Record-layer download bytes paired with the last gateway stats report. */
    public long serverWireRx() {
        RxPair pair = serverRx.get();
        return pair == null ? 0 : pair.wire();
    }

    /** Vanilla upload bytes read from the local Minecraft socket. */
    public long vanillaTx() {
        return vanillaTx.get();
    }

    public long wireRx() {
        return wireRx.get();
    }

    public long wireTx() {
        return wireTx.get();
    }

    public long references() {
        return references.get();
    }

    public long referencedBytes() {
        return referencedBytes.get();
    }
}
