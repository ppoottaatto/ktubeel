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

    /** Cumulative vanilla bytes read from the local Minecraft socket (upload baseline). */
    private final AtomicLong vanillaTx = new AtomicLong();
    /** Gateway reported cumulative vanilla bytes read from the server; -1 until known. */
    private final AtomicLong serverVanillaRx = new AtomicLong(-1);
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

    /** Records the gateway's cumulative vanilla download byte count. */
    public void setServerVanillaRx(long n) {
        if (n >= 0) {
            serverVanillaRx.set(n);
        }
    }

    /** True once the gateway reported its vanilla download byte count. */
    public boolean hasServerStats() {
        return serverVanillaRx.get() >= 0;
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
        long value = serverVanillaRx.get();
        return value < 0 ? 0 : value;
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
