package ktubeel.stream;

import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Live traffic counters of one local connection, read by the in-game overlay.
 *
 * <p>Baseline counters sum the Minecraft packet payload bytes exchanged with
 * the game over its loopback TCP connection: that is what a vanilla connection
 * would carry (minus the per-frame length prefixes). Wire counters sum the
 * Ktubeel record stream bytes actually sent to and received from the gateway.
 * Neither figure includes KCP/UDP/IP or TCP/IP headers, so the savings shown in
 * the overlay use the same basis as the gateway's {@code saved_wire} figure.</p>
 *
 * <p>{@link #current()} always points at the most recently opened session so
 * the overlay keeps showing the last numbers after a disconnect.</p>
 */
public final class SessionStats {

    private static final AtomicReference<SessionStats> CURRENT = new AtomicReference<>();

    private final String transport;
    private final boolean ktubeel;
    private final long openedAt = System.currentTimeMillis();

    private final AtomicLong baselineRx = new AtomicLong();
    private final AtomicLong baselineTx = new AtomicLong();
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

    public void addBaselineRx(long n) {
        if (n > 0) {
            baselineRx.addAndGet(n);
        }
    }

    public void addBaselineTx(long n) {
        if (n > 0) {
            baselineTx.addAndGet(n);
        }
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

    public long baselineRx() {
        return baselineRx.get();
    }

    public long baselineTx() {
        return baselineTx.get();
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
