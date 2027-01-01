package ktubeel.stream;

/**
 * Constants of the Ktubeel stream protocol (version 1).
 *
 * <p>Ktubeel runs on top of any reliable byte stream: the tunnel's KCP
 * channel (authenticated and encrypted) or a plain TCP connection to the
 * gateway's {@code -port-tcp} listener. The gateway ({@code ktubeeld}) opens
 * one Minecraft server connection per channel and re-encodes the vanilla
 * packet stream:</p>
 *
 * <ul>
 *   <li>packets are grouped into records compressed with raw DEFLATE and a
 *       shared 32 KiB dictionary made of the previous plaintext, so repeated
 *       patterns across packet boundaries compress;</li>
 *   <li>a clientbound packet whose payload was already sent (or is offered in
 *       the client's content-hash manifest, backed by an on-disk payload cache)
 *       is replaced by a 16 byte reference;</li>
 *   <li>login-phase packets are never cached, and a backend that asks for
 *       encryption makes both sides switch to opaque raw bytes right after the
 *       encryption response.</li>
 * </ul>
 *
 * <p>The protocol is version agnostic: the only Minecraft packet ids the
 * gateway interprets are the clientbound login packets (Encryption Request
 * 0x01, Login Success 0x02, Set Compression 0x03), which kept those ids across
 * every Java Edition version since 1.7.</p>
 */
public final class Ktubeel {

    private Ktubeel() {
    }

    /** First four bytes a Ktubeel client sends on a fresh channel. */
    public static final byte[] MAGIC_HELLO = {'K', 'T', 'U', 'B'};
    /** First four bytes of the gateway's answer. */
    public static final byte[] MAGIC_ACK = {'K', 'T', 'B', 'A'};

    /** Protocol version carried in the hello and the ack. */
    public static final int PROTOCOL_VERSION = 1;

    /** Hello flag: the client asks for a resumable session and understands a token ack. */
    public static final int FLAG_RESUME = 1;

    /**
     * Hello/ack capability flag for batched records. Negotiated independently
     * of {@link #FLAG_RESUME}; peers that do not set it keep exchanging one
     * record per packet.
     */
    public static final int FLAG_BATCH = 2;

    /**
     * Hello/ack capability flag for periodic server traffic updates: the
     * gateway reports its cumulative vanilla wire bytes read from the
     * Minecraft server so the overlay can show an honest baseline.
     */
    public static final int FLAG_STATS = 4;

    /** Bound of one RecordBatch plaintext; small packets are packed until this or the delay. */
    public static final int BATCH_MAX_PLAIN = 16 << 10;
    /** Delay before a partially filled batch is sent. */
    public static final long BATCH_DELAY_MS = 4L;

    /** Resume preface magic bytes (client request / gateway ack). */
    public static final byte[] MAGIC_RESUME_REQ = {'K', 'T', 'U', 'R'};
    public static final byte[] MAGIC_RESUME_ACK = {'K', 'T', 'R', 'A'};
    public static final int RESUME_VERSION = 1;
    public static final int RESUME_OK = 0;
    public static final int RESUME_UNKNOWN = 1;
    public static final int RESUME_HISTORY = 2;
    public static final int RESUME_BAD_VERSION = 3;
    public static final int RESUME_STALE = 4;
    public static final int RESUME_INTERNAL = 5;

    /**
     * How long the client waits for the gateway's hello ack before treating
     * the peer as a non-Ktubeel endpoint and falling back to raw bytes.
     */
    public static final long HANDSHAKE_TIMEOUT_MS = 1500;

    /** Largest number of cached payload hashes a client may offer. */
    public static final int MAX_MANIFEST = 2048;
    /** Size range of clientbound payloads eligible for the content cache. */
    public static final int MIN_CACHE_PACKET = 256;
    public static final int MAX_CACHE_PACKET = 4 << 20;
    /** Size of the deterministic per-session ring, in payload bytes. */
    public static final int SESSION_RING_BYTES = 8 << 20;

    /** Record types; the first byte of every record plaintext. */
    public static final byte RECORD_RAW_PACKET = 0x01;
    public static final byte RECORD_REF = 0x02;
    public static final byte RECORD_RAW_SWITCH = 0x03;
    public static final byte RECORD_BYE = 0x04;
    /** Carries several raw packet / reference entries in one compressed record. */
    public static final byte RECORD_BATCH = 0x05;
    /** Gateway → client: cumulative vanilla wire bytes read from the Minecraft server. */
    public static final byte RECORD_SERVER_STATS = 0x06;

    /** Shared DEFLATE dictionary size. */
    public static final int HISTORY_SIZE = 32768;
    /** Bound for one record plaintext and one vanilla frame payload. */
    public static final int MAX_RECORD_PLAIN = 16 << 20;
    public static final int MAX_FRAME = 16 << 20;

    /** Ack status codes. */
    public static final int STATUS_OK = 0;
    public static final int STATUS_VERSION_MISMATCH = 1;
    public static final int STATUS_MANIFEST_TOO_LARGE = 2;
    /** Gateway could not dial the Minecraft server for a fresh session. */
    public static final int STATUS_BACKEND_UNAVAILABLE = 3;
}
