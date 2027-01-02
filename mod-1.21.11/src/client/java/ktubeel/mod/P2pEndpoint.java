package ktubeel.mod;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import ktubeel.net.Addresses;
import ktubeel.net.LoopbackBridge;
import ktubeel.net.P2pClient;
import ktubeel.net.Rendezvous;
import ktubeel.net.RendezvousManager;
import ktubeel.stream.Ktubeel;
import ktubeel.stream.PayloadCache;
import net.fabricmc.loader.api.FabricLoader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Owns the P2P connections to the servers the player has entries for.
 *
 * <p>Address forms handled here, all parsed by {@link Addresses}:</p>
 *
 * <ul>
 *   <li>{@code p2p:<secret>} - discover the peer through the rendezvous and
 *       punch;</li>
 *   <li>{@code p2p:{host:port}{host2:port}} - the same, but over self-hosted
 *       signalling servers (a {@code ktubeeld} started with {@code -signal-port})
 *       instead of the public MQTT / ntfy transports;</li>
 *   <li>{@code udp:host:port[#secret]} - connect straight to a known endpoint,
 *       no rendezvous and no punching;</li>
 *   <li>{@code tcp:host:port} - plain TCP to an explicit endpoint;</li>
 *   <li>{@code tcp:<secret>} - learn the peer's public IPv6 endpoint and use a
 *       plain TCP connection;</li>
 *   <li>a bare {@code host[:port]} entry races the UDP tunnel against TCP and
 *       keeps whichever answers first; the TCP side connects straight to the
 *       server unless a background probe has identified it as a Ktubeel gateway,
 *       in which case it goes through a loopback bridge and gets the record
 *       layer too.</li>
 * </ul>
 *
 * <p>Tunnel bridges auto-detect the Ktubeel protocol on the peer: they greet
 * with the Ktubeel hello and fall back to opaque bytes when the peer does not
 * answer (an old {@code tuberld} gateway or a plain Minecraft server). Plain
 * TCP endpoints are probed in the background (one TCP connect and one hello
 * round trip, cached per endpoint) and are bridged only when the probe answered
 * {@code KTBA}; plain Minecraft servers keep connecting directly. The shared
 * payload cache backs repeat-visit references on Ktubeel peers.</p>
 *
 * <p>Every distinct endpoint keeps its own bridge (one loopback listener and one
 * UDP socket), so the server list can ping all of them. Direct bridges only bind
 * sockets, so they can be created from the render thread; rendezvous bridges
 * created for a ping defer STUN and the rendezvous round trip to the first
 * connection, which happens on a worker thread.</p>
 *
 * <p>The home address is never stored in the mod, never printed and never shown
 * in the UI: in rendezvous mode it is only exchanged in encrypted form and then
 * used as a UDP destination.</p>
 */
public final class P2pEndpoint {

    /** Logger; note that addresses are never logged. */
    public static final Logger LOG = LoggerFactory.getLogger("ktubeel");

    /** Host part of the rendezvous address. */
    public static final String HOST = Addresses.HOST;

    /** Path labels remembered per connecting screen, weakly held. */
    private static final Map<Object, String> CONNECTING_LABELS =
            java.util.Collections.synchronizedMap(new java.util.WeakHashMap<>());

    /** Records the path label for a connecting screen, for its title text. */
    public static void setConnectingLabel(Object screen, String label) {
        if (screen == null || label == null) {
            return;
        }
        CONNECTING_LABELS.put(screen, label);
    }

    /** The label to append to the connecting screen title, or null. */
    public static String connectingLabel(Object screen) {
        return screen == null ? null : CONNECTING_LABELS.get(screen);
    }

    /** Server list template bundled in the jar; seeds config/ktubeel.cfg on first run. */
    public static final String CONFIG_RESOURCE = "/ktubeel.cfg";

    /**
     * Transports used only to exchange endpoints, tried in parallel.
     *
     * <p>MQTT comes first because public MQTT brokers are reachable from
     * mainland China more reliably than ntfy.sh; both are just defaults, and
     * either can be replaced (or self hosted) without touching the game code.
     * The list lives in {@link Rendezvous#DEFAULT_SPECS}.</p>
     */
    public static final String[] RENDEZVOUS = Rendezvous.DEFAULT_SPECS;

    /** How long a full bring up (STUN + rendezvous + punch) may take. */
    public static final long CONNECT_TIMEOUT_MS = 10_000;

    /** How long to keep retrying a probe channel before a join is refused. */
    public static final long VERIFY_TIMEOUT_MS = 8_000;

    /** Timeout for rebuilding a tunnel during an in-game reconnect. */
    public static final long RECONNECT_TIMEOUT_MS = 6_000;

    /** How long one channel handshake may take once the path is punched. */
    public static final long CHANNEL_TIMEOUT_MS = 10_000;

    /** How long to wait for the rendezvous to report the server IPv6. */
    public static final long LOOKUP_TIMEOUT_MS = 8_000;

    private static final Object LOCK = new Object();
    private static final ExecutorService EXECUTOR = Executors.newSingleThreadExecutor(runnable -> {
        Thread thread = new Thread(runnable, "ktubeel-connect");
        thread.setDaemon(true);
        return thread;
    });

    /** Pre-warming runs on its own threads so a join is never queued behind it. */
    private static final ExecutorService WARMUP = Executors.newCachedThreadPool(runnable -> {
        Thread thread = new Thread(runnable, "ktubeel-warmup");
        thread.setDaemon(true);
        return thread;
    });

    /**
     * The UDP/TCP race needs two probes plus the coordinator at once, so it
     * cannot share the single connect thread: a blocking coordinator would
     * starve the probes it is waiting for.
     */
    private static final ExecutorService RACE = Executors.newCachedThreadPool(runnable -> {
        Thread thread = new Thread(runnable, "ktubeel-race");
        thread.setDaemon(true);
        return thread;
    });

    /** key -> bridge; keys are "p2p|secret", "udp|host:port|secret" or "tcp|host:port". */
    private static final Map<String, LoopbackBridge> BRIDGES = new LinkedHashMap<>();
    /** "host:port" -> cached Ktubeel TCP gateway probe. Guarded by LOCK. */
    private static final Map<String, TcpProbe> TCP_PROBES = new LinkedHashMap<>();
    /** How long a positive TCP gateway probe is trusted before refreshing. */
    private static final long PROBE_TTL_MS = 10 * 60_000L;
    /** How long a negative TCP gateway probe is trusted before probing again. */
    private static final long PROBE_MISS_TTL_MS = 60_000L;

    /** Background probe/KCP warm-up work; never runs on the game render thread. */
    private static final ExecutorService PROBE = Executors.newCachedThreadPool(runnable -> {
        Thread thread = new Thread(runnable, "ktubeel-probe");
        thread.setDaemon(true);
        return thread;
    });

    /** Last result of the one-round-trip Ktubeel hello probe for a TCP endpoint. */
    private static final class TcpProbe {
        Boolean ktubeel;
        long checkedAt;
        boolean running;
    }
    /** Content cache shared by every Ktubeel bridge, created on first use. */
    private static volatile PayloadCache payloadCache;
    /** IPv6 endpoint per tcp: secret, learned from the rendezvous. */
    private static final Map<String, InetSocketAddress> TCP_TARGETS = new LinkedHashMap<>();

    private static volatile String configText;
    private static volatile boolean configLoaded;

    private P2pEndpoint() {
    }

    /** The raw contents of the server list, or "" when missing. */
    public static String configText() {
        if (!configLoaded) {
            synchronized (LOCK) {
                if (!configLoaded) {
                    configText = readConfig();
                    configLoaded = true;
                }
            }
        }
        return configText;
    }

    /** Name of the file inside the game's config directory. */
    private static final String CONFIG_FILE = "ktubeel.cfg";

    /**
     * Server list: {@code config/ktubeel.cfg} when it exists, otherwise the copy
     * bundled in the jar, which is written there first so it can be edited
     * without unpacking the module.
     */
    private static java.nio.file.Path configPath() {
        try {
            return FabricLoader.getInstance().getConfigDir().resolve(CONFIG_FILE);
        } catch (Throwable error) {
            return java.nio.file.Paths.get("config", CONFIG_FILE);
        }
    }

    private static String readContextFile(java.nio.file.Path path) {
        try {
            return java.nio.file.Files.exists(path) ? java.nio.file.Files.readString(path) : null;
        } catch (IOException error) {
            return null;
        }
    }

    private static String readConfig() {
        java.nio.file.Path path = configPath();
        String external = readContextFile(path);
        if (external != null) {
            return external;
        }
        // First run: seed the config directory from the bundled template.
        try (InputStream in = P2pEndpoint.class.getResourceAsStream(CONFIG_RESOURCE)) {
            if (in == null) {
                return "";
            }
            ByteArrayOutputStream buffer = new ByteArrayOutputStream();
            in.transferTo(buffer);
            String seed = buffer.toString(StandardCharsets.UTF_8);
            try {
                java.nio.file.Files.createDirectories(path.getParent());
                java.nio.file.Files.writeString(path, seed);
            } catch (IOException ignored) {
                // read-only config dir: still use the template for this session
            }
            return seed;
        } catch (IOException error) {
            LOG.warn("[ktubeel] cannot read {}: {}", CONFIG_RESOURCE, error.getMessage());
            return "";
        }
    }

    public static boolean isP2pAddress(String raw) {
        return Addresses.isP2p(raw);
    }

    public static boolean isUdpAddress(String raw) {
        return Addresses.isUdp(raw);
    }

    /** True for both virtual forms. */
    public static boolean isVirtualAddress(String raw) {
        return Addresses.isVirtual(raw);
    }

    /** True when a resolved address points at the pseudo host. */
    public static boolean isP2pHost(String host) {
        return host != null && HOST.equalsIgnoreCase(host.trim());
    }

    /** Secret of a p2p address, or "" when it has none. */
    public static String pskFrom(String raw) {
        return Addresses.pskFromP2p(raw, "");
    }

    /** Optional secret of a udp address; null means an anonymous direct connection. */
    public static String udpSecret(String raw) {
        return Addresses.udpSecret(raw);
    }

    /** Target of a udp address, or null when it is malformed. */
    public static InetSocketAddress udpTarget(String raw) {
        return Addresses.udpTarget(raw);
    }

    /** True for {@code tcp:<secret>}: plain TCP to the server's public IPv6. */
    public static boolean isTcpAddress(String raw) {
        return Addresses.isTcp(raw);
    }

    /** {@code tcp:host:port} means plain TCP, no rendezvous and no tunnel. */
    public static boolean isTcpDirectAddress(String raw) {
        return Addresses.isTcpDirect(raw);
    }

    public static InetSocketAddress tcpDirectTarget(String raw) {
        return Addresses.parseHostPort(Addresses.tcpSecret(raw));
    }

    /** A bare {@code host[:port]} entry takes part in the UDP/TCP race. */
    public static boolean isRacyAddress(String raw) {
        return Addresses.isRacy(raw);
    }

    /** Secret of a {@code tcp:} address, or "". */
    public static String tcpSecret(String raw) {
        return Addresses.tcpSecret(raw);
    }

    /** The IPv6 endpoint learned for a {@code tcp:} secret, or null. */
    public static InetSocketAddress tcpTarget(String secret) {
        synchronized (LOCK) {
            return TCP_TARGETS.get(secret);
        }
    }

    /**
     * Asks the rendezvous for the server's public IPv6 address and caches it.
     *
     * <p>The port comes from the advertised endpoint: the tunnel listens on the
     * same port the Minecraft server uses, so it is the TCP port as well.</p>
     */
    public static CompletableFuture<InetSocketAddress> resolveTcp(String secret) {
        String key = secret == null ? "" : secret.trim();
        if (key.isEmpty()) {
            return CompletableFuture.failedFuture(new IOException("no shared secret in the tcp: address"));
        }
        InetSocketAddress cached = tcpTarget(key);
        if (cached != null) {
            return CompletableFuture.completedFuture(cached);
        }
        return CompletableFuture.supplyAsync(() -> {
            RendezvousManager manager = new RendezvousManager(RENDEZVOUS, key);
            manager.start();
            try {
                long deadline = System.currentTimeMillis() + LOOKUP_TIMEOUT_MS;
                long lastPublish = 0;
                while (System.currentTimeMillis() < deadline) {
                    if (System.currentTimeMillis() - lastPublish > 3000) {
                        manager.publish("cli", "", "");
                        lastPublish = System.currentTimeMillis();
                    }
                    Rendezvous.Message message = manager.poll(250);
                    if (message == null || !"srv".equals(message.role())) {
                        continue;
                    }
                    InetSocketAddress target = Addresses.parseHostPort(message.endpoint6());
                    if (target != null) {
                        synchronized (LOCK) {
                            TCP_TARGETS.put(key, target);
                        }
                        return target;
                    }
                }
            } finally {
                manager.close();
            }
            throw new CompletionException(new IOException("the server reported no public IPv6 address"));
        }, EXECUTOR);
    }

    /** Resolves a {@code tcp:} secret in the background and probes its TCP endpoint. */
    public static void warmTcp(String secret) {
        resolveTcp(secret).thenAccept(target -> {
            if (target != null) {
                isKtubeelTcp(target.getHostString(), target.getPort());
            }
        });
    }

    /**
     * Returns true when {@code host:port} is known to be a Ktubeel TCP gateway.
     *
     * <p>Unknown or stale endpoints start a background probe (4-byte magic plus
     * version, no manifest) and this call returns false immediately, so plain
     * Minecraft servers always keep connecting straight away. The result is
     * cached: positive answers last {@link #PROBE_TTL_MS} and refresh in the
     * background, negative answers are retried after {@link #PROBE_MISS_TTL_MS}.</p>
     */
    public static boolean isKtubeelTcp(String host, int port) {
        if (host == null || host.isBlank() || port <= 0 || port > 65535) {
            return false;
        }
        String clean = host.trim();
        String key = probeKey(clean, port);
        long now = System.currentTimeMillis();
        synchronized (LOCK) {
            TcpProbe probe = TCP_PROBES.get(key);
            if (probe == null) {
                probe = new TcpProbe();
                TCP_PROBES.put(key, probe);
            }
            boolean known = Boolean.TRUE.equals(probe.ktubeel);
            long ttl = known ? PROBE_TTL_MS : PROBE_MISS_TTL_MS;
            if (!probe.running && (probe.ktubeel == null || now - probe.checkedAt >= ttl)) {
                probe.running = true;
                final TcpProbe target = probe;
                PROBE.execute(() -> probeTcp(clean, port, target));
            }
            return known;
        }
    }

    /**
     * Local bridge port to use for a TCP endpoint: only a recognised Ktubeel
     * gateway is bridged (and gets the record layer / compression / references);
     * a plain server returns {@link Addresses#UNREACHABLE_PORT} so the caller
     * connects directly to the real address.
     */
    public static int ktubeelTcpPort(String host, int port) {
        if (!isKtubeelTcp(host, port)) {
            return Addresses.UNREACHABLE_PORT;
        }
        synchronized (LOCK) {
            LoopbackBridge ready = tcpBridgeLocked(host.trim(), port);
            return ready != null ? ready.port() : Addresses.UNREACHABLE_PORT;
        }
    }

    private static String probeKey(String host, int port) {
        return host.toLowerCase(java.util.Locale.ROOT) + ":" + port;
    }

    /** One TCP connect plus a manifest-less Ktubeel hello; runs on {@link #PROBE}. */
    private static void probeTcp(String host, int port, TcpProbe probe) {
        boolean ktubeel = false;
        try (java.net.Socket socket = new java.net.Socket()) {
            socket.connect(new InetSocketAddress(host, port), (int) Ktubeel.HANDSHAKE_TIMEOUT_MS);
            socket.setSoTimeout((int) Ktubeel.HANDSHAKE_TIMEOUT_MS);
            socket.setTcpNoDelay(true);
            byte[] hello = new byte[14];
            System.arraycopy(Ktubeel.MAGIC_HELLO, 0, hello, 0, 4);
            hello[4] = (byte) (Ktubeel.PROTOCOL_VERSION >>> 8);
            hello[5] = (byte) Ktubeel.PROTOCOL_VERSION;
            // flags and manifest count stay zero
            java.io.OutputStream out = socket.getOutputStream();
            out.write(hello);
            out.flush();
            byte[] ack = new byte[11];
            if (readFully(socket.getInputStream(), ack)) {
                int magic = ((ack[0] & 0xff) << 24) | ((ack[1] & 0xff) << 16)
                        | ((ack[2] & 0xff) << 8) | (ack[3] & 0xff);
                int expected = ((Ktubeel.MAGIC_ACK[0] & 0xff) << 24) | ((Ktubeel.MAGIC_ACK[1] & 0xff) << 16)
                        | ((Ktubeel.MAGIC_ACK[2] & 0xff) << 8) | (Ktubeel.MAGIC_ACK[3] & 0xff);
                int version = ((ack[4] & 0xff) << 8) | (ack[5] & 0xff);
                ktubeel = magic == expected && version == Ktubeel.PROTOCOL_VERSION;
            }
        } catch (IOException | RuntimeException ignored) {
            // unreachable or not a Ktubeel gateway
        } finally {
            synchronized (LOCK) {
                probe.ktubeel = ktubeel;
                probe.checkedAt = System.currentTimeMillis();
                probe.running = false;
            }
        }
        if (LOG.isDebugEnabled()) {
            LOG.debug("[ktubeel] TCP gateway probe: {}", ktubeel ? "ktubeeld" : "plain TCP");
        }
    }

    private static boolean readFully(java.io.InputStream in, byte[] buffer) {
        int offset = 0;
        try {
            while (offset < buffer.length) {
                int n = in.read(buffer, offset, buffer.length - offset);
                if (n < 0) {
                    return false;
                }
                offset += n;
            }
            return true;
        } catch (IOException error) {
            return false;
        }
    }

    private static String directKey(InetSocketAddress peer, String secret) {
        return "udp|" + Addresses.format(peer) + "|" + (secret == null ? "" : secret);
    }

    private static String rendezvousKey(String secret) {
        return "p2p|" + secret;
    }

    private static String tcpKey(String host, int port) {
        return "tcp|" + probeKey(host, port);
    }

    /**
     * The payload cache used by Ktubeel bridges, kept in the game directory so
     * packets seen in earlier sessions can be referenced by the gateway.
     */
    private static PayloadCache cache() {
        PayloadCache cache = payloadCache;
        if (cache == null) {
            synchronized (LOCK) {
                if (payloadCache == null) {
                    java.nio.file.Path dir;
                    try {
                        dir = FabricLoader.getInstance().getGameDir().resolve("ktubeel-cache");
                    } catch (Throwable t) {
                        dir = java.nio.file.Path.of("ktubeel-cache");
                    }
                    payloadCache = new PayloadCache(dir, 64L * 1024 * 1024);
                }
                cache = payloadCache;
            }
        }
        return cache;
    }

    /** The live bridge for a key, or null. Caller holds LOCK. */
    private static LoopbackBridge liveLocked(String key) {
        LoopbackBridge existing = BRIDGES.get(key);
        if (existing == null) {
            return null;
        }
        if (existing.isOpen()) {
            return existing;
        }
        BRIDGES.remove(key);
        existing.close();
        return null;
    }

    /** Gets or creates the bridge for a direct endpoint. Caller holds LOCK. */
    private static LoopbackBridge directBridgeLocked(InetSocketAddress peer, String secret) {
        String key = directKey(peer, secret);
        LoopbackBridge existing = liveLocked(key);
        if (existing != null) {
            return existing;
        }
        try {
            P2pClient client = P2pClient.direct(secret, peer);
            LoopbackBridge created = new LoopbackBridge(client, CHANNEL_TIMEOUT_MS, P2pEndpoint::logFailure,
                    cache(), LOG::info, () -> {
                        try {
                            return P2pClient.direct(secret, peer);
                        } catch (IOException error) {
                            LOG.debug("[ktubeel] cannot rebuild direct tunnel: {}", error.getMessage());
                            return null;
                        }
                    });
            BRIDGES.put(key, created);
            return created;
        } catch (IOException e) {
            LOG.warn("[ktubeel] cannot open a direct bridge: {}", e.getMessage());
            return null;
        }
    }

    /** Gets or creates the bridge for a recognised Ktubeel TCP gateway. Caller holds LOCK. */
    private static LoopbackBridge tcpBridgeLocked(String host, int port) {
        String key = tcpKey(host, port);
        LoopbackBridge existing = liveLocked(key);
        if (existing != null) {
            return existing;
        }
        try {
            LoopbackBridge created = LoopbackBridge.tcp(host, port, CHANNEL_TIMEOUT_MS,
                    P2pEndpoint::logFailure, cache(), LOG::info);
            BRIDGES.put(key, created);
            return created;
        } catch (IOException e) {
            LOG.warn("[ktubeel] cannot open a TCP bridge: {}", e.getMessage());
            return null;
        }
    }

    /**
     * Gets or creates the bridge for a rendezvous secret. Caller holds LOCK.
     *
     * <p>When {@code deferred} is true the bridge is created without contacting
     * the rendezvous: that happens on the first connection, on a worker thread.
     * This is what lets the server list ping a {@code p2p} entry without the
     * player having to join it once first.</p>
     */
    private static LoopbackBridge rendezvousBridgeLocked(String secret, boolean deferred) {
        return rendezvousBridgeLocked(secret, deferred, RENDEZVOUS);
    }

    /** Same, but over an explicit transport list (self-hosted signalling). */
    private static LoopbackBridge rendezvousBridgeLocked(String secret, boolean deferred, String[] specs) {
        String[] transports = specs == null || specs.length == 0 ? RENDEZVOUS : specs;
        String key = rendezvousKey(secret) + (transports == RENDEZVOUS ? "" : "|" + String.join(",", transports));
        LoopbackBridge existing = liveLocked(key);
        if (existing != null) {
            return existing;
        }
        try {
            P2pClient client = deferred
                    ? P2pClient.lazy(secret, transports, CONNECT_TIMEOUT_MS)
                    : P2pClient.establish(secret, transports, CONNECT_TIMEOUT_MS);
            LoopbackBridge created = new LoopbackBridge(client, CHANNEL_TIMEOUT_MS, P2pEndpoint::logFailure,
                    cache(), LOG::info, () -> {
                        try {
                            return P2pClient.establish(secret, transports, RECONNECT_TIMEOUT_MS);
                        } catch (IOException error) {
                            LOG.debug("[ktubeel] cannot rebuild rendezvous tunnel: {}", error.getMessage());
                            return null;
                        }
                    });
            BRIDGES.put(key, created);
            if (deferred) {
                // Start the STUN/rendezvous/punch work now, not when the server
                // list pings: a vanilla ping only waits a moment, while this
                // takes a second or two.
                startWarmUp(client);
            }
            return created;
        } catch (IOException e) {
            LOG.warn("[ktubeel] cannot open a rendezvous bridge: {}", e.getMessage());
            return null;
        }
    }

    /** Starts the deferred bring up in the background. */
    private static void startWarmUp(P2pClient client) {
        WARMUP.execute(() -> {
            try {
                client.ensureEstablished();
            } catch (IOException e) {
                LOG.info("[ktubeel] tunnel not up yet ({}); the server list ping will retry", e.getMessage());
            }
        });
    }

    /**
     * Prepares a p2p entry in the background so its first ping has something to
     * talk to. Safe to call repeatedly.
     */
    public static void warmUp(String psk) {
        if (psk == null || psk.isBlank()) {
            return;
        }
        try {
            portFor(psk.trim());
        } catch (Throwable t) {
            LOG.debug("[ktubeel] warm up failed", t);
        }
    }

    /** Port the pinger should use for a rendezvous entry, creating the bridge if needed. */
    public static int portFor(String psk) {
        if (psk == null || psk.isBlank()) {
            return Addresses.UNREACHABLE_PORT;
        }
        synchronized (LOCK) {
            LoopbackBridge ready = rendezvousBridgeLocked(psk.trim(), true);
            return ready != null ? ready.port() : Addresses.UNREACHABLE_PORT;
        }
    }

    /**
     * Prepares a self-hosted signalling entry ({@code p2p:{host:port}}) in the
     * background so its first ping has something to talk to. Safe to call
     * repeatedly.
     */
    public static void warmUpSignal(String[] specs) {
        if (specs == null || specs.length == 0) {
            return;
        }
        try {
            portForSignal(specs);
        } catch (Throwable t) {
            LOG.debug("[ktubeel] signal warm up failed", t);
        }
    }

    /** Port the pinger should use for a self-hosted signalling entry. */
    public static int portForSignal(String[] specs) {
        if (specs == null || specs.length == 0) {
            return Addresses.UNREACHABLE_PORT;
        }
        synchronized (LOCK) {
            LoopbackBridge ready = rendezvousBridgeLocked("", true, specs);
            return ready != null ? ready.port() : Addresses.UNREACHABLE_PORT;
        }
    }

    /** Port the pinger should use for a direct UDP entry; creates the bridge if needed. */
    public static int directPort(InetSocketAddress peer, String secret) {
        if (peer == null) {
            return Addresses.UNREACHABLE_PORT;
        }
        synchronized (LOCK) {
            LoopbackBridge ready = directBridgeLocked(peer, secret);
            return ready != null ? ready.port() : Addresses.UNREACHABLE_PORT;
        }
    }

    /**
     * Brings the rendezvous tunnel up for psk, reusing an existing bridge.
     *
     * <p>A bridge created earlier by a ping is picked up here and its deferred
     * bring up is completed, so a failure still surfaces as a punch failure
     * rather than a bare disconnect.</p>
     */
    public static CompletableFuture<LoopbackBridge> establish(String psk) {
        return establish(psk, RENDEZVOUS);
    }

    /**
     * Brings the tunnel up over self-hosted signalling servers
     * ({@code p2p:{host:port}}). The address carries no password: the signal
     * channel derives its topic and payload key from the fixed placeholder
     * secret, and the data channel authenticates with anonymous X25519 ECDH
     * (so the gateway must not be started with {@code -psk-only}).
     */
    public static CompletableFuture<LoopbackBridge> establishSelf(String[] specs) {
        if (specs == null || specs.length == 0) {
            return CompletableFuture.failedFuture(
                    new IOException("no signalling server given, e.g. p2p:{host:port}"));
        }
        return openBridge("", specs);
    }

    public static CompletableFuture<LoopbackBridge> establish(String psk, String[] specs) {
        String secret = psk == null ? "" : psk.trim();
        if (secret.isEmpty()) {
            return CompletableFuture.failedFuture(
                    new IOException("no shared secret: add one to the address, e.g. p2p:<secret>"));
        }
        return openBridge(secret, specs);
    }

    private static CompletableFuture<LoopbackBridge> openBridge(String secret, String[] specs) {
        return CompletableFuture.supplyAsync(() -> {
            LoopbackBridge bridge;
            synchronized (LOCK) {
                bridge = rendezvousBridgeLocked(secret, false, specs);
            }
            if (bridge == null) {
                throw new CompletionException(new IOException("cannot open a rendezvous bridge"));
            }
            try {
                // Finish the deferred bring up (a ping may have created this
                // bridge) and then prove the path: without the probe a dead
                // path only shows up as a dropped game connection instead of
                // the hole punching error.
                bridge.ensureReady();
                bridge.probe(VERIFY_TIMEOUT_MS);
                return bridge;
            } catch (IOException e) {
                throw new CompletionException(e);
            }
        }, EXECUTOR);
    }

    /** Which path won the race, and where to connect to use it. */
    public record Choice(String path, InetSocketAddress address) {
    }

    /** How long the UDP attempt runs alone before TCP is started too. */
    public static final long RACE_TCP_DELAY_MS = 50;
    /** TCP connect budget during the race. */
    public static final long RACE_TCP_TIMEOUT_MS = 3_000;
    /** How long the UDP handshake may take to prove itself. */
    public static final long RACE_UDP_PROBE_MS = 4_000;

    /**
     * Starts the UDP tunnel immediately and TCP 50 ms later, keeping whichever
     * proves itself first. The loser is cancelled as soon as the winner is
     * known, so nothing keeps handshaking in the background.
     *
     * <p>If a TCP endpoint has been identified as a Ktubeel gateway its TCP
     * path goes through the local bridge and negotiates the record layer too;
     * a plain Minecraft server is handed its real address and connected
     * directly, exactly like a vanilla client.</p>
     */
    public static CompletableFuture<Choice> race(String address, String secret) {
        return CompletableFuture.supplyAsync(() -> {
            InetSocketAddress peer = Addresses.parseHostPort(address);
            if (peer == null) {
                throw new CompletionException(new IOException("invalid address: " + address));
            }
            String host = peer.getHostString();
            int port = peer.getPort();
            // Kick the gateway probe now: it is one round trip, so the 50 ms
            // TCP head start usually covers it; negative results never delay
            // the direct TCP path.
            isKtubeelTcp(host, port);
            CompletableFuture<Choice> winner = new CompletableFuture<>();
            java.util.concurrent.atomic.AtomicReference<LoopbackBridge> udpBridge =
                    new java.util.concurrent.atomic.AtomicReference<>();
            CompletableFuture<Choice> udp = CompletableFuture.supplyAsync(() -> {
                LoopbackBridge bridge;
                synchronized (LOCK) {
                    bridge = directBridgeLocked(peer, secret);
                }
                if (bridge == null) {
                    throw new CompletionException(new IOException("cannot open a direct bridge"));
                }
                udpBridge.set(bridge);
                if (winner.isDone()) {
                    bridge.close();
                    throw new CompletionException(new IOException("race already decided"));
                }
                try {
                    bridge.probe(RACE_UDP_PROBE_MS);
                } catch (IOException error) {
                    throw new CompletionException(error);
                }
                return new Choice("UDP", new InetSocketAddress("127.0.0.1", bridge.port()));
            }, RACE);

            CompletableFuture<Choice> tcp = CompletableFuture.supplyAsync(() -> {
                try {
                    Thread.sleep(RACE_TCP_DELAY_MS);
                } catch (InterruptedException error) {
                    Thread.currentThread().interrupt();
                }
                if (winner.isDone()) {
                    throw new CompletionException(new IOException("race already decided"));
                }
                try (java.net.Socket socket = new java.net.Socket()) {
                    socket.connect(peer, (int) RACE_TCP_TIMEOUT_MS);
                } catch (IOException error) {
                    throw new CompletionException(error);
                }
                if (winner.isDone()) {
                    throw new CompletionException(new IOException("race already decided"));
                }
                int bridgePort = ktubeelTcpPort(host, port);
                if (bridgePort != Addresses.UNREACHABLE_PORT) {
                    return new Choice("TCP", new InetSocketAddress("127.0.0.1", bridgePort));
                }
                return new Choice("TCP", peer);
            }, RACE);

            udp.whenComplete((choice, error) -> {
                if (error != null) {
                    if (winner.isDone()) {
                        closeBridge(udpBridge.get());
                        return;
                    }
                    // UDP is out; only report once TCP has also failed.
                    tcp.whenComplete((tcpChoice, tcpError) -> {
                        if (tcpError != null) {
                            winner.completeExceptionally(error);
                        }
                    });
                    return;
                }
                if (!winner.complete(choice)) {
                    // TCP won while this bridge was still coming up.
                    closeBridge(udpBridge.get());
                }
            });
            tcp.whenComplete((choice, error) -> {
                if (error == null && winner.complete(choice)) {
                    // TCP won: stop the UDP tunnel that opened meanwhile so
                    // nothing keeps handshaking in the background.
                    closeBridge(udpBridge.get());
                }
            });
            try {
                return winner.get(CONNECT_TIMEOUT_MS, java.util.concurrent.TimeUnit.MILLISECONDS);
            } catch (Exception error) {
                throw new CompletionException(error);
            }
        }, RACE);
    }

    private static void closeBridge(LoopbackBridge bridge) {
        if (bridge != null) {
            bridge.close();
        }
    }

    /**
     * Brings a direct tunnel up to a known endpoint, reusing an existing bridge.
     *
     * @param secret shared secret, or null for an anonymous connection (which
     *               is what a plain {@code udp:host:port} asks for)
     */
    public static CompletableFuture<LoopbackBridge> establishDirect(InetSocketAddress peer, String secret) {
        if (peer == null) {
            return CompletableFuture.failedFuture(new IOException("invalid address"));
        }
        synchronized (LOCK) {
            LoopbackBridge created = directBridgeLocked(peer, secret);
            if (created == null) {
                return CompletableFuture.failedFuture(new IOException("cannot open a direct bridge"));
            }
            return CompletableFuture.completedFuture(created);
        }
    }

    /** Logs why a channel stopped, so a dropped game connection is explainable. */
    private static void logFailure(Throwable error) {
        Throwable cause = error;
        while (cause.getCause() != null && cause.getCause() != cause) {
            cause = cause.getCause();
        }
        LOG.warn("[ktubeel] channel closed: {}: {}", cause.getClass().getSimpleName(), cause.getMessage());
    }

    /** Closes everything; used when the game shuts down. */
    public static void shutdown() {
        synchronized (LOCK) {
            for (LoopbackBridge bridge : BRIDGES.values()) {
                bridge.close();
            }
            BRIDGES.clear();
        }
        EXECUTOR.shutdownNow();
        RACE.shutdownNow();
        PROBE.shutdownNow();
    }
}
