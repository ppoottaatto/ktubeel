package ktubeel.net;

import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;

import ktubeel.kcp.KcpStream;
import ktubeel.stream.KcpIo;
import ktubeel.stream.Ktubeel;
import ktubeel.stream.KtubeelSession;
import ktubeel.stream.LinkTransport;
import ktubeel.stream.PayloadCache;
import ktubeel.stream.SessionStats;

/**
 * Exposes a tunnel or a direct TCP target as a normal TCP listener on the
 * loopback interface.
 *
 * <p>This is what makes the mod compatible with everything: Minecraft (and any
 * mod that rewrites packets) keeps talking plain TCP to 127.0.0.1, while the
 * bytes are carried over the KCP tunnel (or a plain TCP connection for
 * {@code tcp:} and vanilla direct addresses). Nothing in the game's networking
 * stack is replaced, so packet transformers, compression, encryption and custom
 * pipelines behave exactly as they do on a direct connection.</p>
 *
 * <p>When a {@link PayloadCache} is configured the bridge auto-detects the
 * Ktubeel protocol on every new local connection: it sends the {@code KTUB}
 * hello first and, when the peer answers with a {@code KTBA} ack, switches the
 * connection to the Ktubeel record layer. Peers that do not answer (an old
 * {@code tuberld} gateway, or a plain Minecraft server) are handled by falling
 * back to opaque byte passthrough on a fresh transport; that result is
 * remembered for a while so later connections do not pay the probe timeout
 * again.</p>
 */
public final class LoopbackBridge implements Closeable {

    private static final int PEER_UNKNOWN = 0;
    private static final int PEER_KTUBEEL = 1;
    private static final int PEER_LEGACY = 2;

    /** How long a "peer does not speak Ktubeel" finding is trusted. */
    private static final long LEGACY_RETRY_MS = 60_000L;

    private final Object clientLock = new Object();
    /** Replaced by a fresh P2pClient when a reconnect needs a new UDP path. */
    private volatile P2pClient client;
    private final java.util.function.Supplier<P2pClient> clientSupplier;
    /** Target of a direct TCP bridge, null for a P2P tunnel bridge. */
    private final String tcpHost;
    private final int tcpPort;
    private final ServerSocket listener;
    private final Thread acceptor;
    private final long channelTimeoutMs;
    private final java.util.function.Consumer<Throwable> errorReporter;
    /**
     * When non-null the bridge auto-detects Ktubeel on the peer and, when it is
     * there, uses this cache to back the content manifest and reference
     * resolution.
     */
    private final PayloadCache ktubeelCache;
    private final java.util.function.Consumer<String> log;

    /** Result of the last Ktubeel probe on this bridge. */
    private volatile int peerState = PEER_UNKNOWN;
    private volatile long legacyRetryAt;

    /**
     * Consecutive channel failures. When the home address changes (dynamic
     * public IP, re-created NAT binding) the punched path goes dead without
     * any explicit signal, so after a few failures the bridge reports itself as
     * closed and the next connection attempt rebuilds the whole path.
     */
    private final java.util.concurrent.atomic.AtomicInteger failures =
            new java.util.concurrent.atomic.AtomicInteger();

    private static final int MAX_FAILURES = 3;

    private volatile boolean running = true;

    public LoopbackBridge(P2pClient client, long channelTimeoutMs) throws IOException {
        this(client, channelTimeoutMs, error -> {
        });
    }

    /**
     * @param errorReporter receives every channel failure, so the caller can log
     *                      why a connection dropped instead of silently closing
     */
    public LoopbackBridge(P2pClient client, long channelTimeoutMs,
                          java.util.function.Consumer<Throwable> errorReporter) throws IOException {
        this(client, channelTimeoutMs, errorReporter, null, null);
    }

    /**
     * @param ktubeelCache non-null enables Ktubeel auto-detection and gives it
     *                     its on-disk payload cache (may be a cache whose
     *                     directory is unusable, in which case it simply stays
     *                     empty)
     * @param log          diagnostics sink for Ktubeel events, may be null
     */
    public LoopbackBridge(P2pClient client, long channelTimeoutMs,
                          java.util.function.Consumer<Throwable> errorReporter,
                          PayloadCache ktubeelCache,
                          java.util.function.Consumer<String> log) throws IOException {
        this(client, channelTimeoutMs, errorReporter, ktubeelCache, log, null);
    }

    /**
     * @param clientSupplier optional factory for a brand new P2pClient; used
     *                       when reopening a channel fails because the
     *                       underlying UDP path itself has gone away (network
     *                       switch, NAT rebinding, ...)
     */
    public LoopbackBridge(P2pClient client, long channelTimeoutMs,
                          java.util.function.Consumer<Throwable> errorReporter,
                          PayloadCache ktubeelCache,
                          java.util.function.Consumer<String> log,
                          java.util.function.Supplier<P2pClient> clientSupplier) throws IOException {
        this(client, null, 0, channelTimeoutMs, errorReporter, ktubeelCache, log, clientSupplier);
    }

    /**
     * Creates a bridge that dials a plain TCP target for every local
     * connection ({@code tcp:} addresses and vanilla direct connections). The
     * same Ktubeel auto-detection applies when a cache is given.
     */
    public static LoopbackBridge tcp(String host, int port, long connectTimeoutMs,
                                     java.util.function.Consumer<Throwable> errorReporter,
                                     PayloadCache ktubeelCache,
                                     java.util.function.Consumer<String> log) throws IOException {
        if (host == null || host.isBlank() || port <= 0 || port > 65535) {
            throw new IOException("invalid TCP target");
        }
        return new LoopbackBridge(null, host.trim(), port, connectTimeoutMs, errorReporter, ktubeelCache, log, null);
    }

    private LoopbackBridge(P2pClient client, String tcpHost, int tcpPort, long channelTimeoutMs,
                           java.util.function.Consumer<Throwable> errorReporter,
                           PayloadCache ktubeelCache,
                           java.util.function.Consumer<String> log,
                           java.util.function.Supplier<P2pClient> clientSupplier) throws IOException {
        this.client = client;
        this.clientSupplier = clientSupplier;
        this.tcpHost = tcpHost;
        this.tcpPort = tcpPort;
        this.channelTimeoutMs = channelTimeoutMs;
        this.errorReporter = errorReporter == null ? error -> {
        } : errorReporter;
        this.ktubeelCache = ktubeelCache;
        this.log = log;
        this.listener = new ServerSocket(0, 64, InetAddress.getLoopbackAddress());
        this.acceptor = new Thread(this::acceptLoop, "ktubeel-bridge");
        this.acceptor.setDaemon(true);
        this.acceptor.start();
    }

    /**
     * True while the listener is usable. Once the punched path has failed a few
     * times in a row this flips to false so that a new connection attempt
     * re-runs STUN, rendezvous and punching instead of retrying a dead path.
     */
    public boolean isOpen() {
        return running && !listener.isClosed() && failures.get() < MAX_FAILURES;
    }

    /** How many channel attempts failed in a row. */
    public int consecutiveFailures() {
        return failures.get();
    }

    /** The loopback port the game should connect to. */
    public int port() {
        return listener.getLocalPort();
    }

    /** Label of the path in use, for the connecting screen. */
    public String pathLabel() {
        return client != null ? client.pathLabel() : "TCP";
    }

    /** Label of the path in use, never null or blank. */
    private String linkLabel() {
        String label = pathLabel();
        return label == null || label.isBlank() ? "Ktubeel" : label;
    }

    /** True when this bridge auto-detects and can use the Ktubeel protocol. */
    public boolean isKtubeel() {
        return ktubeelCache != null;
    }

    /** Proves the path works, so a failure can be reported as such. */
    public void probe(long totalMs) throws IOException {
        if (client != null) {
            client.probe(totalMs);
        }
    }

    /** Completes a lazily created client setup; no-op when already ready. */
    public void ensureReady() throws IOException {
        if (client != null) {
            client.ensureEstablished();
        }
    }

    /** A "host:port" string, always 127.0.0.1 so no real address is exposed. */
    public String address() {
        return "127.0.0.1:" + port();
    }

    private void acceptLoop() {
        while (running) {
            Socket socket;
            try {
                socket = listener.accept();
            } catch (IOException e) {
                return;
            }
            Thread worker = new Thread(() -> handle(socket), "ktubeel-conn");
            worker.setDaemon(true);
            worker.start();
        }
    }

    private void handle(Socket socket) {
        LinkTransport transport = null;
        String label = linkLabel();
        try {
            socket.setTcpNoDelay(true);
            transport = openTransport();
            failures.set(0);
            if (ktubeelCache != null && !legacyPeer()) {
                try {
                    runKtubeel(socket, transport, label);
                    transport = null; // runKtubeel closed both
                    return;
                } catch (KtubeelSession.NotKtubeelException notKtubeel) {
                    noteLegacyPeer();
                    transport.close();
                    transport = openTransport();
                }
            }
            SessionStats rawStats = SessionStats.openRaw(label);
            try {
                pump(socket, transport);
            } finally {
                rawStats.finish();
            }
            transport = null; // pump closed both
        } catch (IOException e) {
            failures.incrementAndGet();
            errorReporter.accept(e);
            closeQuietly(socket);
        } finally {
            if (transport != null) {
                transport.close();
            }
            closeQuietly(socket);
        }
    }

    private boolean legacyPeer() {
        return peerState == PEER_LEGACY && System.currentTimeMillis() < legacyRetryAt;
    }

    private void noteLegacyPeer() {
        peerState = PEER_LEGACY;
        legacyRetryAt = System.currentTimeMillis() + LEGACY_RETRY_MS;
        if (log != null) {
            log.accept("ktubeel: peer does not speak the Ktubeel protocol, using raw passthrough");
        }
    }

    /** Opens one fresh transport to the peer. */
    private LinkTransport openTransport() throws IOException {
        return openTransport(channelTimeoutMs);
    }

    /** Opens a fresh transport, rebuilding the P2P client if its UDP path died. */
    private LinkTransport openTransport(long timeoutMs) throws IOException {
        if (client != null) {
            KcpStream stream = openKcpStream(timeoutMs);
            return new LinkTransport() {
                private final InputStream in = new KcpIo.Input(stream);
                private final OutputStream out = new KcpIo.Output(stream);

                @Override
                public InputStream in() {
                    return in;
                }

                @Override
                public OutputStream out() {
                    return out;
                }

                @Override
                public void close() {
                    stream.close();
                }
            };
        }
        Socket socket = new Socket();
        try {
            socket.setTcpNoDelay(true);
            int timeout = (int) Math.min(Integer.MAX_VALUE, Math.max(1L, timeoutMs));
            socket.connect(new InetSocketAddress(tcpHost, tcpPort), timeout);
        } catch (IOException e) {
            closeQuietly(socket);
            throw e;
        }
        return new LinkTransport() {
            @Override
            public InputStream in() throws IOException {
                return socket.getInputStream();
            }

            @Override
            public OutputStream out() throws IOException {
                return socket.getOutputStream();
            }

            @Override
            public void close() {
                closeQuietly(socket);
            }
        };
    }

    private KcpStream openKcpStream(long timeoutMs) throws IOException {
        P2pClient active = client;
        try {
            return active.open(timeoutMs);
        } catch (IOException first) {
            java.util.function.Supplier<P2pClient> supplier = clientSupplier;
            if (supplier == null) {
                throw first;
            }
            P2pClient replacement;
            try {
                replacement = supplier.get();
            } catch (RuntimeException error) {
                replacement = null;
            }
            if (replacement == null) {
                throw first;
            }
            P2pClient old = null;
            P2pClient chosen;
            synchronized (clientLock) {
                if (client == active) {
                    old = client;
                    client = replacement;
                    replacement = null;
                }
                chosen = client;
            }
            if (old != null) {
                try {
                    old.close();
                } catch (RuntimeException ignored) {
                    // best effort
                }
            }
            if (replacement != null) {
                try {
                    replacement.close();
                } catch (RuntimeException ignored) {
                    // best effort
                }
            }
            return chosen.open(timeoutMs);
        }
    }

    /**
     * Speaks the Ktubeel protocol for one local connection: the local Minecraft
     * client keeps using plain vanilla TCP, and everything on the peer side is
     * re-encoded by {@link KtubeelSession}.
     */
    private void runKtubeel(Socket socket, LinkTransport transport, String label) throws IOException {
        Runnable abort = () -> {
            closeQuietly(socket);
            transport.close();
        };
        try {
            KtubeelSession.run(socket.getInputStream(), socket.getOutputStream(),
                    transport, this::openTransport, ktubeelCache, abort, log,
                    Ktubeel.HANDSHAKE_TIMEOUT_MS, label);
            peerState = PEER_KTUBEEL;
            abort.run();
        } catch (KtubeelSession.NotKtubeelException e) {
            throw e;
        } catch (IOException e) {
            abort.run();
            if (!isQuietClose(e)) {
                throw e;
            }
        }
    }

    /** True for the IOExceptions a normal disconnect produces. */
    private static boolean isQuietClose(Throwable error) {
        for (Throwable cause = error; cause != null; cause = cause.getCause()) {
            if (cause instanceof java.net.SocketException || cause instanceof java.io.EOFException) {
                return true;
            }
            String message = cause.getMessage();
            if (message != null) {
                String lower = message.toLowerCase(java.util.Locale.ROOT);
                if (lower.contains("socket closed") || lower.contains("stream closed")
                        || lower.contains("connection reset") || lower.contains("broken pipe")
                        || lower.contains("end of stream")) {
                    return true;
                }
            }
            if (cause.getCause() == cause) {
                break;
            }
        }
        return false;
    }

    private void pump(Socket socket, LinkTransport transport) {
        Thread up = new Thread(() -> copy(socket, transport), "ktubeel-up");
        up.setDaemon(true);
        up.start();
        try {
            copyToSocket(transport, socket);
        } finally {
            closeQuietly(socket);
            transport.close();
        }
    }

    private void copy(Socket socket, LinkTransport transport) {
        byte[] buf = new byte[32 * 1024];
        try {
            InputStream in = socket.getInputStream();
            OutputStream out = transport.out();
            while (true) {
                int n = in.read(buf);
                if (n < 0) {
                    return;
                }
                out.write(buf, 0, n);
                out.flush();
            }
        } catch (IOException e) {
            // connection closed
        } finally {
            transport.close();
        }
    }

    private void copyToSocket(LinkTransport transport, Socket socket) {
        byte[] buf = new byte[32 * 1024];
        try {
            InputStream in = transport.in();
            OutputStream out = socket.getOutputStream();
            while (true) {
                int n = in.read(buf);
                if (n < 0) {
                    return;
                }
                out.write(buf, 0, n);
                out.flush();
            }
        } catch (IOException e) {
            // connection closed
        } finally {
            closeQuietly(socket);
        }
    }

    private static void closeQuietly(Socket socket) {
        try {
            socket.close();
        } catch (IOException ignored) {
            // nothing to do
        }
    }

    @Override
    public void close() {
        running = false;
        try {
            listener.close();
        } catch (IOException ignored) {
            // nothing to do
        }
        if (client != null) {
            client.close();
        }
    }

    /** Thrown when the listener cannot be created. */
    public static IOException wrap(SocketException e) {
        return new IOException("cannot bind loopback listener", e);
    }
}
