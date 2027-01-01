package ktubeel.net;

import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;

import ktubeel.kcp.KcpStream;
import ktubeel.stream.KcpIo;
import ktubeel.stream.KtubeelSession;
import ktubeel.stream.PayloadCache;

/**
 * Exposes the P2P tunnel as a normal TCP listener on the loopback interface.
 *
 * <p>This is what makes the mod compatible with everything: Minecraft (and any
 * mod that rewrites packets) keeps talking plain TCP to 127.0.0.1, while the
 * bytes are carried over KCP. Nothing in the game's networking stack is
 * replaced, so packet transformers, compression, encryption and custom
 * pipelines behave exactly as they do on a direct connection.</p>
 */
public final class LoopbackBridge implements Closeable {

    private final P2pClient client;
    private final ServerSocket listener;
    private final Thread acceptor;
    private final long channelTimeoutMs;
    private final java.util.function.Consumer<Throwable> errorReporter;
    /**
     * When non-null the bridge speaks the Ktubeel stream protocol towards the
     * gateway instead of copying bytes, and this cache backs the content
     * manifest and reference resolution.
     */
    private final PayloadCache ktubeelCache;
    private final java.util.function.Consumer<String> log;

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
     * @param ktubeelCache non-null enables the Ktubeel stream protocol and
     *                     gives it its on-disk payload cache (may be a cache
     *                     whose directory is unusable, in which case it simply
     *                     stays empty)
     * @param log          diagnostics sink for Ktubeel events, may be null
     */
    public LoopbackBridge(P2pClient client, long channelTimeoutMs,
                          java.util.function.Consumer<Throwable> errorReporter,
                          PayloadCache ktubeelCache,
                          java.util.function.Consumer<String> log) throws IOException {
        this.client = client;
        this.channelTimeoutMs = channelTimeoutMs;
        this.errorReporter = errorReporter;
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
        return client.pathLabel();
    }

    /** True when this bridge speaks the Ktubeel protocol to the gateway. */
    public boolean isKtubeel() {
        return ktubeelCache != null;
    }

    /** Proves the path works, so a failure can be reported as such. */
    public void probe(long totalMs) throws IOException {
        client.probe(totalMs);
    }

    /** Completes a lazily created client setup; no-op when already ready. */
    public void ensureReady() throws IOException {
        client.ensureEstablished();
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
        KcpStream stream = null;
        try {
            socket.setTcpNoDelay(true);
            stream = client.open(channelTimeoutMs);
            failures.set(0);
            if (ktubeelCache != null) {
                runKtubeel(socket, stream);
            } else {
                pump(socket, stream);
            }
        } catch (IOException e) {
            failures.incrementAndGet();
            errorReporter.accept(e);
            try {
                socket.close();
            } catch (IOException ignored) {
                // already gone
            }
        } finally {
            if (stream != null) {
                stream.close();
            }
        }
    }

    /**
     * Speaks the Ktubeel protocol for one local connection: the local Minecraft
     * client keeps using plain vanilla TCP, and everything on the tunnel side is
     * re-encoded by {@link KtubeelSession}.
     */
    private void runKtubeel(Socket socket, KcpStream stream) {
        Runnable abort = () -> {
            closeQuietly(socket);
            stream.close();
        };
        try {
            KtubeelSession.run(socket.getInputStream(), socket.getOutputStream(),
                    new KcpIo.Input(stream), new KcpIo.Output(stream),
                    ktubeelCache, abort, log);
        } catch (IOException e) {
            if (!isQuietClose(e)) {
                errorReporter.accept(e);
            }
        } finally {
            abort.run();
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

    private void pump(Socket socket, KcpStream stream) {
        Thread up = new Thread(() -> copy(socket, stream), "ktubeel-up");
        up.setDaemon(true);
        up.start();
        try {
            copyStreamToSocket(stream, socket);
        } finally {
            closeQuietly(socket);
            stream.close();
        }
    }

    private void copy(Socket socket, KcpStream stream) {
        byte[] buf = new byte[32 * 1024];
        try {
            InputStream in = socket.getInputStream();
            while (true) {
                int n = in.read(buf);
                if (n < 0) {
                    return;
                }
                stream.write(buf, 0, n);
            }
        } catch (IOException e) {
            // connection closed
        } finally {
            stream.close();
        }
    }

    private void copyStreamToSocket(KcpStream stream, Socket socket) {
        byte[] buf = new byte[32 * 1024];
        try {
            OutputStream out = socket.getOutputStream();
            while (true) {
                int n = stream.read(buf, 0, buf.length);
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
        client.close();
    }

    /** Thrown when the listener cannot be created. */
    public static IOException wrap(SocketException e) {
        return new IOException("cannot bind loopback listener", e);
    }
}
