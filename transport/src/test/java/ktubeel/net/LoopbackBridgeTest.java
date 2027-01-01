package ktubeel.net;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.BufferedInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import ktubeel.stream.Ktubeel;
import ktubeel.stream.McFraming;
import ktubeel.stream.PayloadCache;
import ktubeel.stream.Records;

/**
 * Auto-detection on a plain TCP bridge: a peer that answers the Ktubeel hello
 * gets the record layer, anything else falls back to raw passthrough without
 * losing the local connection.
 */
class LoopbackBridgeTest {

    @Test
    void fallsBackToRawPassthroughWhenPeerIsNotKtubeel(@TempDir Path dir) throws Exception {
        try (EchoServer echo = new EchoServer()) {
            PayloadCache cache = new PayloadCache(dir, 1024 * 1024);
            List<String> logs = new CopyOnWriteArrayList<>();
            try (LoopbackBridge bridge = LoopbackBridge.tcp("127.0.0.1", echo.port(), 2000,
                    error -> {
                    }, cache, logs::add)) {
                try (Socket local = new Socket()) {
                    local.connect(new InetSocketAddress(InetAddress.getLoopbackAddress(), bridge.port()), 2000);
                    local.setSoTimeout(8000);
                    byte[] payload = "hello raw minecraft stream".getBytes(java.nio.charset.StandardCharsets.US_ASCII);
                    local.getOutputStream().write(payload);
                    local.getOutputStream().flush();
                    byte[] got = new byte[payload.length];
                    McFraming.readFully(local.getInputStream(), got, 0, got.length);
                    assertArrayEquals(payload, got);
                }
                long deadline = System.currentTimeMillis() + 2000;
                while (System.currentTimeMillis() < deadline && logs.isEmpty()) {
                    Thread.sleep(20);
                }
                assertTrue(logs.stream().anyMatch(l -> l.contains("does not speak the Ktubeel protocol")),
                        "expected a legacy-fallback log, got " + logs);
            }
        }
    }

    @Test
    void usesRecordLayerWhenPeerAnswersTheKtubeelHello(@TempDir Path dir) throws Exception {
        List<Throwable> serverErrors = new CopyOnWriteArrayList<>();
        try (ServerSocket server = new ServerSocket(0, 4, InetAddress.getLoopbackAddress())) {
            Thread peer = new Thread(() -> {
                try (Socket socket = server.accept()) {
                    socket.setSoTimeout(5000);
                    InputStream in = new BufferedInputStream(socket.getInputStream(), 4096);
                    OutputStream out = socket.getOutputStream();
                    byte[] head = new byte[14];
                    McFraming.readFully(in, head, 0, head.length);
                    assertArrayEquals(Ktubeel.MAGIC_HELLO, java.util.Arrays.copyOfRange(head, 0, 4));
                    byte[] ack = new byte[11];
                    System.arraycopy(Ktubeel.MAGIC_ACK, 0, ack, 0, 4);
                    ack[5] = (byte) Ktubeel.PROTOCOL_VERSION;
                    ack[10] = (byte) Ktubeel.STATUS_OK;
                    out.write(ack);
                    out.flush();

                    Records.Reader records = new Records.Reader(in);
                    byte[] record = records.readRecord();
                    assertEquals(Ktubeel.RECORD_RAW_PACKET, record[0]);
                    assertArrayEquals(new byte[]{0x01, 0x02, 0x03, 0x04}, java.util.Arrays.copyOfRange(record, 1, record.length));
                } catch (Throwable t) {
                    serverErrors.add(t);
                }
            }, "ktubeel-scripted-peer");
            peer.setDaemon(true);
            peer.start();

            PayloadCache cache = new PayloadCache(dir, 1024 * 1024);
            List<String> logs = new CopyOnWriteArrayList<>();
            try (LoopbackBridge bridge = LoopbackBridge.tcp("127.0.0.1", server.getLocalPort(), 2000,
                    error -> {
                    }, cache, logs::add)) {
                try (Socket local = new Socket()) {
                    local.connect(new InetSocketAddress(InetAddress.getLoopbackAddress(), bridge.port()), 2000);
                    local.setSoTimeout(8000);
                    OutputStream out = local.getOutputStream();
                    byte[] payload = {0x01, 0x02, 0x03, 0x04};
                    McFraming.writeFrame(out, false, -1, payload, 0, payload.length);
                    out.flush();
                    peer.join(4000);
                }
                assertTrue(serverErrors.isEmpty(), "scripted peer failed: " + serverErrors);
                assertTrue(peer.isAlive() || serverErrors.isEmpty());
            }
        }
    }

    /** Minimal echo server that accepts any number of connections. */
    private static final class EchoServer implements AutoCloseable {
        private final ServerSocket server;
        private volatile boolean running = true;

        EchoServer() throws IOException {
            server = new ServerSocket(0, 16, InetAddress.getLoopbackAddress());
            Thread t = new Thread(this::loop, "echo-server");
            t.setDaemon(true);
            t.start();
        }

        int port() {
            return server.getLocalPort();
        }

        private void loop() {
            while (running) {
                try {
                    Socket socket = server.accept();
                    Thread worker = new Thread(() -> echo(socket), "echo-conn");
                    worker.setDaemon(true);
                    worker.start();
                } catch (IOException e) {
                    return;
                }
            }
        }

        private void echo(Socket socket) {
            try (Socket s = socket) {
                byte[] buf = new byte[8192];
                InputStream in = s.getInputStream();
                OutputStream out = s.getOutputStream();
                int n;
                while ((n = in.read(buf)) >= 0) {
                    out.write(buf, 0, n);
                    out.flush();
                }
            } catch (IOException ignored) {
                // probe connections are closed mid-way on purpose
            }
        }

        @Override
        public void close() throws IOException {
            running = false;
            server.close();
        }
    }
}
