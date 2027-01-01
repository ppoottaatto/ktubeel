package ktubeel.stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;

/**
 * Exercises {@link ResumableLink} against a scripted TCP peer: a dropped
 * connection is replaced, the resume exchange reports byte offsets and both
 * directions continue without loss or duplication.
 */
class ResumableLinkTest {

    @Test
    void resumesBothDirectionsFromCommittedOffsets() throws Exception {
        byte[] clientBytes = new byte[150];
        byte[] serverBytes = new byte[100];
        for (int i = 0; i < clientBytes.length; i++) {
            clientBytes[i] = (byte) (i * 7 + 3);
        }
        for (int i = 0; i < serverBytes.length; i++) {
            serverBytes[i] = (byte) (i * 11 + 1);
        }
        byte[] token = new byte[16];
        for (int i = 0; i < token.length; i++) {
            token[i] = (byte) (0xa0 + i);
        }

        AtomicReference<Throwable> serverError = new AtomicReference<>();
        CountDownLatch readFirst100 = new CountDownLatch(1);
        CountDownLatch resumedReplayOk = new CountDownLatch(1);
        try (ServerSocket server = new ServerSocket(0, 4, InetAddress.getLoopbackAddress())) {
            Thread peer = new Thread(() -> {
                try {
                    try (Socket conn1 = server.accept()) {
                        conn1.setTcpNoDelay(true);
                        OutputStream out = conn1.getOutputStream();
                        // Send the first 30 bytes of the server -> client stream.
                        out.write(serverBytes, 0, 30);
                        out.flush();
                        // Read the first 100 bytes of the client -> server stream.
                        byte[] got = new byte[100];
                        McFraming.readFully(conn1.getInputStream(), got, 0, got.length);
                        assertArrayEquals(Arrays.copyOfRange(clientBytes, 0, 100), got,
                                "initial client bytes");
                        readFirst100.countDown();
                        // Simulate an abrupt network drop.
                        conn1.setSoLinger(true, 0);
                    }
                    try (Socket conn2 = server.accept()) {
                        conn2.setTcpNoDelay(true);
                        conn2.setSoTimeout(8000);
                        InputStream in = conn2.getInputStream();
                        OutputStream out = conn2.getOutputStream();
                        byte[] req = new byte[38];
                        McFraming.readFully(in, req, 0, req.length);
                        assertArrayEquals(ResumableLink.MAGIC_RESUME_REQ, Arrays.copyOfRange(req, 0, 4));
                        assertArrayEquals(token, Arrays.copyOfRange(req, 6, 22));
                        long attempt = ByteBuffer.wrap(req, 22, 8).getLong();
                        long clientRecv = ByteBuffer.wrap(req, 30, 8).getLong();
                        assertTrue(attempt >= 1, "attempt should increase");
                        assertEquals(30L, clientRecv, "client must request replay from its committed offset");

                        // Ack: status OK, server has received 100 bytes from the client.
                        ByteBuffer ack = ByteBuffer.allocate(16);
                        ack.put(ResumableLink.MAGIC_RESUME_ACK);
                        ack.putShort((short) ResumableLink.RESUME_VERSION);
                        ack.put((byte) ResumableLink.RESUME_OK);
                        ack.put((byte) 0);
                        ack.putLong(100L);
                        out.write(ack.array());
                        // Replay server -> client bytes from the requested offset,
                        // then the tail produced after the drop.
                        out.write(serverBytes, 30, serverBytes.length - 30);
                        out.flush();

                        // Client -> server replay starts at offset 100.
                        byte[] replay = new byte[50];
                        McFraming.readFully(in, replay, 0, replay.length);
                        assertArrayEquals(Arrays.copyOfRange(clientBytes, 100, 150), replay,
                                "client replay bytes");
                        resumedReplayOk.countDown();
                    }
                } catch (Throwable t) {
                    serverError.set(t);
                    readFirst100.countDown();
                    resumedReplayOk.countDown();
                }
            }, "resume-test-peer");
            peer.setDaemon(true);
            peer.start();

            Socket first = new Socket();
            first.connect(new InetSocketAddress(InetAddress.getLoopbackAddress(), server.getLocalPort()), 2000);
            first.setTcpNoDelay(true);
            LinkTransport initial = new TcpTransport(first);
            ResumableLink link = new ResumableLink(token, initial, timeoutMs -> {
                Socket s = new Socket();
                s.connect(new InetSocketAddress(InetAddress.getLoopbackAddress(), server.getLocalPort()), 2000);
                s.setTcpNoDelay(true);
                return new TcpTransport(s);
            }, 1 << 20, 0L, 3000L, message -> {
            });
            try {
                // Receive and commit the first 30 inbound bytes.
                byte[] firstIn = new byte[30];
                McFraming.readFully(link.input(), firstIn, 0, firstIn.length);
                assertArrayEquals(Arrays.copyOfRange(serverBytes, 0, 30), firstIn);
                link.commitRead(30L);

                // Send 100 bytes which the peer reads before dropping.
                link.output().write(clientBytes, 0, 100);
                link.output().flush();
                assertTrue(readFirst100.await(5, TimeUnit.SECONDS), "peer read first 100 bytes");

                // Queue 50 more bytes while the transport is dead.
                link.output().write(clientBytes, 100, 50);
                link.output().flush();

                // The read side notices the reset with a transient error and
                // waits for the reconnect. Bytes already read in the failed
                // attempt are discarded and the whole read restarts from the
                // committed offset.
                byte[] rest = new byte[serverBytes.length - 30];
                readResilient(link, rest);
                assertArrayEquals(Arrays.copyOfRange(serverBytes, 30, serverBytes.length), rest,
                        "server replay from committed offset");
                assertTrue(resumedReplayOk.await(5, TimeUnit.SECONDS), "peer saw the replay");
                assertEquals(1L, link.resumptions());
                if (serverError.get() != null) {
                    fail("server error: " + serverError.get());
                }
            } finally {
                link.closeNow();
                peer.join(2000);
                if (serverError.get() != null) {
                    fail("server error: " + serverError.get());
                }
            }
        }
    }

    /** Reads len bytes, retrying the whole read after a link interruption. */
    private static void readResilient(ResumableLink link, byte[] buf) throws IOException {
        while (true) {
            int off = 0;
            try {
                while (off < buf.length) {
                    int n = link.input().read(buf, off, buf.length - off);
                    if (n < 0) {
                        throw new java.io.EOFException("link ended");
                    }
                    off += n;
                }
                return;
            } catch (ResumableLink.LinkInterruptedException e) {
                link.awaitRecovered();
            }
        }
    }

    private static final class TcpTransport implements LinkTransport {
        private final Socket socket;

        TcpTransport(Socket socket) {
            this.socket = socket;
        }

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
            try {
                socket.close();
            } catch (IOException ignored) {
                // best effort
            }
        }
    }
}
