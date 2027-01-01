package ktubeel.stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.BufferedInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.PipedInputStream;
import java.io.PipedOutputStream;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * In-JVM round trip of {@link KtubeelSession} against a scripted gateway that
 * uses the same protocol classes the gateway uses on its side of the wire.
 */
class KtubeelSessionTest {

    private static final int THRESHOLD = 64;

    @Test
    void sessionResolvesManifestReferencesAndForwardsBothDirections(@TempDir Path dir) throws Exception {
        byte[] big = new byte[20000];
        new Random(3).nextBytes(big);
        big[0] = 0x25;
        String bigHash = Hashes.of(big);

        PayloadCache cache = new PayloadCache(dir, 1024 * 1024);
        cache.put(bigHash, big, 0, big.length);

        try (Harness h = new Harness(cache)) {
            InputStream gwIn = new BufferedInputStream(h.gwFromBridge, 65536);
            OutputStream gwOut = h.gwToBridge;
            InputStream mcIn = new BufferedInputStream(h.mcFromBridge, 65536);

            List<String> manifest = readHello(gwIn);
            assertEquals(List.of(bigHash), manifest);
            writeAck(gwOut, Ktubeel.PROTOCOL_VERSION, Ktubeel.STATUS_OK);

            Records.Writer gw = new Records.Writer(gwOut);
            byte[] setCompression = {0x03, THRESHOLD};
            byte[] loginSuccess = StreamProtocolTest.concat(new byte[]{0x02}, "ktubeel-login".getBytes(java.nio.charset.StandardCharsets.US_ASCII));
            gw.writeRecord(Ktubeel.RECORD_RAW_PACKET, setCompression, 0, setCompression.length);
            gw.writeRecord(Ktubeel.RECORD_RAW_PACKET, loginSuccess, 0, loginSuccess.length);
            byte[] ref = Records.ref(bigHash);
            gw.writeRecord(ref);
            gw.writeRecord(ref);
            gwOut.flush();

            // Local Minecraft side, tracking its own framing state.
            McFraming.State mc = new McFraming.State();
            byte[] first = McFraming.readFrame(mcIn, false, -1);
            assertArrayEquals(setCompression, first);
            mc.observe(first);
            assertArrayEquals(loginSuccess, McFraming.readFrame(mcIn, mc));
            mc.observe(loginSuccess);
            assertArrayEquals(big, McFraming.readFrame(mcIn, mc));
            assertArrayEquals(big, McFraming.readFrame(mcIn, mc));

            // Serverbound frames arrive at the gateway as raw packet records.
            OutputStream mcOut = h.mcToBridge;
            Records.Reader gwReader = new Records.Reader(gwIn);
            byte[] sb1 = new byte[600];
            new Random(5).nextBytes(sb1);
            sb1[0] = 0x0B;
            McFraming.writeFrame(mcOut, mc.compression(), mc.threshold(), sb1, 0, sb1.length);
            mcOut.flush();
            byte[] record = gwReader.readRecord();
            assertEquals(Ktubeel.RECORD_RAW_PACKET, record[0]);
            assertArrayEquals(sb1, Arrays.copyOfRange(record, 1, record.length));

            byte[] sb2 = {0x0C, 1, 2, 3, 4, 5};
            McFraming.writeFrame(mcOut, mc.compression(), mc.threshold(), sb2, 0, sb2.length);
            mcOut.flush();
            record = gwReader.readRecord();
            assertEquals(Ktubeel.RECORD_RAW_PACKET, record[0]);
            assertArrayEquals(sb2, Arrays.copyOfRange(record, 1, record.length));

            // Closing the local side ends the session cleanly.
            mcOut.close();
            h.awaitSession();
            assertNull(h.error, "session ended with error: " + h.error);
            assertFalse(h.sessionThread.isAlive());
        }
    }

    @Test
    void sessionRemembersRawPacketsInTheSessionRingAndOnDisk(@TempDir Path dir) throws Exception {
        byte[] big = new byte[4096];
        new Random(9).nextBytes(big);
        big[0] = 0x1F;
        String bigHash = Hashes.of(big);
        PayloadCache cache = new PayloadCache(dir, 1024 * 1024);

        try (Harness h = new Harness(cache)) {
            InputStream gwIn = new BufferedInputStream(h.gwFromBridge, 65536);
            OutputStream gwOut = h.gwToBridge;
            InputStream mcIn = new BufferedInputStream(h.mcFromBridge, 65536);

            assertEquals(List.of(), readHello(gwIn));
            writeAck(gwOut, Ktubeel.PROTOCOL_VERSION, Ktubeel.STATUS_OK);

            Records.Writer gw = new Records.Writer(gwOut);
            byte[] setCompression = {0x03, THRESHOLD};
            byte[] loginSuccess = {0x02, 'x'};
            gw.writeRecord(Ktubeel.RECORD_RAW_PACKET, setCompression, 0, setCompression.length);
            gw.writeRecord(Ktubeel.RECORD_RAW_PACKET, loginSuccess, 0, loginSuccess.length);
            gw.writeRecord(Ktubeel.RECORD_RAW_PACKET, big, 0, big.length);
            // The ring on both sides now contains big, so a reference resolves.
            gw.writeRecord(Records.ref(bigHash));
            gwOut.flush();

            McFraming.State mc = new McFraming.State();
            byte[] first = McFraming.readFrame(mcIn, false, -1);
            mc.observe(first);
            assertArrayEquals(setCompression, first);
            byte[] second = McFraming.readFrame(mcIn, mc);
            mc.observe(second);
            assertArrayEquals(loginSuccess, second);
            assertArrayEquals(big, McFraming.readFrame(mcIn, mc));
            assertArrayEquals(big, McFraming.readFrame(mcIn, mc));

            // Wait briefly for the disk write done on the downlink thread.
            long deadline = System.currentTimeMillis() + 3000;
            byte[] fromDisk = null;
            while (System.currentTimeMillis() < deadline) {
                fromDisk = cache.get(bigHash);
                if (fromDisk != null) {
                    break;
                }
                Thread.sleep(20);
            }
            assertNotNull(fromDisk, "raw packet should have been stored in the payload cache");
            assertArrayEquals(big, fromDisk);

            h.mcToBridge.close();
            h.awaitSession();
            assertNull(h.error, "session ended with error: " + h.error);
        }
    }

    @Test
    void sessionSwitchesToRawPassthroughAfterEncryptionResponse() throws Exception {
        try (Harness h = new Harness(null)) {
            InputStream gwIn = new BufferedInputStream(h.gwFromBridge, 65536);
            OutputStream gwOut = h.gwToBridge;
            InputStream mcIn = new BufferedInputStream(h.mcFromBridge, 65536);

            assertEquals(List.of(), readHello(gwIn));
            writeAck(gwOut, Ktubeel.PROTOCOL_VERSION, Ktubeel.STATUS_OK);

            Records.Writer gw = new Records.Writer(gwOut);
            byte[] encryptionRequest = {0x01, 'k', 'e', 'y', 1, 2, 3};
            gw.writeRecord(Ktubeel.RECORD_RAW_PACKET, encryptionRequest, 0, encryptionRequest.length);
            gwOut.flush();

            byte[] frame = McFraming.readFrame(mcIn, false, -1);
            assertArrayEquals(encryptionRequest, frame);
            McFraming.State mc = new McFraming.State();
            assertTrue(mc.observe(frame));

            // Minecraft answers with the Encryption Response frame (id 0x01).
            byte[] response = {0x01, (byte) 0xAA, (byte) 0xBB, (byte) 0xCC};
            McFraming.writeFrame(h.mcToBridge, false, -1, response, 0, response.length);
            h.mcToBridge.flush();

            Records.Reader gwReader = new Records.Reader(gwIn);
            byte[] record = gwReader.readRecord();
            assertEquals(Ktubeel.RECORD_RAW_PACKET, record[0]);
            assertArrayEquals(response, Arrays.copyOfRange(record, 1, record.length));
            record = gwReader.readRecord();
            assertEquals(1, record.length);
            assertEquals(Ktubeel.RECORD_RAW_SWITCH, record[0]);

            // From here on, both directions are opaque.
            byte[] up = {9, 8, 7, 6, 5};
            h.mcToBridge.write(up);
            h.mcToBridge.flush();
            byte[] got = new byte[up.length];
            McFraming.readFully(gwIn, got, 0, got.length);
            assertArrayEquals(up, got);

            byte[] down = {1, 2, 3, 4, 5, 6, 7};
            gwOut.write(down);
            gwOut.flush();
            byte[] gotDown = new byte[down.length];
            McFraming.readFully(mcIn, gotDown, 0, gotDown.length);
            assertArrayEquals(down, gotDown);

            h.mcToBridge.close();
            h.awaitSession();
            assertNull(h.error, "session ended with error: " + h.error);
        }
    }

    @Test
    void sessionRejectsNonKtubeelGateway() throws Exception {
        try (Harness h = new Harness(null)) {
            InputStream gwIn = new BufferedInputStream(h.gwFromBridge, 65536);
            OutputStream gwOut = h.gwToBridge;
            readHello(gwIn);
            // Answer like a plain Minecraft server would: not KTBA.
            gwOut.write(new byte[]{0x02, 0x05, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F, 0x10, 0x11, 0x12});
            gwOut.flush();
            h.awaitSession();
            assertNotNull(h.error, "session must fail when the gateway does not answer KTBA");
            assertTrue(h.error instanceof KtubeelSession.NotKtubeelException, h.error.toString());
            assertTrue(String.valueOf(h.error.getMessage()).contains("Ktubeel hello"), h.error.toString());
        }
    }

    @Test
    void handshakeTimesOutWhenTheGatewayIsSilent() throws Exception {
        try (Harness h = new Harness(null, 200)) {
            // Consume the hello so the probe is known to have been sent.
            readHello(new BufferedInputStream(h.gwFromBridge, 65536));
            long started = System.nanoTime();
            h.awaitSession();
            long elapsedMs = (System.nanoTime() - started) / 1_000_000L;
            assertNotNull(h.error, "a silent gateway must fail the handshake");
            assertTrue(h.error instanceof KtubeelSession.NotKtubeelException, h.error.toString());
            assertTrue(elapsedMs < 3000, "handshake timeout took " + elapsedMs + " ms");
        }
    }

    private static List<String> readHello(InputStream gwIn) throws IOException {
        byte[] head = new byte[14];
        McFraming.readFully(gwIn, head, 0, 14);
        assertArrayEquals(Ktubeel.MAGIC_HELLO, Arrays.copyOfRange(head, 0, 4));
        int version = ((head[4] & 0xff) << 8) | (head[5] & 0xff);
        assertEquals(Ktubeel.PROTOCOL_VERSION, version);
        assertEquals(0, ((head[6] & 0xff) << 24) | ((head[7] & 0xff) << 16) | ((head[8] & 0xff) << 8) | (head[9] & 0xff));
        int count = ((head[10] & 0xff) << 24) | ((head[11] & 0xff) << 16) | ((head[12] & 0xff) << 8) | (head[13] & 0xff);
        List<String> hashes = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            byte[] raw = new byte[16];
            McFraming.readFully(gwIn, raw, 0, 16);
            hashes.add(Hashes.fromBytes(raw, 0));
        }
        return hashes;
    }

    private static void writeAck(OutputStream gwOut, int version, int status) throws IOException {
        byte[] ack = new byte[11];
        System.arraycopy(Ktubeel.MAGIC_ACK, 0, ack, 0, 4);
        ack[4] = (byte) (version >>> 8);
        ack[5] = (byte) version;
        ack[10] = (byte) status;
        gwOut.write(ack);
        gwOut.flush();
    }

    /** Piped streams wiring a KtubeelSession between a fake gateway and a fake Minecraft client. */
    private static final class Harness implements AutoCloseable {
        final PipedInputStream bridgeLocalIn;
        final PipedOutputStream mcToBridge = new PipedOutputStream();
        final PipedInputStream mcFromBridge;
        final PipedOutputStream bridgeLocalOut = new PipedOutputStream();
        final PipedInputStream bridgeTunnelIn;
        final PipedOutputStream gwToBridge = new PipedOutputStream();
        final PipedInputStream gwFromBridge;
        final PipedOutputStream bridgeTunnelOut = new PipedOutputStream();
        final Thread sessionThread;
        volatile Throwable error;

        Harness(PayloadCache cache) throws IOException {
            this(cache, Ktubeel.HANDSHAKE_TIMEOUT_MS);
        }

        Harness(PayloadCache cache, long handshakeTimeoutMs) throws IOException {
            bridgeLocalIn = new PipedInputStream(mcToBridge, 65536);
            mcFromBridge = new PipedInputStream(bridgeLocalOut, 65536);
            bridgeTunnelIn = new PipedInputStream(gwToBridge, 65536);
            gwFromBridge = new PipedInputStream(bridgeTunnelOut, 65536);
            sessionThread = new Thread(() -> {
                try {
                    KtubeelSession.run(bridgeLocalIn, bridgeLocalOut, bridgeTunnelIn, bridgeTunnelOut,
                            cache, this::abort, null, handshakeTimeoutMs);
                } catch (Throwable t) {
                    error = t;
                }
            }, "ktubeel-session-test");
            sessionThread.setDaemon(true);
            sessionThread.start();
        }

        void abort() {
            closeQuietly(mcToBridge);
            closeQuietly(bridgeLocalIn);
            closeQuietly(bridgeLocalOut);
            closeQuietly(mcFromBridge);
            closeQuietly(gwToBridge);
            closeQuietly(bridgeTunnelIn);
            closeQuietly(bridgeTunnelOut);
            closeQuietly(gwFromBridge);
        }

        void awaitSession() throws InterruptedException {
            sessionThread.join(5000);
            if (sessionThread.isAlive()) {
                abort();
                sessionThread.join(2000);
            }
        }

        @Override
        public void close() {
            abort();
        }

        private static void closeQuietly(java.io.Closeable closeable) {
            try {
                closeable.close();
            } catch (IOException ignored) {
                // nothing to do
            }
        }
    }
}
