package ktubeel.stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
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

            SessionStats stats = SessionStats.current();
            assertNotNull(stats);
            assertTrue(stats.ktubeel());
            assertTrue(stats.ended());
            assertEquals(2, stats.references());
            assertEquals(40000, stats.referencedBytes());
            assertFalse(stats.hasServerStats(), "no stats record was sent by the fake gateway");
            assertTrue(stats.vanillaTx() > 0, "local Minecraft socket bytes should be counted");
            assertTrue(stats.wireRx() > 0);
            assertTrue(stats.wireTx() > 0);
            assertTrue(stats.wireRx() + stats.wireTx() > 0);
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
            SessionStats stats = SessionStats.current();
            assertNotNull(stats);
            assertTrue(stats.rawFallback(), "the overlay must know the connection fell back to raw bytes");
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

    @Test
    void sessionDecodesBatchRecordsWhenNegotiated() throws Exception {
        try (Harness h = new Harness(null)) {
            InputStream gwIn = new BufferedInputStream(h.gwFromBridge, 65536);
            OutputStream gwOut = h.gwToBridge;
            InputStream mcIn = new BufferedInputStream(h.mcFromBridge, 65536);

            assertEquals(List.of(), readHello(gwIn));
            writeAck(gwOut, Ktubeel.PROTOCOL_VERSION, Ktubeel.FLAG_BATCH, Ktubeel.STATUS_OK);

            Records.Writer gw = new Records.Writer(gwOut);
            byte[] statsRecord = new byte[9];
            statsRecord[0] = Ktubeel.RECORD_SERVER_STATS;
            statsRecord[5] = 0x12;
            statsRecord[6] = 0x34;
            statsRecord[7] = 0x56;
            statsRecord[8] = 0x78;
            gw.writeRecord(statsRecord);
            byte[] first = {0x0A, 1, 2, 3};
            byte[] second = {0x0B, 4, 5, 6, 7};
            gw.writeRecord(batchOf(first, second));
            gwOut.flush();

            McFraming.State mc = new McFraming.State();
            assertArrayEquals(first, McFraming.readFrame(mcIn, false, -1));
            assertArrayEquals(second, McFraming.readFrame(mcIn, false, -1));
            long deadline = System.currentTimeMillis() + 2000;
            while (!SessionStats.current().hasServerStats() && System.currentTimeMillis() < deadline) {
                Thread.sleep(10);
            }
            assertTrue(SessionStats.current().hasServerStats());
            assertEquals(0x12345678L, SessionStats.current().vanillaRx());

            h.mcToBridge.close();
            h.awaitSession();
            assertNull(h.error, "session ended with error: " + h.error);
        }
    }

    @Test
    void sessionBatchesServerboundFramesWhenNegotiated() throws Exception {
        try (Harness h = new Harness(null)) {
            InputStream gwIn = new BufferedInputStream(h.gwFromBridge, 65536);
            OutputStream gwOut = h.gwToBridge;

            assertEquals(List.of(), readHello(gwIn));
            writeAck(gwOut, Ktubeel.PROTOCOL_VERSION, Ktubeel.FLAG_BATCH, Ktubeel.STATUS_OK);

            byte[] first = {0x0A, 1, 2, 3};
            byte[] second = {0x0B, 4, 5};
            byte[] third = {0x0C};
            ByteArrayOutputStream frames = new ByteArrayOutputStream();
            McFraming.writeFrame(frames, false, -1, first, 0, first.length);
            McFraming.writeFrame(frames, false, -1, second, 0, second.length);
            McFraming.writeFrame(frames, false, -1, third, 0, third.length);
            // Deliver all three frames in one write so they are available to
            // the uplink loop well inside the batch delay window.
            h.mcToBridge.write(frames.toByteArray());
            h.mcToBridge.flush();

            Records.Reader reader = new Records.Reader(gwIn);
            byte[] record = reader.readRecord();
            assertEquals(Ktubeel.RECORD_BATCH, record[0]);
            List<byte[]> entries = parseBatch(record);
            assertEquals(3, entries.size());
            assertArrayEquals(first, entries.get(0));
            assertArrayEquals(second, entries.get(1));
            assertArrayEquals(third, entries.get(2));

            h.mcToBridge.close();
            h.awaitSession();
            assertNull(h.error, "session ended with error: " + h.error);
        }
    }

    private static byte[] batchOf(byte[]... payloads) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.write(Ktubeel.RECORD_BATCH);
        for (byte[] payload : payloads) {
            out.write(Ktubeel.RECORD_RAW_PACKET);
            int len = payload.length;
            out.write((len >>> 24) & 0xff);
            out.write((len >>> 16) & 0xff);
            out.write((len >>> 8) & 0xff);
            out.write(len & 0xff);
            out.write(payload, 0, payload.length);
        }
        return out.toByteArray();
    }

    private static List<byte[]> parseBatch(byte[] plain) {
        List<byte[]> entries = new ArrayList<>();
        int p = 1;
        while (p < plain.length) {
            int type = plain[p] & 0xff;
            assertEquals(Ktubeel.RECORD_RAW_PACKET, type);
            int len = ((plain[p + 1] & 0xff) << 24) | ((plain[p + 2] & 0xff) << 16)
                    | ((plain[p + 3] & 0xff) << 8) | (plain[p + 4] & 0xff);
            p += 5;
            entries.add(Arrays.copyOfRange(plain, p, p + len));
            p += len;
        }
        return entries;
    }

    private static List<String> readHello(InputStream gwIn) throws IOException {
        byte[] head = new byte[14];
        McFraming.readFully(gwIn, head, 0, 14);
        assertArrayEquals(Ktubeel.MAGIC_HELLO, Arrays.copyOfRange(head, 0, 4));
        int version = ((head[4] & 0xff) << 8) | (head[5] & 0xff);
        assertEquals(Ktubeel.PROTOCOL_VERSION, version);
        assertEquals(Ktubeel.FLAG_BATCH | Ktubeel.FLAG_STATS, ((head[6] & 0xff) << 24) | ((head[7] & 0xff) << 16) | ((head[8] & 0xff) << 8) | (head[9] & 0xff));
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
        writeAck(gwOut, version, 0, status);
    }

    private static void writeAck(OutputStream gwOut, int version, int flags, int status) throws IOException {
        byte[] ack = new byte[11];
        System.arraycopy(Ktubeel.MAGIC_ACK, 0, ack, 0, 4);
        ack[4] = (byte) (version >>> 8);
        ack[5] = (byte) version;
        ack[6] = (byte) (flags >>> 24);
        ack[7] = (byte) (flags >>> 16);
        ack[8] = (byte) (flags >>> 8);
        ack[9] = (byte) flags;
        ack[10] = (byte) status;
        gwOut.write(ack);
        gwOut.flush();
    }

    /**
     * Streams wiring a KtubeelSession between a fake gateway and a fake
     * Minecraft client. A plain blocking byte pipe is used instead of
     * {@link java.io.PipedInputStream}, whose thread-death bookkeeping breaks
     * when the ack is read on a short-lived timeout helper thread.
     */
    private static final class Harness implements AutoCloseable {
        final BlockingPipe mcToBridgePipe = new BlockingPipe();
        final BlockingPipe bridgeToMcPipe = new BlockingPipe();
        final BlockingPipe gwToBridgePipe = new BlockingPipe();
        final BlockingPipe bridgeToGwPipe = new BlockingPipe();

        final OutputStream mcToBridge = mcToBridgePipe.output();
        final InputStream mcFromBridge = bridgeToMcPipe.input();
        final OutputStream gwToBridge = gwToBridgePipe.output();
        final InputStream gwFromBridge = bridgeToGwPipe.input();
        final InputStream bridgeLocalIn = mcToBridgePipe.input();
        final OutputStream bridgeLocalOut = bridgeToMcPipe.output();
        final InputStream bridgeTunnelIn = gwToBridgePipe.input();
        final OutputStream bridgeTunnelOut = bridgeToGwPipe.output();
        final Thread sessionThread;
        volatile Throwable error;

        Harness(PayloadCache cache) throws IOException {
            this(cache, Ktubeel.HANDSHAKE_TIMEOUT_MS);
        }

        Harness(PayloadCache cache, long handshakeTimeoutMs) throws IOException {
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
            mcToBridgePipe.close();
            bridgeToMcPipe.close();
            gwToBridgePipe.close();
            bridgeToGwPipe.close();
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
    }

    /** Simple thread-agnostic blocking byte pipe used by the test harness. */
    private static final class BlockingPipe {
        private final java.util.ArrayDeque<byte[]> chunks = new java.util.ArrayDeque<>();
        private byte[] current;
        private int currentPos;
        private boolean closed;

        synchronized void write(byte[] b, int off, int len) throws IOException {
            if (len == 0) {
                return;
            }
            if (closed) {
                throw new IOException("pipe closed");
            }
            chunks.add(Arrays.copyOfRange(b, off, off + len));
            notifyAll();
        }

        synchronized int read(byte[] b, int off, int len) throws IOException {
            if (len == 0) {
                return 0;
            }
            while (current == null && chunks.isEmpty() && !closed) {
                try {
                    wait();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException("interrupted", e);
                }
            }
            if (current == null && chunks.isEmpty()) {
                return -1;
            }
            if (current == null) {
                current = chunks.poll();
                currentPos = 0;
            }
            int n = Math.min(len, current.length - currentPos);
            System.arraycopy(current, currentPos, b, off, n);
            currentPos += n;
            if (currentPos >= current.length) {
                current = null;
                currentPos = 0;
            }
            return n;
        }

        synchronized void close() {
            closed = true;
            notifyAll();
        }

        InputStream input() {
            return new InputStream() {
                @Override
                public int read() throws IOException {
                    byte[] one = new byte[1];
                    int n = BlockingPipe.this.read(one, 0, 1);
                    return n < 0 ? -1 : one[0] & 0xff;
                }

                @Override
                public int read(byte[] b, int off, int len) throws IOException {
                    return BlockingPipe.this.read(b, off, len);
                }

                @Override
                public void close() {
                    BlockingPipe.this.close();
                }
            };
        }

        OutputStream output() {
            return new OutputStream() {
                @Override
                public void write(int b) throws IOException {
                    BlockingPipe.this.write(new byte[]{(byte) b}, 0, 1);
                }

                @Override
                public void write(byte[] b, int off, int len) throws IOException {
                    BlockingPipe.this.write(b, off, len);
                }

                @Override
                public void close() {
                    BlockingPipe.this.close();
                }
            };
        }
    }
}
