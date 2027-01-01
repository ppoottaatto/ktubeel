package ktubeel.stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Random;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class StreamProtocolTest {

    @Test
    void varIntRoundTrip() throws Exception {
        int[] values = {0, 1, 2, 127, 128, 255, 16383, 16384, 2097151, 2097152, 268435455, 268435456, -1, Integer.MIN_VALUE};
        for (int value : values) {
            byte[] encoded = McFraming.varIntBytes(value);
            assertEquals(encoded.length, McFraming.varIntSize(value), "size for " + value);
            assertEquals(value, McFraming.readVarInt(new ByteArrayInputStream(encoded)), "value " + value);
        }
        assertThrows(IOException.class, () -> McFraming.readVarInt(
                new ByteArrayInputStream(new byte[]{(byte) 0xff, (byte) 0xff, (byte) 0xff, (byte) 0xff, (byte) 0xff, 1})));
    }

    @Test
    void framingRoundTrip() throws Exception {
        byte[] random = new byte[900];
        new Random(7).nextBytes(random);
        boolean[] compressions = {false, true};
        int[] thresholds = {0, 64, 256};
        byte[][] payloads = {
                {0x00},
                repeat((byte) 'a', 120),
                random,
                repeat((byte) 0x42, 4096),
        };
        for (boolean compression : compressions) {
            for (int threshold : thresholds) {
                for (byte[] payload : payloads) {
                    ByteArrayOutputStream out = new ByteArrayOutputStream();
                    McFraming.writeFrame(out, compression, threshold, payload, 0, payload.length);
                    byte[] wire = out.toByteArray();
                    byte[] got = McFraming.readFrame(new ByteArrayInputStream(wire), compression, threshold);
                    assertArrayEquals(payload, got, "payload " + payload.length + " compression " + compression);
                    // Exactly one frame is consumed.
                    ByteArrayInputStream withTail = new ByteArrayInputStream(concat(wire, new byte[]{0x7f}));
                    McFraming.readFrame(withTail, compression, threshold);
                    assertEquals(1, withTail.available());
                }
            }
        }
        // A payload below the threshold must be sent uncompressed: length, dataLen 0, payload.
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        byte[] payload = repeat((byte) 1, 100);
        McFraming.writeFrame(out, true, 256, payload, 0, payload.length);
        byte[] wire = out.toByteArray();
        assertEquals(payload.length + 1, wire[0] & 0xff);
        assertEquals(0, wire[1]);
        assertArrayEquals(payload, Arrays.copyOfRange(wire, 2, wire.length));
    }

    @Test
    void observeTracksLoginState() {
        McFraming.State state = new McFraming.State();
        assertFalse(state.loginDone());
        assertFalse(state.compression());
        assertFalse(state.encryptionRequested());

        byte[] setCompression = {0x03, 0x40};
        assertFalse(state.observe(setCompression));
        assertTrue(state.compression());
        assertEquals(64, state.threshold());
        assertFalse(state.loginDone());

        byte[] loginSuccess = concat(new byte[]{0x02}, "player".getBytes(java.nio.charset.StandardCharsets.US_ASCII));
        assertFalse(state.observe(loginSuccess));
        assertTrue(state.loginDone());

        // After login, id 0x01 is an ordinary play packet.
        assertFalse(state.observe(new byte[]{0x01, 0x02, 0x03}));
        assertFalse(state.encryptionRequested());

        McFraming.State fresh = new McFraming.State();
        assertTrue(fresh.observe(new byte[]{0x01, 0x00}));
        assertTrue(fresh.encryptionRequested());

        // Server-list ping: the Handshake next-state (1) marks status state,
        // where packet id 0x01 is Pong and must not look like encryption.
        McFraming.State status = new McFraming.State();
        byte[] statusHandshake = concat(
                concat(new byte[]{0x00, (byte) 0x81, 0x06, 0x09},
                        "localhost".getBytes(java.nio.charset.StandardCharsets.US_ASCII)),
                new byte[]{0x00, (byte) 0xff, 0x01});
        status.observeServerbound(statusHandshake, 0, statusHandshake.length);
        assertFalse(status.observe(new byte[]{0x01, 1, 2, 3}));
        assertFalse(status.encryptionRequested());
        assertFalse(status.loginDone());

        // With a login Handshake (next-state 2) the same id is encryption.
        McFraming.State login = new McFraming.State();
        byte[] loginHandshake = concat(
                concat(new byte[]{0x00, (byte) 0x81, 0x06, 0x09},
                        "localhost".getBytes(java.nio.charset.StandardCharsets.US_ASCII)),
                new byte[]{0x00, (byte) 0xff, 0x02});
        login.observeServerbound(loginHandshake, 0, loginHandshake.length);
        assertTrue(login.observe(new byte[]{0x01, 0x00}));
        assertTrue(login.encryptionRequested());
    }

    @Test
    void recordRoundTripAndDictionary() throws Exception {
        ByteArrayOutputStream wire = new ByteArrayOutputStream();
        Records.Writer writer = new Records.Writer(wire);
        byte[] payload = repeat("the quick brown fox jumps over the lazy dog; ".getBytes(java.nio.charset.StandardCharsets.US_ASCII), 20);
        byte[] first = Records.rawPacket(payload, 0, payload.length);
        byte[] second = Records.rawPacket(payload, 0, payload.length);
        byte[] ref = Records.ref(Hashes.of(payload));
        writer.writeRecord(first);
        int afterFirst = wire.size();
        writer.writeRecord(second);
        int secondSize = wire.size() - afterFirst;
        writer.writeRecord(ref);
        assertEquals(wire.size(), writer.bytesWritten());

        // The second identical record must compress far better thanks to the history dictionary.
        assertTrue(afterFirst < first.length, "first record should already compress");
        assertTrue(secondSize < afterFirst / 2, "second identical record should use the dictionary: " + secondSize + " vs " + afterFirst);

        Records.Reader reader = new Records.Reader(new ByteArrayInputStream(wire.toByteArray()));
        assertArrayEquals(first, reader.readRecord());
        assertArrayEquals(second, reader.readRecord());
        assertArrayEquals(ref, reader.readRecord());
        assertEquals(wire.size(), reader.bytesRead());

        // A record whose declared plaintext length is absurd must be rejected.
        byte[] corrupt = wire.toByteArray();
        corrupt[0] = 0x7f;
        assertThrows(IOException.class, () -> new Records.Reader(new ByteArrayInputStream(corrupt)).readRecord());
        // A truncated record must be rejected too.
        byte[] truncated = Arrays.copyOf(wire.toByteArray(), afterFirst - 3);
        assertThrows(IOException.class, () -> new Records.Reader(new ByteArrayInputStream(truncated)).readRecord());
    }

    @Test
    void largeRecordRoundTrip() throws Exception {
        byte[] payload = new byte[512 * 1024];
        new Random(11).nextBytes(payload);
        ByteArrayOutputStream wire = new ByteArrayOutputStream();
        Records.Writer writer = new Records.Writer(wire);
        writer.writeRecord(Records.rawPacket(payload, 0, payload.length));
        byte[] got = new Records.Reader(new ByteArrayInputStream(wire.toByteArray())).readRecord();
        assertEquals(payload.length + 1, got.length);
        assertEquals(Ktubeel.RECORD_RAW_PACKET, got[0]);
        assertArrayEquals(payload, Arrays.copyOfRange(got, 1, got.length));
    }

    @Test
    void sessionRingMatchesGatewayAlgorithm() {
        SessionRing ring = new SessionRing(1000);
        String h1 = Hashes.of(new byte[]{1});
        String h2 = Hashes.of(new byte[]{2});
        String h3 = Hashes.of(new byte[]{3});
        assertEquals(0, ring.size());
        ring.add(h1, 400);
        ring.add(h2, 400);
        assertEquals(800, ring.size());
        assertTrue(ring.has(h1));
        assertTrue(ring.has(h2));

        List<String> evicted = ring.add(h3, 400);
        assertEquals(800, ring.size());
        assertEquals(List.of(h1), evicted);
        assertFalse(ring.has(h1));
        assertTrue(ring.has(h2));

        // A duplicate hash is counted twice; evicting the old copy keeps the new one.
        evicted = ring.add(h2, 700);
        assertEquals(List.of(h3), evicted);
        assertEquals(700, ring.size());
        assertTrue(ring.has(h2));

        // Oversized entries evict themselves and everything else.
        ring.add(h1, 5000);
        assertEquals(0, ring.size());
        assertFalse(ring.has(h1));
        assertFalse(ring.has(h2));
    }

    @Test
    void hashesAreStable() {
        byte[] payload = "hello ktubeel".getBytes(java.nio.charset.StandardCharsets.US_ASCII);
        String hash = Hashes.of(payload);
        assertTrue(Hashes.isHash(hash));
        assertEquals(32, hash.length());
        assertEquals(hash, Hashes.fromBytes(Hashes.bytes(hash), 0));
        assertFalse(Hashes.isHash(hash.toUpperCase(java.util.Locale.ROOT)));
        assertFalse(Hashes.isHash("short"));
        assertFalse(Hashes.isHash(null));
        assertEquals(hash, Hashes.of(payload, 0, payload.length));
    }

    @Test
    void payloadCacheStoresAndServesManifest(@TempDir Path dir) throws Exception {
        PayloadCache cache = new PayloadCache(dir, 64 * 1024);
        assertEquals(0, cache.count());
        byte[] payload = repeat((byte) 0x33, 1024);
        String hash = Hashes.of(payload);
        cache.put(hash, payload, 0, payload.length);
        assertEquals(1, cache.count());
        assertArrayEquals(payload, cache.get(hash));
        assertEquals(List.of(hash), cache.manifest(10));
        assertNull(cache.get(Hashes.of(new byte[]{9})));

        // Reopening picks up the cached payload and serves it again.
        PayloadCache reopened = new PayloadCache(dir, 64 * 1024);
        assertEquals(1, reopened.count());
        assertArrayEquals(payload, reopened.get(hash));
        assertEquals(List.of(hash), reopened.manifest(10));

        // Cacheable sizes only.
        byte[] small = repeat((byte) 1, 10);
        reopened.put(Hashes.of(small), small, 0, small.length);
        assertEquals(1, reopened.count());

        // A damaged file is rejected instead of being served as a wrong payload.
        Files.write(dir.resolve(hash), new byte[]{1, 2, 3});
        assertNull(reopened.get(hash));
        assertEquals(0, reopened.count());
    }

    @Test
    void payloadCacheEvictsOldestEntries(@TempDir Path dir) throws Exception {
        PayloadCache cache = new PayloadCache(dir, 2000);
        String h1 = Hashes.of(repeat((byte) 1, 800));
        String h2 = Hashes.of(repeat((byte) 2, 800));
        String h3 = Hashes.of(repeat((byte) 3, 800));
        byte[] p1 = repeat((byte) 1, 800);
        byte[] p2 = repeat((byte) 2, 800);
        byte[] p3 = repeat((byte) 3, 800);
        cache.put(h1, p1, 0, p1.length);
        Thread.sleep(5);
        cache.put(h2, p2, 0, p2.length);
        Thread.sleep(5);
        cache.put(h3, p3, 0, p3.length);
        assertTrue(cache.count() <= 2, "cache should have evicted to stay under its budget, has " + cache.count());
        assertNotNull(cache.get(h3), "most recent entry must survive");
    }

    static byte[] repeat(byte value, int count) {
        byte[] out = new byte[count];
        Arrays.fill(out, value);
        return out;
    }

    static byte[] repeat(byte[] pattern, int times) {
        byte[] out = new byte[pattern.length * times];
        for (int i = 0; i < times; i++) {
            System.arraycopy(pattern, 0, out, i * pattern.length, pattern.length);
        }
        return out;
    }

    static byte[] concat(byte[] a, byte[] b) {
        byte[] out = new byte[a.length + b.length];
        System.arraycopy(a, 0, out, 0, a.length);
        System.arraycopy(b, 0, out, a.length, b.length);
        return out;
    }
}
