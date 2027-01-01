package ktubeel.stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.nio.file.Path;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Verifies that entries advertised in a session manifest cannot be evicted mid-session. */
class PayloadCachePinTest {

    private static byte[] payload(int tag) {
        byte[] data = new byte[1000];
        data[0] = (byte) tag;
        data[1] = (byte) (tag * 7);
        return data;
    }

    @Test
    void pinnedManifestEntriesSurviveEvictionUntilUnpinned(@TempDir Path dir) throws Exception {
        PayloadCache cache = new PayloadCache(dir, 4096);
        byte[] a = payload(1);
        byte[] b = payload(2);
        byte[] c = payload(3);
        byte[] d = payload(4);
        byte[] e = payload(5);
        String ha = Hashes.of(a);
        String hb = Hashes.of(b);
        String hc = Hashes.of(c);
        String hd = Hashes.of(d);
        String he = Hashes.of(e);

        cache.put(ha, a, 0, a.length);
        Thread.sleep(10);
        List<String> manifest = cache.manifestAndPin(10);
        Thread.sleep(10);
        cache.put(hb, b, 0, b.length);
        Thread.sleep(10);
        cache.put(hc, c, 0, c.length);
        Thread.sleep(10);
        cache.put(hd, d, 0, d.length);
        Thread.sleep(10);
        cache.put(he, e, 0, e.length);

        // B and C are unpinned and older than D/E, so they are evicted first.
        assertNotNull(cache.get(ha), "pinned manifest entry was evicted");
        assertArrayEquals(a, cache.get(ha));
        assertNull(cache.get(hb));
        assertNull(cache.get(hc));
        assertNotNull(cache.get(hd));
        assertNotNull(cache.get(he));

        cache.unpin(manifest);
        byte[] f = payload(6);
        byte[] g = payload(7);
        String hf = Hashes.of(f);
        String hg = Hashes.of(g);
        Thread.sleep(10);
        cache.put(hf, f, 0, f.length);
        Thread.sleep(10);
        cache.put(hg, g, 0, g.length);
        // Now unpinned, A is the oldest and may be evicted again.
        assertNull(cache.get(ha));
        assertNotNull(cache.get(hg));
    }
}
