package ktubeel.stream;

import java.io.IOException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * On-disk store of clientbound packet payloads keyed by their content hash.
 *
 * <p>It serves two purposes: it provides the manifest of hashes the client
 * offers to the gateway in its hello (so packets seen in an earlier session can
 * be referenced instead of resent), and it keeps the payloads so that a
 * reference can always be resolved, even after a reconnect.</p>
 *
 * <p>The cache is purely best effort: failures to read or write are ignored and
 * the connection simply works without the cache. The directory is bounded to
 * maxBytes, oldest entries removed first.</p>
 */
public final class PayloadCache {

    private final Path dir;
    private final long maxBytes;
    private final Map<String, Long> sizes = new HashMap<>();
    private final Map<String, Long> mtimes = new HashMap<>();
    /** Entries advertised in a live session's hello: never evicted while pinned. */
    private final Map<String, Integer> pins = new HashMap<>();

    public PayloadCache(Path dir, long maxBytes) {
        this.dir = dir;
        this.maxBytes = maxBytes;
        try {
            Files.createDirectories(dir);
        } catch (IOException | RuntimeException ignored) {
            // read-only or missing directory: cache simply stays empty
        }
        scan();
    }

    public Path directory() {
        return dir;
    }

    private synchronized void scan() {
        sizes.clear();
        mtimes.clear();
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(dir)) {
            for (Path path : stream) {
                String name = path.getFileName().toString();
                if (!Hashes.isHash(name)) {
                    continue;
                }
                try {
                    if (!Files.isRegularFile(path)) {
                        continue;
                    }
                    sizes.put(name, Files.size(path));
                    mtimes.put(name, Files.getLastModifiedTime(path).toMillis());
                } catch (IOException ignored) {
                    // vanished or unreadable entry
                }
            }
        } catch (IOException | RuntimeException ignored) {
            // no cache available
        }
    }

    /**
     * The hashes to offer in the hello, most recently used first, at most
     * limit entries.
     */
    public synchronized List<String> manifest(int limit) {
        List<String> out = new ArrayList<>(sizes.keySet());
        out.sort(Comparator.comparingLong((String h) -> mtimes.getOrDefault(h, 0L)).reversed());
        if (out.size() > limit) {
            return new ArrayList<>(out.subList(0, limit));
        }
        return out;
    }

    /**
     * Builds the hello manifest and pins those entries so eviction cannot
     * remove a payload while a gateway may still reference it. The caller must
     * call {@link #unpin(List)} when the session ends.
     */
    public synchronized List<String> manifestAndPin(int limit) {
        List<String> out = manifest(limit);
        for (String hash : out) {
            if (sizes.containsKey(hash)) {
                pins.merge(hash, 1, Integer::sum);
            }
        }
        return out;
    }

    /** Releases the pins taken by {@link #manifestAndPin(int)}. */
    public synchronized void unpin(List<String> hashes) {
        boolean changed = false;
        for (String hash : hashes) {
            Integer count = pins.get(hash);
            if (count == null) {
                continue;
            }
            if (count <= 1) {
                pins.remove(hash);
                changed = true;
            } else {
                pins.put(hash, count - 1);
            }
        }
        if (changed) {
            evict();
        }
    }

    /** Number of payloads currently cached. */
    public synchronized int count() {
        return sizes.size();
    }

    /** The payload stored under hash, or null when it is not there. */
    public synchronized byte[] get(String hash) {
        if (!Hashes.isHash(hash) || !sizes.containsKey(hash)) {
            return null;
        }
        try {
            byte[] payload = Files.readAllBytes(dir.resolve(hash));
            if (!Hashes.of(payload).equals(hash)) {
                // File was damaged or overwritten with something else.
                sizes.remove(hash);
                mtimes.remove(hash);
                deleteQuietly(dir.resolve(hash));
                return null;
            }
            return payload;
        } catch (IOException e) {
            sizes.remove(hash);
            mtimes.remove(hash);
            return null;
        }
    }

    /** True for payload sizes that may enter the content cache. */
    public static boolean isCacheable(int len) {
        return len >= Ktubeel.MIN_CACHE_PACKET && len <= Ktubeel.MAX_CACHE_PACKET;
    }

    /** Stores a payload (best effort). */
    public synchronized void put(String hash, byte[] data, int off, int len) {
        if (!Hashes.isHash(hash) || !isCacheable(len)) {
            return;
        }
        if (sizes.containsKey(hash)) {
            mtimes.put(hash, System.currentTimeMillis());
            try {
                Files.setLastModifiedTime(dir.resolve(hash), java.nio.file.attribute.FileTime.fromMillis(System.currentTimeMillis()));
            } catch (IOException ignored) {
                // harmless
            }
            return;
        }
        Path tmp = dir.resolve(hash + ".tmp");
        Path target = dir.resolve(hash);
        try {
            byte[] payload = Arrays.copyOfRange(data, off, off + len);
            Files.write(tmp, payload);
            try {
                Files.move(tmp, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } catch (IOException atomicFailed) {
                Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING);
            }
            sizes.put(hash, (long) len);
            mtimes.put(hash, System.currentTimeMillis());
            evict();
        } catch (IOException | RuntimeException e) {
            deleteQuietly(tmp);
        }
    }

    private void evict() {
        long total = 0;
        for (long size : sizes.values()) {
            total += size;
        }
        if (total <= maxBytes) {
            return;
        }
        List<String> byAge = new ArrayList<>(sizes.keySet());
        byAge.sort(Comparator.comparingLong(h -> mtimes.getOrDefault(h, 0L)));
        long target = maxBytes * 3 / 4;
        for (String hash : byAge) {
            if (total <= target) {
                break;
            }
            if (pins.getOrDefault(hash, 0) > 0) {
                // Advertised to a gateway in this session: must stay readable.
                continue;
            }
            Long size = sizes.remove(hash);
            mtimes.remove(hash);
            if (size == null) {
                continue;
            }
            deleteQuietly(dir.resolve(hash));
            total -= size;
        }
    }

    private static void deleteQuietly(Path path) {
        try {
            Files.deleteIfExists(path);
        } catch (IOException | RuntimeException ignored) {
            // nothing to do
        }
    }
}
