package ktubeel.stream;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Deterministic, size-bounded window of the RAW clientbound packets both peers
 * remember for the current session.
 *
 * <p>The gateway and the client run the exact same algorithm over the same
 * ordered sequence of raw packets, so both always agree on which packet hashes
 * are still eligible for a reference. This mirrors the Go implementation in
 * {@code tunnel/internal/ktubeel/ring.go}.</p>
 */
public final class SessionRing {

    private record Item(String hash, int size) {
    }

    private final int capacity;
    private final ArrayDeque<Item> items = new ArrayDeque<>();
    private final Map<String, Integer> counts = new HashMap<>();
    private int total;

    public SessionRing(int capacity) {
        this.capacity = capacity;
    }

    /**
     * Records one raw packet. Later raw packets may only be sent once the
     * referenced payload is still remembered here.
     *
     * @return hashes whose last copy was evicted and whose payload can be dropped
     */
    public List<String> add(String hash, int size) {
        List<String> evicted = new ArrayList<>(0);
        if (size <= 0) {
            return evicted;
        }
        items.addLast(new Item(hash, size));
        counts.merge(hash, 1, Integer::sum);
        total += size;
        while (total > capacity && !items.isEmpty()) {
            Item old = items.removeFirst();
            total -= old.size();
            int left = counts.getOrDefault(old.hash(), 0) - 1;
            if (left <= 0) {
                counts.remove(old.hash());
                evicted.add(old.hash());
            } else {
                counts.put(old.hash(), left);
            }
        }
        return evicted;
    }

    /** True while hash is still remembered. */
    public boolean has(String hash) {
        return counts.getOrDefault(hash, 0) > 0;
    }

    /** Payload bytes currently remembered. */
    public int size() {
        return total;
    }
}
