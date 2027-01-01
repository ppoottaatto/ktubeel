package ktubeel.stream;

/**
 * Rolling byte rate over the last few one-second samples of a cumulative
 * counter. Confined to the thread that samples it.
 */
public final class TrafficWindow {

    private static final int SLOTS = 5;
    private static final long MAX_SPAN_MS = 6000;

    private final long[] times = new long[SLOTS];
    private final long[] values = new long[SLOTS];
    private int count;
    private int next;
    private long lastTotal;
    private double rate;

    /** Adds one sample of the cumulative counter taken at {@code nowMillis}. */
    public void sample(long nowMillis, long total) {
        if (count > 0) {
            int oldest = count == SLOTS ? next : 0;
            long elapsed = nowMillis - times[oldest];
            if (total < lastTotal || elapsed <= 0 || elapsed > MAX_SPAN_MS) {
                count = 0;
                next = 0;
                rate = 0;
            } else {
                rate = (total - values[oldest]) * 1000.0 / elapsed;
            }
        } else {
            rate = 0;
        }
        lastTotal = total;
        times[next] = nowMillis;
        values[next] = total;
        next = (next + 1) % SLOTS;
        if (count < SLOTS) {
            count++;
        }
    }

    public void reset() {
        count = 0;
        next = 0;
        lastTotal = 0;
        rate = 0;
    }

    /** Bytes per second. */
    public double rate() {
        return rate;
    }
}
