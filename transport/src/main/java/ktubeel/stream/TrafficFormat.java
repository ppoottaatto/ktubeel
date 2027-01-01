package ktubeel.stream;

import java.util.Locale;

/** Human readable formatting of traffic figures. */
public final class TrafficFormat {

    private static final String[] UNITS = {"KiB", "MiB", "GiB", "TiB"};

    private TrafficFormat() {
    }

    /** Formats a byte count with binary units, e.g. {@code 12.3 KiB}. */
    public static String bytes(double bytes) {
        if (bytes < 1024) {
            return String.format(Locale.ROOT, "%.0f B", bytes);
        }
        double value = bytes;
        int unit = -1;
        while (value >= 1024 && unit < UNITS.length - 1) {
            value /= 1024;
            unit++;
        }
        String pattern = value < 10 ? "%.2f %s" : value < 100 ? "%.1f %s" : "%.0f %s";
        return String.format(Locale.ROOT, pattern, value, UNITS[unit]);
    }

    /** Formats a byte rate, e.g. {@code 12.3 KiB/s}. */
    public static String rate(double bytesPerSecond) {
        return bytes(Math.max(0, bytesPerSecond)) + "/s";
    }

    /** Formats a ratio as a percentage, or {@code -} when the whole is zero. */
    public static String percent(double part, double whole) {
        if (whole <= 0) {
            return "-";
        }
        return String.format(Locale.ROOT, "%.1f%%", 100.0 * part / whole);
    }

    /** Formats a byte rate as megabits per second. */
    public static String mbps(double bytesPerSecond) {
        return String.format(Locale.ROOT, "%.3f Mbps", Math.max(0, bytesPerSecond) * 8 / 1_000_000.0);
    }

    /** Formats a duration, e.g. {@code 45s}, {@code 3m07s} or {@code 1h02m}. */
    public static String duration(long millis) {
        long seconds = Math.max(0, millis) / 1000;
        if (seconds < 60) {
            return seconds + "s";
        }
        if (seconds < 3600) {
            return String.format(Locale.ROOT, "%dm%02ds", seconds / 60, seconds % 60);
        }
        return String.format(Locale.ROOT, "%dh%02dm", seconds / 3600, seconds / 60 % 60);
    }
}
