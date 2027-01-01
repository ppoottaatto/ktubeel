package ktubeel.stream;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;

/**
 * Content hashes of clientbound packet payloads: the first 16 bytes of
 * SHA-256, written as 32 lowercase hex characters everywhere outside the wire
 * format.
 */
public final class Hashes {

    private Hashes() {
    }

    /** Hash of data[off, off + len). */
    public static String of(byte[] data, int off, int len) {
        MessageDigest digest;
        try {
            digest = MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is unavailable", e);
        }
        digest.update(data, off, len);
        return hex(digest.digest(), 0, 16);
    }

    /** Hash of the whole array. */
    public static String of(byte[] data) {
        return of(data, 0, data.length);
    }

    /** Hex form of the 16 bytes at b[off, off + 16). */
    public static String fromBytes(byte[] b, int off) {
        return hex(b, off, 16);
    }

    /** True when s is exactly 32 lowercase hex characters. */
    public static boolean isHash(String s) {
        if (s == null || s.length() != 32) {
            return false;
        }
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            boolean ok = (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f');
            if (!ok) {
                return false;
            }
        }
        return true;
    }

    /** The 16 raw bytes of a hex hash. */
    public static byte[] bytes(String hash) {
        if (!isHash(hash)) {
            throw new IllegalArgumentException("not a ktubeel hash: " + hash);
        }
        byte[] out = new byte[16];
        for (int i = 0; i < 16; i++) {
            out[i] = (byte) ((digit(hash.charAt(i * 2)) << 4) | digit(hash.charAt(i * 2 + 1)));
        }
        return out;
    }

    private static int digit(char c) {
        return c <= '9' ? c - '0' : c - 'a' + 10;
    }

    private static String hex(byte[] b, int off, int count) {
        final char[] digits = "0123456789abcdef".toCharArray();
        char[] out = new char[count * 2];
        for (int i = 0; i < count; i++) {
            int v = b[off + i] & 0xff;
            out[i * 2] = digits[v >>> 4];
            out[i * 2 + 1] = digits[v & 0x0f];
        }
        return new String(out);
    }
}
