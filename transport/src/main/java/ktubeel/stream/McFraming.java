package ktubeel.stream;

import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.zip.DataFormatException;
import java.util.zip.Deflater;
import java.util.zip.Inflater;

/**
 * Minimal codec for the vanilla Minecraft TCP framing: a length-prefixed frame
 * that, once compression is negotiated, wraps either the raw payload
 * ({@code dataLength == 0}) or a zlib stream of it.
 *
 * <p>This mirrors the gateway's framing code byte for byte.</p>
 */
public final class McFraming {

    private McFraming() {
    }

    /** Clientbound login packet ids; the only packet ids ever interpreted. */
    public static final int LOGIN_ENCRYPTION_REQUEST = 0x01;
    public static final int LOGIN_SUCCESS = 0x02;
    public static final int LOGIN_SET_COMPRESSION = 0x03;

    /** Reads one Minecraft VarInt from a stream, never reading ahead. */
    public static int readVarInt(InputStream in) throws IOException {
        int result = 0;
        int shift = 0;
        for (int i = 0; i < 5; i++) {
            int b = in.read();
            if (b < 0) {
                throw new EOFException("ktubeel: unexpected end of stream in VarInt");
            }
            result |= (b & 0x7f) << shift;
            if ((b & 0x80) == 0) {
                return result;
            }
            shift += 7;
        }
        throw new IOException("ktubeel: malformed VarInt");
    }

    /** Encodes a VarInt. */
    public static byte[] varIntBytes(int value) {
        byte[] out = new byte[varIntSize(value)];
        int v = value;
        int i = 0;
        while (true) {
            if ((v & ~0x7f) == 0) {
                out[i] = (byte) v;
                return out;
            }
            out[i++] = (byte) ((v & 0x7f) | 0x80);
            v >>>= 7;
        }
    }

    /** Size of the VarInt encoding of value. */
    public static int varIntSize(int value) {
        int v = value;
        int n = 1;
        while ((v & ~0x7f) != 0) {
            v >>>= 7;
            n++;
        }
        return n;
    }

    /** Writes a VarInt as a single write call. */
    public static void writeVarInt(OutputStream out, int value) throws IOException {
        out.write(varIntBytes(value));
    }

    /** Reads one full frame and returns its payload. */
    public static byte[] readFrame(InputStream in, boolean compression, int threshold) throws IOException {
        int length = readVarInt(in);
        if (length < 0 || length > Ktubeel.MAX_FRAME) {
            throw new IOException("ktubeel: invalid frame length " + length);
        }
        byte[] body = new byte[length];
        readFully(in, body, 0, length);
        return decodeFrameBody(body, compression);
    }

    /**
     * Reads one full frame, deciding whether it is compressed only after the
     * whole frame arrived.
     *
     * <p>This matters on the serverbound direction: the pump thread blocks in
     * this call while the client is still in login state, and the client can
     * only start sending compressed frames after the Set Compression frame has
     * been written to it (and observed by this side). Reading the length and
     * body first and consulting the state afterwards closes that race.</p>
     */
    public static byte[] readFrame(InputStream in, State state) throws IOException {
        int length = readVarInt(in);
        if (length < 0 || length > Ktubeel.MAX_FRAME) {
            throw new IOException("ktubeel: invalid frame length " + length);
        }
        byte[] body = new byte[length];
        readFully(in, body, 0, length);
        return decodeFrameBody(body, state.compression());
    }

    /** Decodes a frame body, compressed or not, into the packet payload. */
    private static byte[] decodeFrameBody(byte[] body, boolean compression) throws IOException {
        if (!compression) {
            return body;
        }
        int[] pos = {0};
        int dataLen = decodeVarInt(body, 0, body.length, pos);
        if (dataLen < 0 || dataLen > Ktubeel.MAX_FRAME) {
            throw new IOException("ktubeel: invalid uncompressed frame length " + dataLen);
        }
        int dataOff = pos[0];
        if (dataLen == 0) {
            if (dataOff >= body.length) {
                throw new IOException("ktubeel: empty uncompressed frame");
            }
            return java.util.Arrays.copyOfRange(body, dataOff, body.length);
        }
        return inflateZlib(body, dataOff, body.length - dataOff, dataLen);
    }

    /** Writes one frame carrying payload[off, off + len), compressing when the negotiated threshold requires it. */
    public static void writeFrame(OutputStream out, boolean compression, int threshold,
                                  byte[] payload, int off, int len) throws IOException {
        if (!compression) {
            byte[] prefix = varIntBytes(len);
            if (prefix.length == 1 && len >= 0) {
                // Fast path: one length byte followed by the payload.
                byte[] all = new byte[1 + len];
                all[0] = prefix[0];
                if (len > 0) {
                    System.arraycopy(payload, off, all, 1, len);
                }
                out.write(all);
            } else {
                out.write(prefix);
                if (len > 0) {
                    out.write(payload, off, len);
                }
            }
            return;
        }
        int limit = Math.max(threshold, 0);
        if (len >= limit && len > 0) {
            byte[] compressed = deflateZlib(payload, off, len);
            byte[] lenPrefix = varIntBytes(varIntSize(len) + compressed.length);
            byte[] dataPrefix = varIntBytes(len);
            byte[] prefix = new byte[lenPrefix.length + dataPrefix.length];
            System.arraycopy(lenPrefix, 0, prefix, 0, lenPrefix.length);
            System.arraycopy(dataPrefix, 0, prefix, lenPrefix.length, dataPrefix.length);
            out.write(prefix);
            out.write(compressed);
        } else {
            byte[] lenPrefix = varIntBytes(1 + len);
            byte[] all = new byte[lenPrefix.length + 1 + len];
            System.arraycopy(lenPrefix, 0, all, 0, lenPrefix.length);
            all[lenPrefix.length] = 0;
            if (len > 0) {
                System.arraycopy(payload, off, all, lenPrefix.length + 1, len);
            }
            out.write(all);
        }
    }

    /** Decodes a VarInt from b[off, off + len), storing the end position in pos[0]. */
    static int decodeVarInt(byte[] b, int off, int len, int[] pos) throws IOException {
        int result = 0;
        int shift = 0;
        int p = pos[0] > off ? pos[0] : off;
        for (int i = 0; i < 5; i++) {
            if (p >= off + len) {
                throw new IOException("ktubeel: truncated VarInt");
            }
            int v = b[p++] & 0xff;
            result |= (v & 0x7f) << shift;
            if ((v & 0x80) == 0) {
                pos[0] = p;
                return result;
            }
            shift += 7;
        }
        throw new IOException("ktubeel: malformed VarInt");
    }

    /** Reads exactly len bytes or throws EOFException. */
    public static void readFully(InputStream in, byte[] buf, int off, int len) throws IOException {
        int done = 0;
        while (done < len) {
            int n = in.read(buf, off + done, len - done);
            if (n < 0) {
                throw new EOFException("ktubeel: unexpected end of stream");
            }
            done += n;
        }
    }

    static byte[] deflateZlib(byte[] src, int off, int len) throws IOException {
        Deflater def = new Deflater(Deflater.DEFAULT_COMPRESSION);
        try {
            def.setInput(src, off, len);
            def.finish();
            ByteArrayOutputStream out = new ByteArrayOutputStream(Math.max(32, len / 2));
            byte[] buf = new byte[8192];
            while (!def.finished()) {
                int n = def.deflate(buf);
                if (n > 0) {
                    out.write(buf, 0, n);
                } else if (!def.finished()) {
                    throw new IOException("ktubeel: zlib deflater stalled");
                }
            }
            return out.toByteArray();
        } finally {
            def.end();
        }
    }

    static byte[] inflateZlib(byte[] src, int off, int len, int expected) throws IOException {
        Inflater inf = new Inflater();
        try {
            inf.setInput(src, off, len);
            byte[] out = new byte[expected];
            int done = 0;
            byte[] tmp = new byte[8192];
            while (!inf.finished()) {
                int n;
                try {
                    n = inf.inflate(tmp);
                } catch (DataFormatException e) {
                    throw new IOException("ktubeel: corrupt zlib frame: " + e.getMessage(), e);
                }
                if (n > 0) {
                    if (done + n > expected) {
                        throw new IOException("ktubeel: zlib frame expands beyond its declared length");
                    }
                    System.arraycopy(tmp, 0, out, done, n);
                    done += n;
                } else {
                    throw new IOException("ktubeel: truncated zlib frame");
                }
            }
            if (done != expected) {
                throw new IOException("ktubeel: uncompressed length " + done + " does not match header " + expected);
            }
            return out;
        } finally {
            inf.end();
        }
    }

    /**
     * Thread safe connection framing state, updated only from the clientbound
     * packet stream and read by both pump directions.
     */
    public static final class State {
        private boolean loginPhase = true;
        private boolean compression;
        private int threshold = -1;
        private boolean encryptionRequested;
        private boolean handshakeSeen;
        private boolean statusState;

        public synchronized boolean compression() {
            return compression;
        }

        public synchronized int threshold() {
            return threshold;
        }

        public synchronized boolean loginDone() {
            return !loginPhase;
        }

        public synchronized boolean encryptionRequested() {
            return encryptionRequested;
        }

        /**
         * Inspects one decompressed serverbound payload. Only the first packet
         * (Handshake) matters: its next-state tells a server-list status ping
         * (1) apart from a real login (2) or transfer (3), so a status Pong
         * (also id 0x01) is never mistaken for a login Encryption Request.
         */
        public synchronized void observeServerbound(byte[] payload, int off, int len) {
            if (handshakeSeen || len <= 0) {
                return;
            }
            handshakeSeen = true;
            int[] pos = {off};
            int end = off + len;
            try {
                int id = decodeVarInt(payload, off, len, pos);
                if (id != 0) {
                    return;
                }
                decodeVarInt(payload, off, len, pos); // protocol version
                int addrLen = decodeVarInt(payload, off, len, pos);
                if (addrLen < 0 || addrLen > 4 * 255) {
                    return;
                }
                pos[0] += addrLen;
                if (pos[0] + 2 > end) {
                    return;
                }
                pos[0] += 2; // port
                int next = decodeVarInt(payload, off, len, pos);
                if (next == 1) {
                    statusState = true;
                }
            } catch (IOException e) {
                // Not a handshake after all; keep the login defaults.
            }
        }

        /**
         * Inspects one decompressed clientbound payload. Returns true when it
         * is an Encryption Request, after which the connection switches to
         * opaque bytes on the client's Encryption Response.
         */
        public synchronized boolean observe(byte[] payload, int off, int len) {
            if (len <= 0 || !loginPhase || statusState) {
                return false;
            }
            int[] pos = {off};
            int id;
            try {
                id = decodeVarInt(payload, off, len, pos);
            } catch (IOException e) {
                return false;
            }
            switch (id) {
                case LOGIN_ENCRYPTION_REQUEST -> {
                    encryptionRequested = true;
                    return true;
                }
                case LOGIN_SUCCESS -> loginPhase = false;
                case LOGIN_SET_COMPRESSION -> {
                    if (pos[0] >= off + len) {
                        return false;
                    }
                    int thresholdValue;
                    try {
                        thresholdValue = decodeVarInt(payload, off, len, pos);
                    } catch (IOException e) {
                        return false;
                    }
                    if (thresholdValue >= 0) {
                        compression = true;
                        threshold = thresholdValue;
                    } else {
                        compression = false;
                        threshold = -1;
                    }
                }
                default -> {
                }
            }
            return false;
        }

        /** Convenience overload for a standalone payload array. */
        public boolean observe(byte[] payload) {
            return observe(payload, 0, payload.length);
        }
    }
}
