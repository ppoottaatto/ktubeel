package ktubeel.stream;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.Arrays;
import java.util.zip.DataFormatException;
import java.util.zip.Deflater;
import java.util.zip.Inflater;

/**
 * The Ktubeel record layer: raw DEFLATE records over the tunnel stream, with a
 * shared 32 KiB dictionary made of the last plaintext bytes of that direction.
 *
 * <p>Wire format of one record: 8 byte big-endian header ({@code plainLen},
 * {@code compLen}) followed by {@code compLen} bytes of raw DEFLATE data. Both
 * directions maintain their own history; because the history is derived from
 * the plaintext alone, both peers stay in sync without exchanging any state.</p>
 */
public final class Records {

    private Records() {
    }

    /** Creates the next history: the last HISTORY_SIZE bytes of hist + plain. */
    static byte[] appendHistory(byte[] hist, byte[] plain) {
        int hlen = hist.length;
        int plen = plain.length;
        if (plen >= Ktubeel.HISTORY_SIZE) {
            return Arrays.copyOfRange(plain, plen - Ktubeel.HISTORY_SIZE, plen);
        }
        int total = hlen + plen;
        byte[] out = new byte[Math.min(total, Ktubeel.HISTORY_SIZE)];
        if (total > Ktubeel.HISTORY_SIZE) {
            int drop = total - Ktubeel.HISTORY_SIZE;
            int fromHist = hlen - drop;
            System.arraycopy(hist, drop, out, 0, fromHist);
            System.arraycopy(plain, 0, out, fromHist, plen);
        } else {
            System.arraycopy(hist, 0, out, 0, hlen);
            System.arraycopy(plain, 0, out, hlen, plen);
        }
        return out;
    }

    /** Writes records, maintaining the dictionary history of this direction. */
    public static final class Writer {
        private final OutputStream out;
        private byte[] history = new byte[0];
        private long bytesWritten;

        public Writer(OutputStream out) {
            this.out = out;
        }

        /** Total wire bytes written, headers included. */
        public long bytesWritten() {
            return bytesWritten;
        }

        /** Writes one record whose plaintext is type || body[off, off + len). */
        public void writeRecord(byte type, byte[] body, int off, int len) throws IOException {
            int plainLen = 1 + len;
            if (plainLen > Ktubeel.MAX_RECORD_PLAIN) {
                throw new IOException("ktubeel: record plaintext too large: " + plainLen);
            }
            byte[] plain = new byte[plainLen];
            plain[0] = type;
            if (len > 0) {
                System.arraycopy(body, off, plain, 1, len);
            }
            writeRecord(plain);
        }

        /** Writes one record without a body. */
        public void writeRecord(byte type) throws IOException {
            writeRecord(type, null, 0, 0);
        }

        /** Writes one record; plain is the complete plaintext (type byte first). */
        public void writeRecord(byte[] plain) throws IOException {
            int plainLen = plain.length;
            if (plainLen <= 0 || plainLen > Ktubeel.MAX_RECORD_PLAIN) {
                throw new IOException("ktubeel: invalid record plaintext size " + plainLen);
            }
            Deflater def = new Deflater(Deflater.DEFAULT_COMPRESSION, true);
            byte[] comp;
            try {
                if (history.length > 0) {
                    def.setDictionary(history);
                }
                def.setInput(plain);
                def.finish();
                ByteArrayOutputStream compressed = new ByteArrayOutputStream(Math.max(64, plainLen / 2));
                byte[] buf = new byte[16384];
                while (!def.finished()) {
                    int n = def.deflate(buf);
                    if (n > 0) {
                        compressed.write(buf, 0, n);
                    } else if (!def.finished()) {
                        throw new IOException("ktubeel: record deflater stalled");
                    }
                }
                comp = compressed.toByteArray();
            } finally {
                def.end();
            }
            byte[] header = new byte[8];
            putU32(header, 0, plainLen);
            putU32(header, 4, comp.length);
            out.write(header);
            out.write(comp);
            bytesWritten += 8L + comp.length;
            history = appendHistory(history, plain);
        }
    }

    /** Reads records, maintaining the dictionary history of this direction. */
    public static final class Reader {
        private final InputStream in;
        private byte[] history = new byte[0];
        private long bytesRead;

        public Reader(InputStream in) {
            this.in = in;
        }

        /** Total wire bytes consumed, headers included. */
        public long bytesRead() {
            return bytesRead;
        }

        /**
         * Reads and inflates one record.
         *
         * @return the record plaintext (type byte first)
         * @throws java.io.EOFException when the stream ended cleanly at a record boundary
         * @throws IOException on truncated, corrupt or oversized records
         */
        public byte[] readRecord() throws IOException {
            byte[] header = new byte[8];
            McFraming.readFully(in, header, 0, 8);
            long plainLen = getU32(header, 0);
            long compLen = getU32(header, 4);
            if (plainLen <= 0 || plainLen > Ktubeel.MAX_RECORD_PLAIN) {
                throw new IOException("ktubeel: invalid record plaintext length " + plainLen);
            }
            if (compLen <= 0 || compLen > Ktubeel.MAX_RECORD_PLAIN + 4096L) {
                throw new IOException("ktubeel: invalid record compressed length " + compLen);
            }
            byte[] comp = new byte[(int) compLen];
            McFraming.readFully(in, comp, 0, comp.length);
            byte[] plain = inflateRecord(comp, (int) plainLen);
            bytesRead += 8L + comp.length;
            history = appendHistory(history, plain);
            return plain;
        }

        private byte[] inflateRecord(byte[] comp, int plainLen) throws IOException {
            Inflater inf = new Inflater(true);
            try {
                if (history.length > 0) {
                    inf.setDictionary(history);
                }
                inf.setInput(comp);
                byte[] plain = new byte[plainLen];
                int off = 0;
                byte[] tmp = new byte[16384];
                while (!inf.finished()) {
                    int n;
                    try {
                        n = inf.inflate(tmp);
                    } catch (DataFormatException e) {
                        throw new IOException("ktubeel: corrupt record: " + e.getMessage(), e);
                    }
                    if (n > 0) {
                        if (off + n > plain.length) {
                            throw new IOException("ktubeel: record expands beyond its declared length");
                        }
                        System.arraycopy(tmp, 0, plain, off, n);
                        off += n;
                    } else {
                        throw new IOException("ktubeel: truncated record");
                    }
                }
                if (off != plain.length) {
                    throw new IOException("ktubeel: record length mismatch (" + off + " vs " + plainLen + ")");
                }
                return plain;
            } finally {
                inf.end();
            }
        }
    }

    /** Plaintext of a RecordRawPacket carrying payload[off, off + len). */
    public static byte[] rawPacket(byte[] payload, int off, int len) {
        byte[] plain = new byte[1 + len];
        plain[0] = Ktubeel.RECORD_RAW_PACKET;
        if (len > 0) {
            System.arraycopy(payload, off, plain, 1, len);
        }
        return plain;
    }

    /** Plaintext of a RecordRef. */
    public static byte[] ref(String hash) {
        byte[] plain = new byte[1 + 16];
        plain[0] = Ktubeel.RECORD_REF;
        System.arraycopy(Hashes.bytes(hash), 0, plain, 1, 16);
        return plain;
    }

    /** Plaintext of a RecordRawSwitch. */
    public static byte[] rawSwitch() {
        return new byte[]{Ktubeel.RECORD_RAW_SWITCH};
    }

    static void putU32(byte[] b, int off, int value) {
        b[off] = (byte) (value >>> 24);
        b[off + 1] = (byte) (value >>> 16);
        b[off + 2] = (byte) (value >>> 8);
        b[off + 3] = (byte) value;
    }

    static long getU32(byte[] b, int off) {
        return ((long) (b[off] & 0xff) << 24)
                | ((long) (b[off + 1] & 0xff) << 16)
                | ((long) (b[off + 2] & 0xff) << 8)
                | (long) (b[off + 3] & 0xff);
    }
}
