package ktubeel.stream;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;

import ktubeel.kcp.KcpStream;

/** Stream adapters that expose a {@link KcpStream} as a byte stream. */
public final class KcpIo {

    private KcpIo() {
    }

    /** {@link InputStream} view of a KCP stream. */
    public static final class Input extends InputStream {
        private final KcpStream stream;

        public Input(KcpStream stream) {
            this.stream = stream;
        }

        @Override
        public int read() throws IOException {
            byte[] one = new byte[1];
            int n = read(one, 0, 1);
            return n < 0 ? -1 : one[0] & 0xff;
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            if (len == 0) {
                return 0;
            }
            int n = stream.read(b, off, len);
            return n < 0 ? -1 : n;
        }

        @Override
        public void close() {
            stream.close();
        }
    }

    /** {@link OutputStream} view of a KCP stream. */
    public static final class Output extends OutputStream {
        private final KcpStream stream;

        public Output(KcpStream stream) {
            this.stream = stream;
        }

        @Override
        public void write(int b) throws IOException {
            stream.write(new byte[]{(byte) b}, 0, 1);
        }

        @Override
        public void write(byte[] b, int off, int len) throws IOException {
            stream.write(b, off, len);
        }

        @Override
        public void close() {
            stream.close();
        }
    }
}
