package ktubeel.tools;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.Arrays;

import ktubeel.stream.McFraming;

/**
 * Acts like a tiny Minecraft client against a local bridge port, to verify a
 * Ktubeel gateway end to end together with {@code ktubeel-mockmc}.
 *
 * <pre>
 *   KtubeelClientTest 127.0.0.1 50000 [bigSize] [repeats]
 * </pre>
 *
 * <p>It expects the scripted sequence of the mock server (Set Compression,
 * Login Success, the big packet repeated, the small packet twice), sends one
 * serverbound frame and checks that it comes back unchanged.</p>
 */
public final class KtubeelClientTest {

    private static final int THRESHOLD = 64;

    public static void main(String[] args) throws Exception {
        String host = args.length > 0 ? args[0] : "127.0.0.1";
        int port = args.length > 1 ? Integer.parseInt(args[1]) : 50000;
        int bigSize = args.length > 2 ? Integer.parseInt(args[2]) : 32768;
        int repeats = args.length > 3 ? Integer.parseInt(args[3]) : 3;

        Socket socket = new Socket();
        socket.connect(new InetSocketAddress(host, port), 5000);
        socket.setTcpNoDelay(true);
        socket.setSoTimeout(20000);

        InputStream in = new BufferedInputStream(socket.getInputStream(), 65536);
        OutputStream out = new BufferedOutputStream(socket.getOutputStream(), 65536);
        McFraming.State state = new McFraming.State();
        int frames = 0;
        boolean ok = true;

        // 1. Set Compression arrives before compression is in effect.
        byte[] setCompression = McFraming.readFrame(in, false, -1);
        frames++;
        if (setCompression.length != 2 || (setCompression[0] & 0xff) != 0x03
                || (setCompression[1] & 0xff) != THRESHOLD) {
            fail("set compression frame: " + Arrays.toString(setCompression));
            ok = false;
        }
        state.observe(setCompression);

        // 2. Login Success, compressed framing from here on.
        byte[] login = new byte[1 + "ktubeel-login".length()];
        login[0] = 0x02;
        System.arraycopy("ktubeel-login".getBytes(java.nio.charset.StandardCharsets.US_ASCII), 0, login, 1, "ktubeel-login".length());
        ok &= expectFrame(in, state, login, "login success");
        frames++;

        // 3. The big packet repeated.
        byte[] big = bigPayload(bigSize);
        for (int i = 0; i < repeats; i++) {
            ok &= expectFrame(in, state, big, "big packet #" + i);
            frames++;
        }

        // 4. The small packet twice.
        byte[] small = {0x26, 1, 2, 3};
        for (int i = 0; i < 2; i++) {
            ok &= expectFrame(in, state, small, "small packet #" + i);
            frames++;
        }

        // 5. Serverbound frame and its echo.
        byte[] serverbound = new byte[1 + 300];
        serverbound[0] = 0x0B;
        for (int i = 1; i < serverbound.length; i++) {
            serverbound[i] = (byte) ((i * 17 + 3) & 0xff);
        }
        McFraming.writeFrame(out, state.compression(), state.threshold(), serverbound, 0, serverbound.length);
        out.flush();
        ok &= expectFrame(in, state, serverbound, "serverbound echo");
        frames++;

        socket.close();
        System.out.println("ktubeel client: frames=" + frames + " big=" + bigSize + " repeats=" + repeats + " ok=" + ok);
        System.exit(ok ? 0 : 1);
    }

    private static byte[] bigPayload(int size) {
        if (size < 2) {
            size = 2;
        }
        byte[] out = new byte[size];
        out[0] = 0x1F;
        int x = 0x9e3779b9;
        for (int i = 1; i < size; i++) {
            x ^= x << 13;
            x ^= x >>> 17;
            x ^= x << 5;
            out[i] = (byte) x;
        }
        return out;
    }

    private static boolean expectFrame(InputStream in, McFraming.State state, byte[] expected, String label)
            throws Exception {
        byte[] payload = McFraming.readFrame(in, state);
        state.observe(payload);
        if (!Arrays.equals(payload, expected)) {
            fail(label + ": got " + payload.length + " bytes, expected " + expected.length
                    + (payload.length > 0 && expected.length > 0
                    ? String.format(" (first bytes %02x/%02x)", payload[0] & 0xff, expected[0] & 0xff) : ""));
            return false;
        }
        return true;
    }

    private static void fail(String message) {
        System.err.println("ktubeel client: FAIL: " + message);
    }

    private KtubeelClientTest() {
    }
}
