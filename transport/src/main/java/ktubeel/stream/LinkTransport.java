package ktubeel.stream;

import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;

/**
 * One physical byte stream between the client bridge and the gateway: a KCP
 * channel from the tunnel or a TCP connection to a gateway's TCP listener.
 *
 * <p>Unlike a plain input/output pair this exposes a single closeable object,
 * which is what lets a resumable session swap one transport for another while
 * the logical Minecraft stream stays the same.</p>
 */
public interface LinkTransport extends Closeable {

    /** Opens a new physical transport for resuming a dropped session. */
    @FunctionalInterface
    interface Opener {
        LinkTransport open(long timeoutMs) throws IOException;
    }

    InputStream in() throws IOException;

    OutputStream out() throws IOException;

    @Override
    void close();
}
