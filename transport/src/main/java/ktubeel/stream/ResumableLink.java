package ktubeel.stream;

import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * Client-side logical byte stream that survives a broken physical transport.
 *
 * <p>After the gateway accepted a resumable session it gave the client a
 * random 16-byte token.  Both ends keep the record-layer state and retain a
 * bounded history of the bytes they sent in each direction.  When the physical
 * transport fails (or stays silent for too long) this class keeps the local
 * Minecraft connection blocked, retries the transport with backoff, performs
 * the {@code KTUR}/{@code KTRA} resume exchange and replays from the offset the
 * peer reports as last fully decoded, then continues the same stream.</p>
 *
 * <p>If no transport returns within the recovery timeout the link fails and
 * the session closes like a normal disconnect.</p>
 */
public final class ResumableLink {

    /** History retained per direction (bytes of logical stream). */
    public static final int HISTORY_LIMIT_BYTES = 2 << 20;
    /** Maximum bytes allowed to wait for the physical transport before write blocks. */
    private static final int MAX_UNSENT_BYTES = 512 << 10;
    /** No inbound bytes for this long is treated as a dead link. */
    public static final long DEFAULT_IDLE_TIMEOUT_MS = 20_000L;
    /** How long the client keeps retrying before giving up. */
    public static final long DEFAULT_RECOVERY_TIMEOUT_MS = 15_000L;

    /** First bytes of a resume request and its ack. */
    public static final byte[] MAGIC_RESUME_REQ = {'K', 'T', 'U', 'R'};
    public static final byte[] MAGIC_RESUME_ACK = {'K', 'T', 'R', 'A'};
    public static final int RESUME_VERSION = 1;
    public static final int RESUME_OK = 0;
    public static final int RESUME_UNKNOWN = 1;
    public static final int RESUME_HISTORY = 2;
    public static final int RESUME_BAD_VERSION = 3;
    public static final int RESUME_STALE = 4;
    public static final int RESUME_INTERNAL = 5;

    private static final int CHUNK_MAX = 64 << 10;
    private static final long WATCHDOG_PERIOD_MS = 500L;

    private static final ScheduledExecutorService SCHEDULER = Executors.newScheduledThreadPool(2, runnable -> {
        Thread thread = new Thread(runnable, "ktubeel-link-timer");
        thread.setDaemon(true);
        return thread;
    });

    /**
     * Thrown by {@link #input()} when the physical transport broke, so a record
     * reader can retry the whole record after {@link #awaitRecovered()}.
     */
    public static final class LinkInterruptedException extends IOException {
        private static final long serialVersionUID = 1L;

        public LinkInterruptedException(String message) {
            super(message);
        }
    }

    private final byte[] token;
    private final int historyLimit;
    private final long idleTimeoutNanos;
    private final long recoveryTimeoutMs;
    private final LinkTransport.Opener opener;
    private final Consumer<String> log;

    private final Object lock = new Object();
    private HistoryBuffer out = new HistoryBuffer();

    private long outProduced;
    private long outSent;
    private long inCommitted;
    private long inReadPos;

    private LinkTransport phys;
    private long lastInboundNanos;
    private boolean resumeEnabled = true;
    private boolean recovering;
    private boolean closed;
    private IOException closedError;
    private boolean graceful;
    private long resumptions;
    private long attempt;
    private long lastAttempt;
    private boolean reconnecting;
    private ScheduledFuture<?> deadlineFuture;
    private ScheduledFuture<?> watchdogFuture;

    private final InputStream input = new LogicalInput();
    private final OutputStream output = new LogicalOutput();

    /**
     * @param token               resume token from the gateway ack
     * @param initial             physical transport carrying the fresh session
     * @param opener              opens replacement transports when it breaks
     * @param historyLimit        bytes of outgoing history to retain
     * @param idleTimeoutMs       inbound silence that triggers recovery (0 disables)
     * @param recoveryTimeoutMs   how long to keep retrying before failing
     * @param log                 diagnostics sink, may be null
     */
    public ResumableLink(byte[] token, LinkTransport initial, LinkTransport.Opener opener,
                         int historyLimit, long idleTimeoutMs, long recoveryTimeoutMs,
                         Consumer<String> log) {
        if (token == null || token.length != 16) {
            throw new IllegalArgumentException("resume token must be 16 bytes");
        }
        this.token = token.clone();
        this.opener = opener;
        this.historyLimit = historyLimit > 0 ? historyLimit : HISTORY_LIMIT_BYTES;
        this.idleTimeoutNanos = TimeUnit.MILLISECONDS.toNanos(Math.max(0L, idleTimeoutMs));
        this.recoveryTimeoutMs = recoveryTimeoutMs > 0 ? recoveryTimeoutMs : DEFAULT_RECOVERY_TIMEOUT_MS;
        this.log = log == null ? message -> {
        } : log;
        this.out.limit = this.historyLimit;
        this.phys = initial;
        this.lastInboundNanos = System.nanoTime();

        Thread sender = new Thread(this::senderLoop, "ktubeel-link-sender");
        sender.setDaemon(true);
        sender.start();
        if (idleTimeoutMs > 0) {
            watchdogFuture = SCHEDULER.scheduleWithFixedDelay(this::watchdogCheck,
                    WATCHDOG_PERIOD_MS, WATCHDOG_PERIOD_MS, TimeUnit.MILLISECONDS);
        }
    }

    /** Convenience constructor with the default windows. */
    public static ResumableLink client(byte[] token, LinkTransport initial, LinkTransport.Opener opener,
                                       Consumer<String> log) {
        return new ResumableLink(token, initial, opener, HISTORY_LIMIT_BYTES,
                DEFAULT_IDLE_TIMEOUT_MS, DEFAULT_RECOVERY_TIMEOUT_MS, log);
    }

    public InputStream input() {
        return input;
    }

    public OutputStream output() {
        return output;
    }

    /** How many times this logical stream was resumed. */
    public long resumptions() {
        synchronized (lock) {
            return resumptions;
        }
    }

    /** True while the physical link is broken and a replacement is being negotiated. */
    public boolean recovering() {
        synchronized (lock) {
            return recovering && !closed;
        }
    }

    /** Records that the consumer has fully decoded records up to position. */
    public void commitRead(long position) {
        synchronized (lock) {
            if (position > inCommitted) {
                inCommitted = position;
            }
        }
    }

    /** Blocks until a replacement transport is installed, then rewinds the read position. */
    public void awaitRecovered() throws IOException {
        synchronized (lock) {
            while (recovering && !closed) {
                try {
                    lock.wait();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException("ktubeel: interrupted while waiting for reconnect");
                }
            }
            if (closed) {
                if (closedError == null) {
                    throw new EOFException("ktubeel: link closed");
                }
                throw new IOException("ktubeel: link closed: " + closedError.getMessage(), closedError);
            }
            inReadPos = inCommitted;
        }
    }

    /** Stops trying to recover; used once the record layer switches to raw bytes. */
    public void disableRecovery() {
        synchronized (lock) {
            resumeEnabled = false;
            if (recovering && phys == null && !closed) {
                closeLocked(new IOException("ktubeel: link lost in raw passthrough mode"));
            }
            lock.notifyAll();
        }
    }

    /** Closes immediately; pending reads and writes fail. */
    public void closeNow() {
        synchronized (lock) {
            if (!closed) {
                closeLocked(new IOException("ktubeel: link closed"));
            }
        }
    }

    /**
     * Waits up to timeoutMs for everything written so far to reach the
     * physical transport, then closes it so the peer sees a clean EOF.
     */
    public void closeGraceful(long timeoutMs) {
        long deadline = System.currentTimeMillis() + Math.max(0L, timeoutMs);
        synchronized (lock) {
            if (closed) {
                return;
            }
            graceful = true;
            lock.notifyAll();
            while (!closed && phys != null && outSent < outProduced) {
                long remaining = deadline - System.currentTimeMillis();
                if (remaining <= 0) {
                    break;
                }
                try {
                    lock.wait(Math.min(remaining, 50L));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
            if (!closed) {
                closeLocked(null);
            }
        }
    }

    // ------------------------------------------------------------------
    // Logical input / output

    private final class LogicalInput extends InputStream {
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
            while (true) {
                LinkTransport transport;
                synchronized (lock) {
                    if (closed) {
                        if (closedError == null) {
                            return -1;
                        }
                        throw closedIo();
                    }
                    if (phys == null) {
                        throw new LinkInterruptedException("ktubeel: link interrupted");
                    }
                    transport = phys;
                }
                int n;
                try {
                    n = transport.in().read(b, off, len);
                } catch (IOException e) {
                    synchronized (lock) {
                        if (closed) {
                            if (closedError == null) {
                                return -1;
                            }
                            throw closedIo();
                        }
                        if (phys == transport) {
                            if (!resumeEnabled) {
                                closeLocked(e);
                                throw closedIo();
                            }
                            markBrokenLocked(transport, e);
                        }
                    }
                    throw new LinkInterruptedException("ktubeel: link interrupted");
                }
                synchronized (lock) {
                    if (closed) {
                        if (closedError == null) {
                            return -1;
                        }
                        throw closedIo();
                    }
                    if (phys != transport) {
                        // The transport was swapped while this read was in
                        // flight; its bytes belong to an old stream.
                        throw new LinkInterruptedException("ktubeel: link interrupted");
                    }
                    if (n < 0) {
                        if (!resumeEnabled) {
                            closeLocked(new IOException("ktubeel: link closed"));
                            return -1;
                        }
                        markBrokenLocked(transport, new IOException("ktubeel: transport closed"));
                        throw new LinkInterruptedException("ktubeel: link interrupted");
                    }
                    if (n > 0) {
                        inReadPos += n;
                        lastInboundNanos = System.nanoTime();
                        return n;
                    }
                }
            }
        }
    }

    private final class LogicalOutput extends OutputStream {
        @Override
        public void write(int b) throws IOException {
            write(new byte[]{(byte) b}, 0, 1);
        }

        @Override
        public void write(byte[] b, int off, int len) throws IOException {
            if (len == 0) {
                return;
            }
            synchronized (lock) {
                while (!closed && outProduced - outSent >= MAX_UNSENT_BYTES) {
                    try {
                        lock.wait();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new IOException("ktubeel: interrupted while writing to link");
                    }
                }
                if (closed) {
                    throw closedIo();
                }
                out.append(b, off, len);
                outProduced += len;
                lock.notifyAll();
            }
        }

        @Override
        public void flush() {
            // the sender thread flushes each chunk immediately
        }
    }

    private IOException closedIo() {
        if (closedError == null) {
            return new IOException("ktubeel: link closed");
        }
        return new IOException("ktubeel: link closed: " + closedError.getMessage(), closedError);
    }

    // ------------------------------------------------------------------
    // Sender and recovery

    private void senderLoop() {
        while (true) {
            LinkTransport transport;
            byte[] data;
            synchronized (lock) {
                while (!closed && (phys == null || outSent >= outProduced)) {
                    try {
                        lock.wait();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                }
                if (closed) {
                    return;
                }
                transport = phys;
                data = out.copyRange(outSent, 32 << 10);
                if (data == null || data.length == 0) {
                    closeLocked(new IOException("ktubeel: send history unavailable"));
                    return;
                }
            }
            IOException failure = null;
            try {
                transport.out().write(data);
                transport.out().flush();
            } catch (IOException e) {
                failure = e;
            }
            synchronized (lock) {
                if (failure != null) {
                    if (phys == transport) {
                        markBrokenLocked(transport, failure);
                    }
                    continue;
                }
                if (phys == transport) {
                    outSent += data.length;
                    lock.notifyAll();
                }
            }
        }
    }

    private void watchdogCheck() {
        synchronized (lock) {
            if (closed || !resumeEnabled || phys == null || idleTimeoutNanos <= 0) {
                return;
            }
            long silent = System.nanoTime() - lastInboundNanos;
            if (silent > idleTimeoutNanos) {
                LinkTransport transport = phys;
                log.accept("ktubeel: no data from gateway for "
                        + TimeUnit.NANOSECONDS.toSeconds(silent) + "s, reconnecting");
                markBrokenLocked(transport, new IOException("inbound idle timeout"));
            }
        }
    }

    private void markBrokenLocked(LinkTransport transport, IOException cause) {
        if (closed || phys != transport) {
            return;
        }
        phys = null;
        try {
            transport.close();
        } catch (RuntimeException ignored) {
            // best effort
        }
        if (!resumeEnabled || graceful) {
            closeLocked(cause);
            return;
        }
        if (!recovering) {
            recovering = true;
            if (deadlineFuture != null) {
                deadlineFuture.cancel(false);
            }
            deadlineFuture = SCHEDULER.schedule(this::onRecoveryDeadline,
                    recoveryTimeoutMs, TimeUnit.MILLISECONDS);
            if (opener != null && !reconnecting) {
                reconnecting = true;
                Thread thread = new Thread(this::reconnectLoop, "ktubeel-reconnect");
                thread.setDaemon(true);
                thread.start();
            }
            log.accept("ktubeel: connection lost (" + cause.getMessage()
                    + "), reconnecting for up to " + (recoveryTimeoutMs / 1000.0) + "s");
        }
        lock.notifyAll();
    }

    private void onRecoveryDeadline() {
        synchronized (lock) {
            if (recovering && !closed) {
                log.accept("ktubeel: reconnect timed out; closing session");
                closeLocked(new IOException("ktubeel: reconnect timeout"));
            }
        }
    }

    private void closeLocked(IOException error) {
        if (closed) {
            return;
        }
        closed = true;
        closedError = error;
        LinkTransport transport = phys;
        phys = null;
        if (deadlineFuture != null) {
            deadlineFuture.cancel(false);
            deadlineFuture = null;
        }
        if (watchdogFuture != null) {
            watchdogFuture.cancel(false);
            watchdogFuture = null;
        }
        lock.notifyAll();
        if (transport != null) {
            try {
                transport.close();
            } catch (RuntimeException ignored) {
                // best effort
            }
        }
    }

    private void reconnectLoop() {
        long backoff = 250L;
        while (true) {
            long currentAttempt;
            long clientRecv;
            synchronized (lock) {
                if (closed || !recovering || !resumeEnabled) {
                    reconnecting = false;
                    return;
                }
                currentAttempt = ++attempt;
                clientRecv = inCommitted;
            }
            LinkTransport transport = null;
            try {
                if (opener != null) {
                    transport = opener.open(3000L);
                }
                if (transport != null) {
                    ResumeResult result = clientResume(transport, currentAttempt, clientRecv);
                    if (result != null && result.status == RESUME_OK) {
                        boolean installed = false;
                        synchronized (lock) {
                            if (!closed && recovering && resumeEnabled) {
                                if (out.contains(result.serverRecv)) {
                                    installLocked(transport, result.serverRecv, currentAttempt);
                                    reconnecting = false;
                                    installed = true;
                                } else {
                                    closeLocked(new IOException("ktubeel: resume failed: replay history unavailable"));
                                }
                            } else {
                                reconnecting = false;
                            }
                        }
                        if (installed) {
                            return;
                        }
                        closeQuietly(transport);
                        synchronized (lock) {
                            if (closed || !recovering) {
                                reconnecting = false;
                                return;
                            }
                        }
                    } else {
                        closeQuietly(transport);
                        if (result != null && (result.status == RESUME_UNKNOWN
                                || result.status == RESUME_HISTORY
                                || result.status == RESUME_BAD_VERSION
                                || result.status == RESUME_INTERNAL)) {
                            synchronized (lock) {
                                if (recovering && !closed) {
                                    closeLocked(new IOException("ktubeel: resume rejected (status "
                                            + result.status + ")"));
                                }
                                reconnecting = false;
                            }
                            return;
                        }
                    }
                }
            } catch (IOException e) {
                if (transport != null) {
                    closeQuietly(transport);
                }
            }

            synchronized (lock) {
                if (closed || !recovering || !resumeEnabled) {
                    reconnecting = false;
                    return;
                }
            }
            try {
                Thread.sleep(backoff);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                synchronized (lock) {
                    reconnecting = false;
                }
                return;
            }
            backoff = Math.min(1000L, backoff * 2);
        }
    }

    private static final class ResumeResult {
        final int status;
        final long serverRecv;

        ResumeResult(int status, long serverRecv) {
            this.status = status;
            this.serverRecv = serverRecv;
        }
    }

    /** Runs the client side of the KTUR/KTRA exchange on a fresh transport. */
    private ResumeResult clientResume(LinkTransport transport, long currentAttempt, long clientRecv) throws IOException {
        ByteBuffer request = ByteBuffer.allocate(38);
        request.put(MAGIC_RESUME_REQ);
        request.putShort((short) RESUME_VERSION);
        request.put(token);
        request.putLong(currentAttempt);
        request.putLong(clientRecv);
        transport.out().write(request.array());
        transport.out().flush();

        byte[] ack = readExactWithTimeout(transport.in(), 16, 3000L);
        for (int i = 0; i < 4; i++) {
            if (ack[i] != MAGIC_RESUME_ACK[i]) {
                return null;
            }
        }
        ByteBuffer reply = ByteBuffer.wrap(ack);
        reply.position(4);
        int version = reply.getShort() & 0xffff;
        if (version != RESUME_VERSION) {
            return new ResumeResult(RESUME_BAD_VERSION, 0);
        }
        reply.getShort(); // status (u8) + reserved
        int status = ack[6] & 0xff;
        long serverRecv = reply.getLong();
        return new ResumeResult(status, serverRecv);
    }

    private static byte[] readExactWithTimeout(InputStream in, int size, long timeoutMs) throws IOException {
        byte[] buf = new byte[size];
        IOException[] failure = new IOException[1];
        Thread reader = new Thread(() -> {
            try {
                McFraming.readFully(in, buf, 0, size);
            } catch (IOException e) {
                failure[0] = e;
            }
        }, "ktubeel-resume-ack");
        reader.setDaemon(true);
        reader.start();
        try {
            reader.join(timeoutMs);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("ktubeel: interrupted during resume handshake");
        }
        if (reader.isAlive()) {
            throw new IOException("ktubeel: resume ack timed out");
        }
        if (failure[0] != null) {
            throw failure[0];
        }
        return buf;
    }

    private void installLocked(LinkTransport transport, long outSentOffset, long currentAttempt) {
        LinkTransport old = phys;
        phys = transport;
        outSent = outSentOffset;
        inReadPos = inCommitted;
        recovering = false;
        lastAttempt = currentAttempt;
        lastInboundNanos = System.nanoTime();
        resumptions++;
        if (deadlineFuture != null) {
            deadlineFuture.cancel(false);
            deadlineFuture = null;
        }
        lock.notifyAll();
        if (old != null && old != transport) {
            try {
                old.close();
            } catch (RuntimeException ignored) {
                // best effort
            }
        }
        log.accept("ktubeel: connection restored (resumed stream #" + resumptions + ")");
    }

    private static void closeQuietly(LinkTransport transport) {
        try {
            transport.close();
        } catch (RuntimeException ignored) {
            // best effort
        }
    }

    /** Bytes retained for replay, stored in chunks so trimming is cheap. */
    private static final class HistoryBuffer {
        int limit;
        private int lastAppend;
        private final ArrayDeque<Chunk> chunks = new ArrayDeque<>();
        private long oldest;
        private long end;

        private static final class Chunk {
            long off;
            byte[] data;
            int len;

            Chunk(long off, byte[] data, int len) {
                this.off = off;
                this.data = data;
                this.len = len;
            }
        }

        void append(byte[] b, int off, int len) {
            if (len <= 0) {
                return;
            }
            lastAppend = len;
            Chunk last = chunks.peekLast();
            if (last != null && len <= CHUNK_MAX && last.len < CHUNK_MAX && last.len + len <= CHUNK_MAX) {
                if (last.data.length < last.len + len) {
                    int grown = Math.min(CHUNK_MAX, Math.max(last.len + len, Math.max(4096, last.data.length * 2)));
                    last.data = java.util.Arrays.copyOf(last.data, grown);
                }
                System.arraycopy(b, off, last.data, last.len, len);
                last.len += len;
                end += len;
                trim();
                return;
            }
            byte[] copy = new byte[len];
            System.arraycopy(b, off, copy, 0, len);
            chunks.addLast(new Chunk(end, copy, len));
            end += len;
            trim();
        }

        private void trim() {
            int keep = limit;
            if (lastAppend > keep) {
                keep = lastAppend;
            }
            while (end - oldest > keep && !chunks.isEmpty()) {
                long drop = (end - oldest) - keep;
                Chunk first = chunks.peekFirst();
                if (drop >= first.len) {
                    oldest += first.len;
                    chunks.pollFirst();
                    continue;
                }
                int cut = (int) drop;
                byte[] rest = new byte[first.len - cut];
                System.arraycopy(first.data, cut, rest, 0, rest.length);
                first.data = rest;
                first.len = rest.length;
                first.off += cut;
                oldest += cut;
            }
        }

        boolean contains(long offset) {
            return offset >= oldest && offset <= end;
        }

        byte[] copyRange(long offset, int max) {
            if (offset < oldest || offset > end || max <= 0) {
                return null;
            }
            int want = (int) Math.min((long) max, end - offset);
            if (want <= 0) {
                return null;
            }
            ByteArrayOutputStream out = new ByteArrayOutputStream(want);
            for (Chunk chunk : chunks) {
                long cend = chunk.off + chunk.len;
                if (cend <= offset) {
                    continue;
                }
                int start = offset > chunk.off ? (int) (offset - chunk.off) : 0;
                int take = Math.min(chunk.len - start, want - out.size());
                if (take <= 0) {
                    break;
                }
                out.write(chunk.data, start, take);
                if (out.size() >= want) {
                    break;
                }
            }
            return out.toByteArray();
        }
    }
}
