package ktubeel

import (
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"
)

// Resume support: after a session was negotiated as resumable, a broken
// physical transport (UDP/KCP channel or TCP connection) does not end the
// logical Minecraft stream immediately.  Both ends keep their record-layer
// state, retain a bounded history of sent stream bytes and remember how many
// bytes the peer has fully decoded.  The client reconnects, proves it owns
// the session token and tells the gateway how much it received; both sides
// replay from that offset and continue the same stream.

const (
	// FlagResume is the hello/ack capability flag for resumable sessions.
	FlagResume uint32 = 1 << 0

	// ResumeVersion is the preface version of the resume handshake.
	ResumeVersion uint16 = 1

	// ResumeMagicReq and ResumeMagicAck start a resume exchange.
	ResumeMagicReq = "KTUR"
	ResumeMagicAck = "KTRA"

	// resumeRequestSize is the size of the resume request body after magic.
	resumeRequestSize = 2 + 16 + 8 + 8
	// resumeAckSize is the fixed size of a resume ack.
	resumeAckSize = 16

	// HistoryLimitBytes bounds the replay history kept per direction.
	HistoryLimitBytes = 2 << 20
	// maxUnsentBytes applies backpressure to the record producer when the
	// active transport cannot take bytes fast enough (or is recovering).
	maxUnsentBytes = 512 << 10

	// DefaultIdleTimeout treats a physical link without any inbound bytes as
	// broken.  Minecraft servers send a keep-alive about every 15 seconds.
	DefaultIdleTimeout = 20 * time.Second
	// DefaultRecoveryTimeout bounds how long either side waits for a resume.
	DefaultRecoveryTimeout = 15 * time.Second
)

// Resume statuses in the KTRA ack.
const (
	ResumeOK            byte = 0
	ResumeUnknown       byte = 1 // no live resumable session for this token
	ResumeHistory       byte = 2 // requested replay offset is no longer retained
	ResumeBadVersion    byte = 3
	ResumeStaleAttempt  byte = 4
	ResumeInternalError byte = 5
)

// Hello ack statuses (existing 0..2 kept; 3 added for the delayed backend dial).
const (
	AckOK             byte = 0
	AckBadVersion     byte = 1
	AckManifestLarge  byte = 2
	AckBackendFailure byte = 3
)

// ErrLinkInterrupt is returned by a resumable link read while its physical
// transport is being replaced.  Record readers retry the whole record after
// WaitRecovered, which realigns the input with the last complete record.
var ErrLinkInterrupt = errors.New("ktubeel: link interrupted")

// histBuffer retains the most recent bytes of one direction of a logical
// stream and supports reading an arbitrary range inside that window.
type histBuffer struct {
	limit      int
	lastAppend int
	chunks     []histChunk
	oldest     int64
	end        int64
}

const histChunkMax = 64 << 10

type histChunk struct {
	off  int64
	data []byte
}

func (h *histBuffer) append(p []byte) {
	if len(p) == 0 {
		return
	}
	h.lastAppend = len(p)
	if len(p) <= histChunkMax && len(h.chunks) > 0 {
		last := &h.chunks[len(h.chunks)-1]
		if len(last.data) < histChunkMax && len(last.data)+len(p) <= histChunkMax {
			if cap(last.data)-len(last.data) >= len(p) {
				last.data = append(last.data, p...)
				h.end += int64(len(p))
				h.trim()
				return
			}
		}
	}
	cp := make([]byte, len(p))
	copy(cp, p)
	h.chunks = append(h.chunks, histChunk{off: h.end, data: cp})
	h.end += int64(len(p))
	h.trim()
}

func (h *histBuffer) trim() {
	keep := h.limit
	if h.lastAppend > keep {
		keep = h.lastAppend
	}
	for h.end-h.oldest > int64(keep) && len(h.chunks) > 0 {
		drop := (h.end - h.oldest) - int64(keep)
		first := &h.chunks[0]
		if drop >= int64(len(first.data)) {
			h.oldest += int64(len(first.data))
			h.chunks = h.chunks[1:]
			continue
		}
		first.data = first.data[drop:]
		first.off += drop
		h.oldest += drop
	}
}

func (h *histBuffer) contains(off int64) bool {
	return off >= h.oldest && off <= h.end
}

// copyRange returns up to max bytes starting at off, or nil when off is
// outside the retained window.
func (h *histBuffer) copyRange(off int64, max int) []byte {
	if off < h.oldest || off > h.end || max <= 0 {
		return nil
	}
	want := int(h.end - off)
	if want > max {
		want = max
	}
	if want <= 0 {
		return nil
	}
	out := make([]byte, 0, want)
	for _, c := range h.chunks {
		cend := c.off + int64(len(c.data))
		if cend <= off {
			continue
		}
		start := int64(0)
		if off > c.off {
			start = off - c.off
		}
		take := len(c.data) - int(start)
		if take > want-len(out) {
			take = want - len(out)
		}
		if take <= 0 {
			break
		}
		out = append(out, c.data[start:int64(start)+int64(take)]...)
		if len(out) >= want {
			break
		}
	}
	return out
}

// LinkOptions configures a ResumableLink.
type LinkOptions struct {
	Server          bool
	Token           [16]byte
	Open            func(timeout time.Duration) (io.ReadWriteCloser, error)
	Logf            func(string, ...any)
	HistoryLimit    int
	IdleTimeout     time.Duration
	RecoveryTimeout time.Duration
	OnClosed        func()
}

// ResumableLink is a logical bidirectional byte stream that survives physical
// transport replacement.
//
// It implements io.Reader (logical inbound bytes, decoded records from the
// gateway) and io.Writer (logical outbound bytes, records towards the peer).
// Both directions share one mutex; actual physical reads and writes happen
// without holding it.
type ResumableLink struct {
	server          bool
	token           [16]byte
	open            func(time.Duration) (io.ReadWriteCloser, error)
	logf            func(string, ...any)
	historyLimit    int
	idleTimeout     time.Duration
	recoveryTimeout time.Duration
	onClosed        func()

	mu              sync.Mutex
	wake            chan struct{}
	done            chan struct{}
	out             histBuffer
	outProduced     int64
	outSent         int64
	inCommitted     int64
	inReadPos       int64
	phys            io.ReadWriteCloser
	physDone        chan struct{}
	lastInbound     time.Time
	resumeEnabled   bool
	recovering      bool
	recoveryUntil   time.Time
	deadlineTimer   *time.Timer
	closed          bool
	closedErr       error
	graceful        bool
	resumptions     int64
	attempt         uint64
	lastAttempt     uint64
	reconnecting    bool
	stopWatch       chan struct{}
	watchStopOnce   sync.Once
	closeSignalOnce sync.Once
}

// NewResumableLink wraps an already connected physical transport.
func NewResumableLink(opts LinkOptions, initial io.ReadWriteCloser) *ResumableLink {
	if opts.HistoryLimit <= 0 {
		opts.HistoryLimit = HistoryLimitBytes
	}
	if opts.IdleTimeout <= 0 {
		opts.IdleTimeout = DefaultIdleTimeout
	}
	if opts.RecoveryTimeout <= 0 {
		opts.RecoveryTimeout = DefaultRecoveryTimeout
	}
	logf := opts.Logf
	if logf == nil {
		logf = func(string, ...any) {}
	}
	l := &ResumableLink{
		server:          opts.Server,
		token:           opts.Token,
		open:            opts.Open,
		logf:            logf,
		historyLimit:    opts.HistoryLimit,
		idleTimeout:     opts.IdleTimeout,
		recoveryTimeout: opts.RecoveryTimeout,
		onClosed:        opts.OnClosed,
		wake:            make(chan struct{}),
		done:            make(chan struct{}),
		phys:            initial,
		physDone:        make(chan struct{}),
		lastInbound:     time.Now(),
		resumeEnabled:   true,
		stopWatch:       make(chan struct{}),
	}
	l.out.limit = l.historyLimit
	go l.senderLoop()
	go l.watchdogLoop()
	return l
}

func (l *ResumableLink) broadcastLocked() {
	close(l.wake)
	l.wake = make(chan struct{})
}

// Resumptions returns how many times this link has been resumed.
func (l *ResumableLink) Resumptions() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.resumptions
}

// Token returns the session resume token.
func (l *ResumableLink) Token() [16]byte { return l.token }

// SetOnClosed installs the callback run once when the link closes.
func (l *ResumableLink) SetOnClosed(fn func()) {
	l.mu.Lock()
	l.onClosed = fn
	l.mu.Unlock()
}

// Write appends plaintext bytes to the logical outbound stream.  It blocks
// while more than maxUnsentBytes are waiting to be written to the physical
// transport (including while the link is recovering).
func (l *ResumableLink) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	l.mu.Lock()
	for {
		if l.closed {
			err := l.closedErr
			if err == nil {
				err = io.ErrClosedPipe
			}
			l.mu.Unlock()
			return 0, err
		}
		if l.outProduced-l.outSent < int64(maxUnsentBytes) {
			break
		}
		ch := l.wake
		l.mu.Unlock()
		<-ch
		l.mu.Lock()
	}
	l.out.append(p)
	l.outProduced += int64(len(p))
	l.broadcastLocked()
	l.mu.Unlock()
	return len(p), nil
}

// Read returns logical inbound bytes.  When the physical transport fails it
// returns ErrLinkInterrupt; the caller (record reader) should call
// WaitRecovered and retry the whole record.
func (l *ResumableLink) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	for {
		l.mu.Lock()
		if l.closed {
			err := l.closedErr
			l.mu.Unlock()
			if err == nil {
				return 0, io.EOF
			}
			return 0, err
		}
		phys := l.phys
		if phys == nil {
			l.mu.Unlock()
			return 0, ErrLinkInterrupt
		}
		l.mu.Unlock()

		n, err := phys.Read(p)

		l.mu.Lock()
		if l.phys != phys {
			// The physical transport was replaced while this read was in
			// flight; whatever it returned is stale and must be replayed.
			l.mu.Unlock()
			return 0, ErrLinkInterrupt
		}
		if err != nil {
			if !l.resumeEnabled {
				l.closeLocked(err)
				l.mu.Unlock()
				return 0, err
			}
			l.markBrokenLocked(phys, err)
			l.mu.Unlock()
			return 0, ErrLinkInterrupt
		}
		if n > 0 {
			l.inReadPos += int64(n)
			l.lastInbound = time.Now()
			l.mu.Unlock()
			return n, nil
		}
		l.mu.Unlock()
	}
}

// CommitRead records that the consumer has fully decoded records up to
// position.  This is the offset replayed by the peer after a recovery.
func (l *ResumableLink) CommitRead(position int64) {
	l.mu.Lock()
	if position > l.inCommitted {
		l.inCommitted = position
	}
	l.mu.Unlock()
}

// WaitRecovered blocks until a replacement transport has been installed (or
// the link has failed).  Before returning success it rewinds the logical read
// position to the last committed record boundary.
func (l *ResumableLink) WaitRecovered() error {
	l.mu.Lock()
	for l.recovering && !l.closed {
		ch := l.wake
		l.mu.Unlock()
		<-ch
		l.mu.Lock()
	}
	if l.closed {
		err := l.closedErr
		l.mu.Unlock()
		if err == nil {
			return io.EOF
		}
		return err
	}
	l.inReadPos = l.inCommitted
	l.mu.Unlock()
	return nil
}

// DisableRecovery turns the link into a plain wrapper for the rest of the
// session (used after the record layer switches to opaque raw bytes).
func (l *ResumableLink) DisableRecovery() {
	l.mu.Lock()
	l.resumeEnabled = false
	if l.recovering && l.phys == nil && !l.closed {
		l.closeLocked(errors.New("ktubeel: link lost in raw passthrough mode"))
	}
	l.mu.Unlock()
}

// CloseNow closes the link immediately and fails all pending operations.
func (l *ResumableLink) CloseNow() {
	l.mu.Lock()
	if !l.closed {
		l.closeLocked(errors.New("ktubeel: link closed"))
	}
	l.mu.Unlock()
}

// CloseGraceful waits until everything written so far reached the physical
// transport (up to timeout), then closes it like a clean EOF.
func (l *ResumableLink) CloseGraceful(timeout time.Duration) {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return
	}
	l.graceful = true
	l.broadcastLocked()
	deadline := time.Now().Add(timeout)
	for !l.closed && l.phys != nil && l.outSent < l.outProduced {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			break
		}
		ch := l.wake
		l.mu.Unlock()
		timer := time.NewTimer(remaining)
		select {
		case <-ch:
			timer.Stop()
		case <-timer.C:
		}
		l.mu.Lock()
	}
	if !l.closed {
		l.closeLocked(nil)
	}
	l.mu.Unlock()
}

func (l *ResumableLink) closeLocked(cause error) {
	if l.closed {
		return
	}
	l.closed = true
	l.closedErr = cause
	phys := l.phys
	l.phys = nil
	done := l.physDone
	l.physDone = nil
	if l.deadlineTimer != nil {
		l.deadlineTimer.Stop()
		l.deadlineTimer = nil
	}
	l.watchStopOnce.Do(func() {
		if l.stopWatch != nil {
			close(l.stopWatch)
		}
	})
	l.closeSignalOnce.Do(func() { close(l.done) })
	l.broadcastLocked()
	if phys != nil {
		phys.Close()
	}
	if done != nil {
		close(done)
	}
	if l.onClosed != nil {
		cb := l.onClosed
		go cb()
	}
}

func (l *ResumableLink) markBrokenLocked(phys io.ReadWriteCloser, cause error) {
	if l.closed || l.phys != phys {
		return
	}
	l.phys = nil
	done := l.physDone
	l.physDone = nil
	if phys != nil {
		phys.Close()
	}
	if done != nil {
		close(done)
	}
	if !l.resumeEnabled || l.graceful {
		l.closeLocked(cause)
		return
	}
	if !l.recovering {
		l.recovering = true
		l.recoveryUntil = time.Now().Add(l.recoveryTimeout)
		if !l.server && l.open != nil && !l.reconnecting {
			l.reconnecting = true
			go l.reconnectLoop()
		}
		if l.deadlineTimer == nil {
			l.deadlineTimer = time.AfterFunc(l.recoveryTimeout, l.onRecoveryDeadline)
		}
		l.logf("link lost (%v); waiting up to %s for reconnect", cause, l.recoveryTimeout)
	}
	l.broadcastLocked()
}

func (l *ResumableLink) onRecoveryDeadline() {
	l.mu.Lock()
	if l.recovering && !l.closed {
		l.logf("recovery timed out after %s; closing session", l.recoveryTimeout)
		l.closeLocked(errors.New("ktubeel: reconnect timeout"))
	}
	l.mu.Unlock()
}

// installLocked swaps in a resumed physical transport.  The caller must hold
// l.mu and must already have sent any resume ack on phys.
func (l *ResumableLink) installLocked(phys io.ReadWriteCloser, outSentOffset int64, attempt uint64) {
	oldPhys := l.phys
	oldDone := l.physDone
	l.phys = phys
	l.physDone = make(chan struct{})
	l.outSent = outSentOffset
	l.inReadPos = l.inCommitted
	l.recovering = false
	l.lastAttempt = attempt
	l.lastInbound = time.Now()
	if l.deadlineTimer != nil {
		l.deadlineTimer.Stop()
		l.deadlineTimer = nil
	}
	l.resumptions++
	l.broadcastLocked()
	if oldPhys != nil {
		oldPhys.Close()
	}
	if oldDone != nil {
		close(oldDone)
	}
	l.logf("link resumed: replay out=%d, peer_replay in=%d", outSentOffset, l.inCommitted)
}

func (l *ResumableLink) senderLoop() {
	for {
		l.mu.Lock()
		for !l.closed && (l.phys == nil || l.outSent >= l.outProduced) {
			if l.closed {
				break
			}
			ch := l.wake
			l.mu.Unlock()
			<-ch
			l.mu.Lock()
		}
		if l.closed {
			l.mu.Unlock()
			return
		}
		phys := l.phys
		data := l.out.copyRange(l.outSent, 32<<10)
		if len(data) == 0 {
			l.closeLocked(errors.New("ktubeel: send history unavailable"))
			l.mu.Unlock()
			return
		}
		l.mu.Unlock()

		n, err := phys.Write(data)

		l.mu.Lock()
		if err != nil {
			if l.phys == phys {
				l.markBrokenLocked(phys, err)
			}
			l.mu.Unlock()
			continue
		}
		if l.phys == phys && n > 0 {
			l.outSent += int64(n)
			l.broadcastLocked()
		}
		l.mu.Unlock()
	}
}

func (l *ResumableLink) watchdogLoop() {
	if l.idleTimeout <= 0 {
		return
	}
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-l.stopWatch:
			return
		case now := <-ticker.C:
			l.mu.Lock()
			if !l.closed && l.resumeEnabled && l.phys != nil && now.Sub(l.lastInbound) > l.idleTimeout {
				phys := l.phys
				l.logf("no inbound data for %s; treating link as interrupted", now.Sub(l.lastInbound).Round(time.Millisecond))
				l.markBrokenLocked(phys, errors.New("inbound idle timeout"))
			}
			l.mu.Unlock()
		}
	}
}

// AcceptResume validates a resume request for this session, replies on phys
// and, on success, swaps phys in as the active transport.  The returned
// channel is closed when that physical transport is later replaced or the
// link ends.
func (l *ResumableLink) AcceptResume(phys io.ReadWriteCloser, attempt uint64, clientRecv int64) (byte, <-chan struct{}) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed || !l.resumeEnabled {
		return ResumeUnknown, nil
	}
	if attempt <= l.lastAttempt {
		return ResumeStaleAttempt, nil
	}
	if !l.out.contains(clientRecv) {
		l.logf("resume rejected: client offset %d outside history [%d, %d]",
			clientRecv, l.out.oldest, l.out.end)
		return ResumeHistory, nil
	}
	serverRecv := l.inCommitted
	if err := writeResumeAck(phys, ResumeOK, serverRecv); err != nil {
		phys.Close()
		return ResumeInternalError, nil
	}
	l.lastAttempt = attempt
	l.installLocked(phys, clientRecv, attempt)
	return ResumeOK, l.physDone
}

func (l *ResumableLink) reconnectLoop() {
	backoff := 250 * time.Millisecond
	for {
		l.mu.Lock()
		if l.closed || !l.recovering || !l.resumeEnabled {
			l.reconnecting = false
			l.mu.Unlock()
			return
		}
		if !time.Now().Before(l.recoveryUntil) {
			l.reconnecting = false
			l.mu.Unlock()
			return
		}
		l.attempt++
		attempt := l.attempt
		clientRecv := l.inCommitted
		open := l.open
		l.mu.Unlock()

		if open != nil {
			phys, err := open(3 * time.Second)
			if err == nil && phys != nil {
				status, serverRecv, herr := l.clientResume(phys, attempt, clientRecv)
				if herr == nil && status == ResumeOK {
					l.mu.Lock()
					if !l.closed && l.recovering && l.resumeEnabled {
						if l.out.contains(serverRecv) {
							l.installLocked(phys, serverRecv, attempt)
							l.reconnecting = false
							l.mu.Unlock()
							return
						}
						l.closeLocked(errors.New("ktubeel: resume failed: replay history unavailable"))
					}
					l.reconnecting = false
					l.mu.Unlock()
					phys.Close()
					return
				}
				phys.Close()
				if status == ResumeUnknown || status == ResumeHistory || status == ResumeBadVersion ||
					(status == ResumeInternalError && herr != nil) {
					l.mu.Lock()
					if l.recovering && !l.closed {
						msg := resumeStatusText(status)
						if herr != nil {
							msg = herr.Error()
						}
						l.closeLocked(fmt.Errorf("ktubeel: resume rejected: %s", msg))
					}
					l.reconnecting = false
					l.mu.Unlock()
					return
				}
			}
		}

		timer := time.NewTimer(backoff)
		select {
		case <-l.done:
			timer.Stop()
			l.mu.Lock()
			l.reconnecting = false
			l.mu.Unlock()
			return
		case <-timer.C:
		}
		if backoff < time.Second {
			backoff *= 2
			if backoff > time.Second {
				backoff = time.Second
			}
		}
	}
}

func (l *ResumableLink) clientResume(phys io.ReadWriteCloser, attempt uint64, clientRecv int64) (byte, int64, error) {
	var req [4 + resumeRequestSize]byte
	copy(req[0:4], ResumeMagicReq)
	binary.BigEndian.PutUint16(req[4:6], ResumeVersion)
	copy(req[6:22], l.token[:])
	binary.BigEndian.PutUint64(req[22:30], attempt)
	binary.BigEndian.PutUint64(req[30:38], uint64(clientRecv))
	if _, err := phys.Write(req[:]); err != nil {
		return ResumeInternalError, 0, err
	}
	ack, err := readExactTimeout(phys, resumeAckSize, 3*time.Second)
	if err != nil {
		return ResumeInternalError, 0, err
	}
	if string(ack[0:4]) != ResumeMagicAck {
		return ResumeInternalError, 0, errors.New("bad resume ack magic")
	}
	if binary.BigEndian.Uint16(ack[4:6]) != ResumeVersion {
		return ResumeBadVersion, 0, nil
	}
	status := ack[6]
	serverRecv := int64(binary.BigEndian.Uint64(ack[8:16]))
	return status, serverRecv, nil
}

func resumeStatusText(status byte) string {
	switch status {
	case ResumeUnknown:
		return "unknown session"
	case ResumeHistory:
		return "replay history unavailable"
	case ResumeBadVersion:
		return "protocol version mismatch"
	case ResumeStaleAttempt:
		return "stale attempt"
	case ResumeInternalError:
		return "gateway internal error"
	default:
		return fmt.Sprintf("status %d", status)
	}
}

func writeResumeAck(w io.Writer, status byte, serverRecv int64) error {
	var ack [resumeAckSize]byte
	copy(ack[0:4], ResumeMagicAck)
	binary.BigEndian.PutUint16(ack[4:6], ResumeVersion)
	ack[6] = status
	binary.BigEndian.PutUint64(ack[8:16], uint64(serverRecv))
	_, err := w.Write(ack[:])
	return err
}

func readExactTimeout(r io.Reader, n int, timeout time.Duration) ([]byte, error) {
	type result struct {
		buf []byte
		err error
	}
	ch := make(chan result, 1)
	go func() {
		buf := make([]byte, n)
		_, err := io.ReadFull(r, buf)
		ch <- result{buf, err}
	}()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case res := <-ch:
		return res.buf, res.err
	case <-timer.C:
		return nil, errors.New("ktubeel: timeout")
	}
}

func newToken() ([16]byte, error) {
	var token [16]byte
	_, err := rand.Read(token[:])
	return token, err
}

// linkRegistry maps resume tokens to live server-side sessions.
type linkRegistry struct {
	mu    sync.Mutex
	links map[[16]byte]*ResumableLink
}

var resumeRegistry = &linkRegistry{links: make(map[[16]byte]*ResumableLink)}

func registerLink(token [16]byte, link *ResumableLink) {
	resumeRegistry.mu.Lock()
	resumeRegistry.links[token] = link
	resumeRegistry.mu.Unlock()
}

func unregisterLink(token [16]byte, link *ResumableLink) {
	resumeRegistry.mu.Lock()
	if cur, ok := resumeRegistry.links[token]; ok && cur == link {
		delete(resumeRegistry.links, token)
	}
	resumeRegistry.mu.Unlock()
}

func lookupLink(token [16]byte) *ResumableLink {
	resumeRegistry.mu.Lock()
	link := resumeRegistry.links[token]
	resumeRegistry.mu.Unlock()
	return link
}
