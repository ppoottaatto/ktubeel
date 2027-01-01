package ktubeel

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// MagicHello starts a Ktubeel client hello on a freshly opened channel.
	MagicHello = "KTUB"
	// MagicAck starts the gateway's answer.
	MagicAck = "KTBA"
	// ProtocolVersion is the Ktubeel stream protocol version.
	ProtocolVersion uint16 = 1

	// MaxManifest bounds the number of cached-packet hashes a client may offer.
	MaxManifest = 2048
	// MinCachePacket and MaxCachePacket bound which clientbound packets enter
	// the content-addressed cache (both peers apply the same rule).
	MinCachePacket = 256
	MaxCachePacket = 4 << 20
	// SessionRingBytes is the deterministic per-session ring size in bytes.
	SessionRingBytes = 8 << 20

	// helloTimeout bounds how long the gateway waits for the first bytes of a
	// channel: "KTUB" starts Ktubeel, "KTUR" resumes a session, anything else
	// is treated as a legacy (Tuberl) transparent byte-stream client.
	helloTimeout = 10 * time.Second
	// resumeReadTimeout bounds reading a resume prelude after the magic.
	resumeReadTimeout = 5 * time.Second
	// switchTimeout bounds how long the gateway waits for the client's
	// Encryption Response + raw switch records.
	switchTimeout = 30 * time.Second
)

var (
	errEncryptionRequest = errors.New("ktubeel: encryption requested")
	errRawSwitch         = errors.New("ktubeel: client switched to raw")
	errHelloTimeout      = errors.New("ktubeel: hello timeout")
	errBackendBye        = errors.New("ktubeel: backend closed")
	errPeerBye           = errors.New("ktubeel: client closed")
)

// Stats summarises one optimized channel.
type Stats struct {
	BackendRaw   int64 // clientbound payload bytes received from the backend
	ClientRaw    int64 // serverbound payload bytes received from the client
	TunnelOut    int64 // wire bytes written to the client by the record layer
	Refs         int64 // packets replaced by a cache reference
	RefBytes     int64 // payload bytes those references stand for
	RawPackets   int64
	RefPackets   int64
	RawPacketsOK int64
}

// Serve runs one Ktubeel gateway connection using an already connected backend.
// It is the convenience entry point used by tests and by older callers; new
// code should use ServeStream so resume connections do not dial a backend.
func Serve(stream io.ReadWriteCloser, backend net.Conn, logf func(string, ...any)) {
	if logf == nil {
		logf = func(string, ...any) {}
	}
	used := false
	dial := func() (net.Conn, error) {
		if used {
			return nil, errors.New("ktubeel: backend already used")
		}
		used = true
		return backend, nil
	}
	ServeStream(stream, dial, logf)
	if !used && backend != nil {
		backend.Close()
	}
}

// ServeStream runs the gateway side on one freshly accepted stream (a KCP
// channel or a TCP connection).  The first bytes choose between a fresh
// Ktubeel session ("KTUB"), resuming a recovering session ("KTUR") and legacy
// transparent byte passthrough.  dial is only called for fresh/legacy
// connections; a resume connection is handed to the existing session without
// touching the Minecraft server.
func ServeStream(stream io.ReadWriteCloser, dial func() (net.Conn, error), logf func(string, ...any)) {
	if logf == nil {
		logf = func(string, ...any) {}
	}
	if !flateDictOK() {
		logf("warning: this Go toolchain writes corrupt DEFLATE streams with a preset dictionary; " +
			"cross-record dictionary compression is disabled (build with Go 1.27 or newer)")
	}
	magic, err := readWithTimeout(stream, 4, helloTimeout)
	if err != nil {
		if errors.Is(err, errHelloTimeout) {
			logf("no hello within %s; closing", helloTimeout)
		}
		stream.Close()
		return
	}
	if string(magic) == ResumeMagicReq {
		handleResume(stream, logf)
		return
	}
	if string(magic) != MagicHello {
		backend, derr := dial()
		if derr != nil {
			logf("cannot reach minecraft server: %v", derr)
			stream.Close()
			return
		}
		logf("legacy raw client")
		pipeBoth(stream, backend, magic)
		return
	}

	version, flags, manifest, count, ok := readHello(stream)
	if !ok {
		stream.Close()
		return
	}
	if version != ProtocolVersion {
		writeAckExt(stream, 1, 0, AckBadVersion, nil)
		logf("unsupported ktubeel version %d", version)
		stream.Close()
		return
	}
	if count > MaxManifest {
		writeAckExt(stream, ProtocolVersion, 0, AckManifestLarge, nil)
		logf("manifest too large (%d entries)", count)
		stream.Close()
		return
	}
	if flags&FlagResume != 0 {
		token, terr := newToken()
		if terr != nil {
			writeAckExt(stream, ProtocolVersion, 0, AckBackendFailure, nil)
			stream.Close()
			return
		}
		backend, derr := dial()
		if derr != nil {
			writeAckExt(stream, ProtocolVersion, 0, AckBackendFailure, nil)
			logf("cannot reach minecraft server: %v", derr)
			stream.Close()
			return
		}
		batch := flags&FlagBatch != 0
		statsOK := flags&FlagStats != 0
		ackFlags := FlagResume
		if batch {
			ackFlags |= FlagBatch
		}
		if statsOK {
			ackFlags |= FlagStats
		}
		if err := writeAckExt(stream, ProtocolVersion, ackFlags, AckOK, &token); err != nil {
			backend.Close()
			stream.Close()
			return
		}
		link := NewResumableLink(LinkOptions{
			Server: true,
			Token:  token,
			Logf:   logf,
		}, stream)
		link.SetOnClosed(func() { unregisterLink(token, link) })
		registerLink(token, link)
		s := &serverSession{
			backend:       backend,
			logf:          logf,
			manifest:      manifest,
			ring:          NewSessionRing(SessionRingBytes),
			framing:       NewFramingState(),
			manifestCount: len(manifest),
			link:          link,
			reader:        link,
			writer:        link,
			batch:         batch,
			sendStats:     statsOK,
		}
		s.serve()
		return
	}

	backend, derr := dial()
	if derr != nil {
		writeAckExt(stream, ProtocolVersion, 0, AckBackendFailure, nil)
		logf("cannot reach minecraft server: %v", derr)
		stream.Close()
		return
	}
	batch := flags&FlagBatch != 0
	statsOK := flags&FlagStats != 0
	ackFlags := uint32(0)
	if batch {
		ackFlags |= FlagBatch
	}
	if statsOK {
		ackFlags |= FlagStats
	}
	if err := writeAckExt(stream, ProtocolVersion, ackFlags, AckOK, nil); err != nil {
		backend.Close()
		stream.Close()
		return
	}
	s := &serverSession{
		stream:        stream,
		backend:       backend,
		logf:          logf,
		manifest:      manifest,
		ring:          NewSessionRing(SessionRingBytes),
		framing:       NewFramingState(),
		manifestCount: len(manifest),
		reader:        stream,
		writer:        stream,
		batch:         batch,
		sendStats:     statsOK,
	}
	s.serve()
}

// handleResume reads a resume prelude on a fresh physical connection and hands
// it to the matching session.  On success the stream now belongs to that
// session; this function waits until the physical transport is replaced or the
// session ends and then returns without closing it (the link already did).
func handleResume(stream io.ReadWriteCloser, logf func(string, ...any)) {
	body, err := readWithTimeout(stream, resumeRequestSize, resumeReadTimeout)
	if err != nil {
		logf("resume prelude incomplete: %v", err)
		stream.Close()
		return
	}
	version := binary.BigEndian.Uint16(body[0:2])
	if version != ResumeVersion {
		writeResumeAck(stream, ResumeBadVersion, 0)
		stream.Close()
		return
	}
	var token [16]byte
	copy(token[:], body[2:18])
	attempt := binary.BigEndian.Uint64(body[18:26])
	clientRecv := int64(binary.BigEndian.Uint64(body[26:34]))
	link := lookupLink(token)
	if link == nil {
		writeResumeAck(stream, ResumeUnknown, 0)
		stream.Close()
		return
	}
	status, done := link.AcceptResume(stream, attempt, clientRecv)
	if status != ResumeOK {
		writeResumeAck(stream, status, 0)
		stream.Close()
		return
	}
	if done != nil {
		<-done
	}
}

type serverSession struct {
	stream        io.ReadWriteCloser // non-resumable physical stream, nil for resumable sessions
	reader        io.Reader
	writer        io.Writer
	link          *ResumableLink // nil for plain (non-resumable) sessions
	backend       net.Conn
	logf          func(string, ...any)
	manifest      map[Hash]struct{}
	manifestCount int
	ring          *SessionRing
	framing       *FramingState
	stats         Stats
	backendWire   atomic.Int64
	batch         bool
	sendStats     bool
}

func readWithTimeout(r io.Reader, n int, timeout time.Duration) ([]byte, error) {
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
	select {
	case res := <-ch:
		return res.buf, res.err
	case <-time.After(timeout):
		return nil, errHelloTimeout
	}
}

func readHello(stream io.Reader) (version uint16, flags uint32, manifest map[Hash]struct{}, count int, ok bool) {
	var head [10]byte
	if _, err := io.ReadFull(stream, head[:]); err != nil {
		return 0, 0, nil, 0, false
	}
	version = binary.BigEndian.Uint16(head[0:2])
	flags = binary.BigEndian.Uint32(head[2:6])
	count = int(binary.BigEndian.Uint32(head[6:10]))
	if count < 0 || count > MaxManifest {
		return version, flags, map[Hash]struct{}{}, count, true
	}
	manifest = make(map[Hash]struct{}, count)
	if count == 0 {
		return version, flags, manifest, 0, true
	}
	raw := make([]byte, count*16)
	if _, err := io.ReadFull(stream, raw); err != nil {
		return 0, 0, nil, 0, false
	}
	for i := 0; i < count; i++ {
		var h Hash
		copy(h[:], raw[i*16:(i+1)*16])
		manifest[h] = struct{}{}
	}
	return version, flags, manifest, count, true
}

func writeAckExt(w io.Writer, version uint16, flags uint32, status byte, token *[16]byte) error {
	var ack [11 + 16]byte
	copy(ack[0:4], MagicAck)
	binary.BigEndian.PutUint16(ack[4:6], version)
	binary.BigEndian.PutUint32(ack[6:10], flags)
	ack[10] = status
	n := 11
	if token != nil {
		copy(ack[11:27], token[:])
		n = 27
	}
	_, err := w.Write(ack[:n])
	return err
}

func (s *serverSession) readRecord(rr *RecordReader) ([]byte, error) {
	for {
		plain, err := rr.ReadRecord()
		if err == nil {
			if s.link != nil {
				s.link.CommitRead(rr.BytesRead)
			}
			return plain, nil
		}
		if s.link != nil && errors.Is(err, ErrLinkInterrupt) {
			if werr := s.link.WaitRecovered(); werr != nil {
				return nil, werr
			}
			continue
		}
		return nil, err
	}
}

func (s *serverSession) closeLinkOrStream() {
	if s.link != nil {
		s.link.CloseNow()
	} else if s.stream != nil {
		s.stream.Close()
	}
}

func (s *serverSession) serve() {
	writer := NewRecordWriter(s.writer)
	var bw *batchWriter
	if s.batch {
		bw = newBatchWriter(writer)
	}
	reader := NewRecordReader(s.reader)

	downCh := make(chan error, 1)
	upCh := make(chan error, 1)
	go func() { downCh <- s.downlink(writer, bw) }()
	go func() { upCh <- s.uplink(reader) }()

	var first error
	fromDown := false
	select {
	case first = <-downCh:
		fromDown = true
	case first = <-upCh:
	}

	// waitOther waits for the direction that did not deliver the first error.
	waitOther := func(timeout time.Duration) (error, bool) {
		timer := time.NewTimer(timeout)
		defer timer.Stop()
		if fromDown {
			select {
			case err := <-upCh:
				return err, true
			case <-timer.C:
				return nil, false
			}
		}
		select {
		case err := <-downCh:
			return err, true
		case <-timer.C:
			return nil, false
		}
	}

	if first == errEncryptionRequest || first == errRawSwitch {
		second, ok := waitOther(switchTimeout)
		if ok && ((first == errEncryptionRequest && second == errRawSwitch) ||
			(first == errRawSwitch && second == errEncryptionRequest)) {
			s.logf("switching to opaque raw passthrough (online-mode backend)")
			s.logStats()
			if s.link != nil {
				s.link.DisableRecovery()
				pipeBoth(&linkStream{link: s.link}, s.backend, nil)
				return
			}
			pipeBoth(s.stream, s.backend, nil)
			return
		}
		if ok {
			s.logf("raw switch rejected (first=%v second=%v)", first, second)
		} else {
			s.logf("raw switch timed out waiting for the other direction (first=%v)", first)
		}
		s.closeLinkOrStream()
		s.backend.Close()
		if !ok {
			waitOther(2 * time.Second)
		}
		s.logStats()
		return
	}

	if first == errBackendBye && s.link != nil {
		s.logf("session ended: backend closed")
		s.link.CloseGraceful(5 * time.Second)
		s.backend.Close()
		waitOther(2 * time.Second)
		s.logStats()
		return
	}
	if first == errPeerBye {
		s.logf("session ended: client closed")
		s.backend.Close()
		s.closeLinkOrStream()
		waitOther(2 * time.Second)
		s.logStats()
		return
	}

	s.logf("session ended: %v", first)

	// Unblock the other direction and wait briefly for it to finish.
	s.closeLinkOrStream()
	s.backend.Close()
	waitOther(2 * time.Second)
	s.logStats()
}

// wireReader counts the raw bytes read from the Minecraft server, i.e. the
// vanilla-compressed TCP bytes, so the log can compare tunnel bytes against
// what a direct vanilla connection would have carried on the wire.
type wireReader struct {
	r io.Reader
	n *atomic.Int64
}

func (w *wireReader) Read(p []byte) (int, error) {
	n, err := w.r.Read(p)
	if n > 0 {
		w.n.Add(int64(n))
	}
	return n, err
}

func (s *serverSession) downlink(writer *RecordWriter, bw *batchWriter) error {
	// Buffer reads so we can tell whether another packet is already queued in
	// the backend socket; bytes are counted when consumed, not when prefetched.
	buffered := bufio.NewReaderSize(s.backend, 64<<10)
	backend := &wireReader{r: buffered, n: &s.backendWire}
	writeRaw := func(payload []byte) error {
		if bw != nil {
			return bw.addRaw(payload)
		}
		return writer.WriteRecord(BuildRawPacket(payload))
	}
	writeRef := func(h Hash) error {
		if bw != nil {
			return bw.addRef(h)
		}
		return writer.WriteRecord(BuildRef(h))
	}
	flush := func() error {
		if bw != nil {
			return bw.Flush()
		}
		return nil
	}
	var lastStats time.Time
	for {
		mode := s.framing.Mode()
		payload, err := ReadFrame(backend, mode)
		if err != nil {
			if s.link != nil {
				// Tell the client this is a normal disconnect, not something to
				// wait for a reconnect on.
				if flushErr := flush(); flushErr != nil {
					return flushErr
				}
				if byeErr := writer.WriteRecord([]byte{RecordBye}); byeErr == nil {
					return errBackendBye
				}
			}
			return err
		}
		s.stats.BackendRaw += int64(len(payload))

		// Update the framing state before the packet reaches the client: the
		// client may answer a Set Compression with a compressed frame that the
		// uplink goroutine could otherwise read under the old mode.
		encryptionRequest := s.framing.ObserveClientbound(payload)

		qualifying := s.framing.LoginDone() && len(payload) >= MinCachePacket && len(payload) <= MaxCachePacket
		var h Hash
		if qualifying {
			h = HashPayload(payload)
		}
		if qualifying && s.isKnown(h) {
			if err := writeRef(h); err != nil {
				return err
			}
			s.stats.Refs++
			s.stats.RefBytes += int64(len(payload))
		} else {
			if err := writeRaw(payload); err != nil {
				return err
			}
			s.stats.RawPackets++
			if qualifying {
				s.ring.Add(h, len(payload))
			}
		}
		if s.sendStats && !encryptionRequest && time.Since(lastStats) >= time.Second {
			if err := flush(); err != nil {
				return err
			}
			if err := writer.WriteRecord(BuildServerStats(uint64(s.backendWire.Load()))); err != nil {
				return err
			}
			lastStats = time.Now()
		}
		if bw != nil && buffered.Buffered() == 0 {
			// Nothing else is queued behind this packet: flush now instead of
			// letting an interactive request sit behind the batch timer.
			if err := flush(); err != nil {
				return err
			}
		}
		s.stats.TunnelOut = writer.BytesWritten

		if encryptionRequest {
			if err := flush(); err != nil {
				return err
			}
			return errEncryptionRequest
		}
	}
}

func (s *serverSession) handleServerboundRaw(payload []byte) error {
	s.framing.ObserveServerbound(payload)
	if err := WriteFrame(s.backend, s.framing.Mode(), payload); err != nil {
		return err
	}
	s.stats.ClientRaw += int64(len(payload))
	s.stats.RawPacketsOK++
	return nil
}

func (s *serverSession) uplink(reader *RecordReader) error {
	for {
		plain, err := s.readRecord(reader)
		if err != nil {
			return err
		}
		if len(plain) == 0 {
			return errors.New("ktubeel: empty record")
		}
		switch plain[0] {
		case RecordRawPacket:
			if err := s.handleServerboundRaw(plain[1:]); err != nil {
				return err
			}
		case RecordBatch:
			if !s.batch {
				return errors.New("ktubeel: unexpected batch record")
			}
			if err := DecodeBatch(plain, func(typ byte, body []byte) error {
				switch typ {
				case RecordRawPacket:
					return s.handleServerboundRaw(body)
				case RecordRef:
					return errors.New("ktubeel: client sent a reference record")
				default:
					return fmt.Errorf("ktubeel: invalid batch entry type %d", typ)
				}
			}); err != nil {
				return err
			}
		case RecordRef:
			return errors.New("ktubeel: client sent a reference record")
		case RecordRawSwitch:
			return errRawSwitch
		case RecordBye:
			return errPeerBye
		default:
			return fmt.Errorf("ktubeel: unknown record type %d", plain[0])
		}
	}
}

func (s *serverSession) isKnown(h Hash) bool {
	if _, ok := s.manifest[h]; ok {
		return true
	}
	return s.ring.Has(h)
}

func (s *serverSession) logStats() {
	savedPayload := 0.0
	if s.stats.BackendRaw > 0 {
		savedPayload = 100 * (1 - float64(s.stats.TunnelOut)/float64(s.stats.BackendRaw))
	}
	savedWire := 0.0
	backendWire := s.backendWire.Load()
	if backendWire > 0 {
		savedWire = 100 * (1 - float64(s.stats.TunnelOut)/float64(backendWire))
	}
	resumes := int64(0)
	if s.link != nil {
		resumes = s.link.Resumptions()
	}
	s.logf("stats raw_in=%d client_raw=%d backend_wire=%d tunnel_out=%d refs=%d ref_bytes=%d raw_packets=%d manifest=%d resumes=%d saved_payload=%.1f%% saved_wire=%.1f%% batch=%t",
		s.stats.BackendRaw, s.stats.ClientRaw, backendWire, s.stats.TunnelOut, s.stats.Refs, s.stats.RefBytes,
		s.stats.RawPackets, s.manifestCount, resumes, savedPayload, savedWire, s.batch)
}

// linkStream adapts a ResumableLink to io.ReadWriteCloser for pipeBoth.
type linkStream struct {
	link *ResumableLink
}

func (c *linkStream) Read(p []byte) (int, error)  { return c.link.Read(p) }
func (c *linkStream) Write(p []byte) (int, error) { return c.link.Write(p) }
func (c *linkStream) Close() error                { c.link.CloseNow(); return nil }

// pipeBoth copies bytes verbatim in both directions and returns when either
// side closes.  clientFirst, when non-nil, is replayed ahead of stream bytes in
// the client to backend direction.
func pipeBoth(stream io.ReadWriteCloser, backend net.Conn, clientFirst []byte) {
	var once sync.Once
	closeBoth := func() {
		once.Do(func() {
			stream.Close()
			backend.Close()
		})
	}
	done := make(chan struct{}, 2)
	go func() {
		var r io.Reader = stream
		if len(clientFirst) > 0 {
			r = io.MultiReader(bytes.NewReader(clientFirst), stream)
		}
		_, _ = io.Copy(backend, r)
		closeBoth()
		done <- struct{}{}
	}()
	go func() {
		_, _ = io.Copy(stream, backend)
		closeBoth()
		done <- struct{}{}
	}()
	<-done
	<-done
}
