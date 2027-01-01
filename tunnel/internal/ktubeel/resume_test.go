package ktubeel

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestHistoryBufferRetentionAndRangeRead(t *testing.T) {
	var h histBuffer
	h.limit = 64
	data := make([]byte, 100)
	for i := range data {
		data[i] = byte(i)
	}
	h.append(data[:40])
	h.append(data[40:80])
	if h.oldest != 16 || h.end != 80 {
		t.Fatalf("retention = [%d,%d), want [16,80)", h.oldest, h.end)
	}
	if h.contains(15) || !h.contains(16) || !h.contains(80) {
		t.Fatalf("contains bounds wrong: oldest=%d end=%d", h.oldest, h.end)
	}
	got := h.copyRange(20, 10)
	want := data[20:30]
	if !bytes.Equal(got, want) {
		t.Fatalf("copyRange = %v, want %v", got, want)
	}
	// A single record larger than the limit is retained on its own.
	var big histBuffer
	big.limit = 64
	big.append(data[:40])
	big.append(bytes.Repeat([]byte{0xaa}, 200))
	if big.oldest != 40 || big.contains(39) {
		t.Fatalf("older data should have been dropped after a big record: oldest=%d", big.oldest)
	}
	if got := big.copyRange(40, 8); !bytes.Equal(got, bytes.Repeat([]byte{0xaa}, 8)) {
		t.Fatalf("big record range = %x", got)
	}
}

func encodeHelloResume(manifest []Hash) []byte {
	out := make([]byte, 0, 14+16*len(manifest))
	out = append(out, MagicHello...)
	out = binary.BigEndian.AppendUint16(out, ProtocolVersion)
	out = binary.BigEndian.AppendUint32(out, FlagResume)
	out = binary.BigEndian.AppendUint32(out, uint32(len(manifest)))
	for _, h := range manifest {
		out = append(out, h[:]...)
	}
	return out
}

// TestServeStreamResumesAfterTransportLoss runs a complete gateway session with
// a real TCP listener, drops the client's physical connection mid-session and
// verifies that both directions continue the same logical Minecraft stream
// after the KTUR/KTRA resume exchange.
func TestServeStreamResumesAfterTransportLoss(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	var logMu sync.Mutex
	var logBuf bytes.Buffer
	logf := func(format string, args ...any) {
		logMu.Lock()
		fmt.Fprintf(&logBuf, format+"\n", args...)
		logMu.Unlock()
	}
	hasLog := func(substr string) bool {
		logMu.Lock()
		defer logMu.Unlock()
		return strings.Contains(logBuf.String(), substr)
	}

	gatewayBackend, fakeBackend := net.Pipe()
	var dials atomic.Int32
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go ServeStream(conn, func() (net.Conn, error) {
				if dials.Add(1) == 1 {
					return gatewayBackend, nil
				}
				return nil, errors.New("resume must not dial a second backend")
			}, logf)
		}
	}()

	frameA := []byte{0x10, 1, 2, 3}
	frameB := []byte{0x20, 4, 5, 6, 7, 8}
	frameC := []byte{0x40, 'c', 'l', 'i', 'e', 'n', 't'}
	frameE := []byte{0x30, 9, 9}
	sendB := make(chan struct{})
	gotC := make(chan []byte, 1)
	backendErr := make(chan error, 1)
	go func() {
		defer fakeBackend.Close()
		if err := WriteFrame(fakeBackend, FrameMode{}, frameA); err != nil {
			backendErr <- fmt.Errorf("write A: %w", err)
			return
		}
		<-sendB
		if err := WriteFrame(fakeBackend, FrameMode{}, frameB); err != nil {
			backendErr <- fmt.Errorf("write B: %w", err)
			return
		}
		p, err := ReadFrame(fakeBackend, FrameMode{})
		if err != nil {
			backendErr <- fmt.Errorf("read C: %w", err)
			return
		}
		gotC <- p
		if err := WriteFrame(fakeBackend, FrameMode{}, frameE); err != nil {
			backendErr <- fmt.Errorf("write E: %w", err)
			return
		}
		backendErr <- nil
	}()

	conn1, err := net.DialTimeout("tcp", ln.Addr().String(), 2*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	if _, err := conn1.Write(encodeHelloResume(nil)); err != nil {
		t.Fatalf("write hello: %v", err)
	}
	ack := make([]byte, 27)
	if _, err := io.ReadFull(conn1, ack); err != nil {
		t.Fatalf("read ack: %v", err)
	}
	if string(ack[0:4]) != MagicAck || binary.BigEndian.Uint32(ack[6:10])&FlagResume == 0 {
		t.Fatalf("ack did not grant resume: %q", ack[0:10])
	}
	token := ack[11:27]

	link := NewResumableLink(LinkOptions{
		Server:          false,
		Token:           [16]byte(token),
		Logf:            logf,
		IdleTimeout:     2 * time.Second,
		RecoveryTimeout: 5 * time.Second,
		Open: func(timeout time.Duration) (io.ReadWriteCloser, error) {
			return net.DialTimeout("tcp", ln.Addr().String(), timeout)
		},
	}, conn1)
	defer link.CloseNow()

	writer := NewRecordWriter(link)
	reader := NewRecordReader(link)

	readRecord := func() ([]byte, error) {
		for {
			plain, err := reader.ReadRecord()
			if err == nil {
				link.CommitRead(reader.BytesRead)
				return plain, nil
			}
			if errors.Is(err, ErrLinkInterrupt) {
				if werr := link.WaitRecovered(); werr != nil {
					return nil, werr
				}
				continue
			}
			return nil, err
		}
	}
	readPayload := func() ([]byte, error) {
		plain, err := readRecord()
		if err != nil {
			return nil, err
		}
		if len(plain) == 0 || plain[0] != RecordRawPacket {
			return nil, fmt.Errorf("unexpected record %x", plain)
		}
		return plain[1:], nil
	}

	pA, err := readPayload()
	if err != nil || !bytes.Equal(pA, frameA) {
		t.Fatalf("frame A = %x err=%v", pA, err)
	}

	// Break the physical connection, then let the backend produce more data
	// while the gateway is retrying / waiting for a resume.
	conn1.Close()
	close(sendB)

	pB, err := readPayload()
	if err != nil {
		t.Fatalf("read B after reconnect: %v", err)
	}
	if !bytes.Equal(pB, frameB) {
		t.Fatalf("frame B = %x, want %x", pB, frameB)
	}
	if dials.Load() != 1 {
		t.Fatalf("gateway dialed backend %d times, want 1", dials.Load())
	}
	if link.Resumptions() == 0 {
		t.Fatalf("client link did not report a resumption")
	}

	// Client -> gateway direction after resume.
	if err := writer.WriteRecord(BuildRawPacket(frameC)); err != nil {
		t.Fatalf("write C: %v", err)
	}
	select {
	case pC := <-gotC:
		if !bytes.Equal(pC, frameC) {
			t.Fatalf("backend got %x, want %x", pC, frameC)
		}
	case err := <-backendErr:
		t.Fatalf("backend error: %v", err)
	case <-time.After(3 * time.Second):
		t.Fatalf("backend did not receive frame C")
	}
	pE, err := readPayload()
	if err != nil || !bytes.Equal(pE, frameE) {
		t.Fatalf("frame E = %x err=%v", pE, err)
	}

	// Clean close via RecordBye should end the gateway session promptly and
	// its stats line should report exactly one resume.
	if err := writer.WriteRecord([]byte{RecordBye}); err != nil {
		t.Fatalf("write bye: %v", err)
	}
	link.CloseGraceful(2 * time.Second)
	select {
	case err := <-backendErr:
		if err != nil {
			t.Fatalf("backend error: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("backend did not finish")
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && !hasLog("resumes=1") {
		time.Sleep(20 * time.Millisecond)
	}
	if !hasLog("resumes=1") {
		logMu.Lock()
		s := logBuf.String()
		logMu.Unlock()
		t.Fatalf("gateway stats do not report a resume:\n%s", s)
	}
	if hasLog("peer closed") || hasLog("timeout") {
		// These are informational on some paths; only fail if the session did
		// not end with the expected count above.
	}
}
