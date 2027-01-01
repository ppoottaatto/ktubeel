package ktubeel

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"io"
	"net"
	"strings"
	"testing"
	"time"
)

func frameBytes(t *testing.T, mode FrameMode, payload []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	if err := WriteFrame(&buf, mode, payload); err != nil {
		t.Fatalf("WriteFrame: %v", err)
	}
	return buf.Bytes()
}

func helloBytes(version uint16, manifest []Hash) []byte {
	out := make([]byte, 0, 4+10+16*len(manifest))
	out = append(out, MagicHello...)
	out = binary.BigEndian.AppendUint16(out, version)
	out = binary.BigEndian.AppendUint32(out, 0)
	out = binary.BigEndian.AppendUint32(out, uint32(len(manifest)))
	for _, h := range manifest {
		out = append(out, h[:]...)
	}
	return out
}

type ackFrame struct {
	version uint16
	flags   uint32
	status  byte
}

func readAck(t *testing.T, r io.Reader) ackFrame {
	t.Helper()
	var buf [11]byte
	if _, err := io.ReadFull(r, buf[:]); err != nil {
		t.Fatalf("read ack: %v", err)
	}
	if string(buf[0:4]) != MagicAck {
		t.Fatalf("ack magic = %q", buf[0:4])
	}
	return ackFrame{
		version: binary.BigEndian.Uint16(buf[4:6]),
		flags:   binary.BigEndian.Uint32(buf[6:10]),
		status:  buf[10],
	}
}

// gatewayFixture wires a Serve instance between a fake client and a fake
// Minecraft server using net.Pipe on both ends.
type gatewayFixture struct {
	client     net.Conn // test side of the tunnel stream
	backendSrv net.Conn // test side of the local minecraft connection
	done       chan struct{}
}

func startGateway(t *testing.T) *gatewayFixture {
	t.Helper()
	backendGW, backendSrv := net.Pipe()
	clientIf, client := net.Pipe() // clientIf goes to Serve, client stays in the test
	done := make(chan struct{})
	go func() {
		Serve(clientIf, backendGW, func(string, ...any) {})
		close(done)
	}()
	f := &gatewayFixture{client: client, backendSrv: backendSrv, done: done}
	t.Cleanup(func() {
		client.Close()
		backendSrv.Close()
	})
	return f
}

func (f *gatewayFixture) expectDone(t *testing.T) {
	t.Helper()
	select {
	case <-f.done:
	case <-time.After(5 * time.Second):
		t.Fatal("Serve did not return")
	}
}

func (f *gatewayFixture) handshake(t *testing.T, manifest []Hash) {
	t.Helper()
	go func() {
		if _, err := f.client.Write(helloBytes(ProtocolVersion, manifest)); err != nil {
			return
		}
	}()
	ack := readAck(t, f.client)
	if ack.status != 0 || ack.version != ProtocolVersion {
		t.Fatalf("unexpected ack %+v", ack)
	}
}

func TestVarIntRoundTrip(t *testing.T) {
	values := []int32{0, 1, 2, 127, 128, 255, 16383, 16384, 2097151, 2097152, 268435455, 268435456, -1, -2147483648}
	for _, v := range values {
		enc := AppendVarInt(nil, v)
		if len(enc) != VarIntSize(v) {
			t.Fatalf("VarIntSize(%d) = %d, encoded length = %d", v, VarIntSize(v), len(enc))
		}
		got, err := ReadVarInt(bytes.NewReader(enc))
		if err != nil {
			t.Fatalf("ReadVarInt(%d): %v", v, err)
		}
		if got != v {
			t.Fatalf("ReadVarInt(%d) = %d", v, got)
		}
	}
	if _, err := ReadVarInt(bytes.NewReader([]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0x01})); err == nil {
		t.Fatal("expected error for overlong VarInt")
	}
}

func TestFramingRoundTrip(t *testing.T) {
	modes := []FrameMode{
		{Compression: false},
		{Compression: true, Threshold: 256},
		{Compression: true, Threshold: 0},
	}
	rnd := make([]byte, 900)
	if _, err := rand.Read(rnd); err != nil {
		t.Fatal(err)
	}
	payloads := [][]byte{
		{0x00},
		bytes.Repeat([]byte("abc"), 40), // 120 bytes, below threshold
		rnd,                             // 900 bytes of random data
		bytes.Repeat([]byte{0x42}, 4096),
	}
	for _, mode := range modes {
		for _, payload := range payloads {
			raw := frameBytes(t, mode, payload)
			got, err := ReadFrame(bytes.NewReader(raw), mode)
			if err != nil {
				t.Fatalf("mode %+v payload %d: %v", mode, len(payload), err)
			}
			if !bytes.Equal(got, payload) {
				t.Fatalf("mode %+v payload %d: roundtrip mismatch", mode, len(payload))
			}
			// Reading must consume exactly one frame.
			r := bytes.NewReader(append(raw, 0x7f))
			if _, err := ReadFrame(r, mode); err != nil {
				t.Fatalf("ReadFrame: %v", err)
			}
			if r.Len() != 1 {
				t.Fatalf("ReadFrame consumed wrong number of bytes, %d left", r.Len())
			}
		}
	}
	// A payload below the threshold must be encoded uncompressed (dataLen 0).
	raw := frameBytes(t, FrameMode{Compression: true, Threshold: 256}, bytes.Repeat([]byte{1}, 100))
	br := bytes.NewReader(raw)
	length, err := ReadVarInt(br)
	if err != nil {
		t.Fatal(err)
	}
	if int(length) != br.Len() {
		t.Fatalf("frame length %d does not match remaining %d", length, br.Len())
	}
	dataLen, err := ReadVarInt(br)
	if err != nil || dataLen != 0 {
		t.Fatalf("expected uncompressed frame with dataLen 0, got %d (%v)", dataLen, err)
	}
}

func TestObserveClientbound(t *testing.T) {
	st := NewFramingState()
	if st.LoginDone() || st.EncryptionRequested() {
		t.Fatal("fresh state must be in login phase")
	}
	if m := st.Mode(); m.Compression {
		t.Fatal("fresh state must not compress")
	}

	setCompression := append(AppendVarInt(nil, loginSetCompression), AppendVarInt(nil, 256)...)
	if st.ObserveClientbound(setCompression) {
		t.Fatal("Set Compression must not report an encryption request")
	}
	if m := st.Mode(); !m.Compression || m.Threshold != 256 {
		t.Fatalf("mode after Set Compression = %+v", m)
	}

	loginSuccess := append(AppendVarInt(nil, loginSuccess), []byte("uuid-name")...)
	if st.ObserveClientbound(loginSuccess) {
		t.Fatal("Login Success must not report an encryption request")
	}
	if !st.LoginDone() {
		t.Fatal("Login Success must end the login phase")
	}

	// After login, packet id 0x01 is no longer an Encryption Request.
	playPacket := append(AppendVarInt(nil, 0x01), []byte("play data")...)
	if st.ObserveClientbound(playPacket) {
		t.Fatal("play-state packet 0x01 must not be treated as Encryption Request")
	}
	if st.EncryptionRequested() {
		t.Fatal("encryption request flag set after login")
	}

	// A fresh connection reports Encryption Request once.
	st2 := NewFramingState()
	encReq := append(AppendVarInt(nil, loginEncryptionRequest), []byte("pubkey-token")...)
	if !st2.ObserveClientbound(encReq) {
		t.Fatal("Encryption Request not detected")
	}
	if !st2.EncryptionRequested() {
		t.Fatal("EncryptionRequested() = false")
	}

	// Server-list status ping: the Handshake next-state (1) marks status
	// state, where packet id 0x01 is Pong and must not trigger encryption.
	st3 := NewFramingState()
	statusHandshake := append(AppendVarInt(nil, 0x00), AppendVarInt(nil, 769)...)
	statusHandshake = append(statusHandshake, AppendVarInt(nil, int32(len("localhost")))...)
	statusHandshake = append(statusHandshake, []byte("localhost")...)
	statusHandshake = append(statusHandshake, 0x00, 0xff)
	statusHandshake = append(statusHandshake, AppendVarInt(nil, 1)...)
	st3.ObserveServerbound(statusHandshake)
	if st3.ObserveClientbound([]byte{0x01, 1, 2, 3, 4, 5, 6, 7, 8}) {
		t.Fatal("status Pong must not be treated as Encryption Request")
	}
	if st3.EncryptionRequested() || st3.LoginDone() {
		t.Fatal("status ping must stay out of login state")
	}

	// The same id 0x01 after a login Handshake (next-state 2) is an
	// Encryption Request.
	st4 := NewFramingState()
	loginHandshake := append(AppendVarInt(nil, 0x00), AppendVarInt(nil, 769)...)
	loginHandshake = append(loginHandshake, AppendVarInt(nil, int32(len("localhost")))...)
	loginHandshake = append(loginHandshake, []byte("localhost")...)
	loginHandshake = append(loginHandshake, 0x00, 0xff)
	loginHandshake = append(loginHandshake, AppendVarInt(nil, 2)...)
	st4.ObserveServerbound(loginHandshake)
	if !st4.ObserveClientbound(encReq) {
		t.Fatal("login-state id 0x01 must be an Encryption Request")
	}
}

func TestServeStatusPing(t *testing.T) {
	// A server-list status ping ends with a Pong (clientbound 0x01). The
	// gateway must keep the optimized session instead of mistaking it for a
	// login Encryption Request and stalling in the raw-switch wait.
	f := startGateway(t)
	f.handshake(t, nil)

	rr := NewRecordReader(f.client)
	rw := NewRecordWriter(f.client)

	handshake := append(AppendVarInt(nil, 0x00), AppendVarInt(nil, 769)...)
	handshake = append(handshake, AppendVarInt(nil, int32(len("127.0.0.1")))...)
	handshake = append(handshake, []byte("127.0.0.1")...)
	handshake = append(handshake, 0x00, 0xff)
	handshake = append(handshake, AppendVarInt(nil, 1)...) // next state: status
	statusRequest := []byte{0x00}

	go func() {
		rw.WriteRecord(BuildRawPacket(handshake))
		rw.WriteRecord(BuildRawPacket(statusRequest))
	}()
	for i, want := range [][]byte{handshake, statusRequest} {
		got, err := ReadFrame(f.backendSrv, FrameMode{})
		if err != nil {
			t.Fatalf("backend frame %d: %v", i, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("backend frame %d mismatch", i)
		}
	}

	statusJSON := bytes.Repeat([]byte(`{"text":"hi"}`), 40)
	statusResponse := append([]byte{0x00}, AppendVarInt(nil, int32(len(statusJSON)))...)
	statusResponse = append(statusResponse, statusJSON...)
	pong := []byte{0x01, 1, 2, 3, 4, 5, 6, 7, 8}
	go func() {
		WriteFrame(f.backendSrv, FrameMode{}, statusResponse)
		WriteFrame(f.backendSrv, FrameMode{}, pong)
		// A later clientbound frame must still arrive: the optimized session
		// is alive after the Pong.
		WriteFrame(f.backendSrv, FrameMode{}, []byte{0x05, 0xaa})
	}()
	wants := [][]byte{statusResponse, pong, {0x05, 0xaa}}
	for i, want := range wants {
		rec, err := rr.ReadRecord()
		if err != nil {
			t.Fatalf("read record %d: %v", i, err)
		}
		if rec[0] != RecordRawPacket || !bytes.Equal(rec[1:], want) {
			t.Fatalf("record %d: type %d len %d", i, rec[0], len(rec))
		}
	}

	f.client.Close()
	f.expectDone(t)
}

func TestRecordRoundTripAndDictionary(t *testing.T) {
	var wire bytes.Buffer
	w := NewRecordWriter(&wire)

	payload := bytes.Repeat([]byte("the quick brown fox jumps over the lazy dog; "), 20)
	records := [][]byte{
		BuildRawPacket(payload),
		BuildRawPacket(payload), // identical to the first: dictionary should shrink it a lot
		BuildRef(HashPayload(payload)),
	}
	for i, plain := range records {
		if err := w.WriteRecord(plain); err != nil {
			t.Fatalf("WriteRecord %d: %v", i, err)
		}
	}
	if w.BytesWritten != int64(wire.Len()) {
		t.Fatalf("BytesWritten = %d, wire = %d", w.BytesWritten, wire.Len())
	}

	// The second record (identical to the first) must compress far better than
	// an unrelated chunk of data of the same size because the history feeds
	// the DEFLATE preset dictionary.
	first := binary.BigEndian.Uint32(wire.Bytes()[4:8])
	if int(first) >= len(records[0]) {
		t.Fatalf("first record did not compress: %d wire bytes for %d plain bytes", first, len(records[0]))
	}

	r := NewRecordReader(bytes.NewReader(wire.Bytes()))
	for i, want := range records {
		got, err := r.ReadRecord()
		if err != nil {
			t.Fatalf("ReadRecord %d: %v", i, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("record %d mismatch", i)
		}
	}
	if r.BytesRead != int64(wire.Len()) {
		t.Fatalf("BytesRead = %d, wire = %d", r.BytesRead, wire.Len())
	}

	// Corrupted stream must fail rather than return partial data.
	bad := append([]byte(nil), wire.Bytes()...)
	bad[8] ^= 0xff
	if _, err := NewRecordReader(bytes.NewReader(bad)).ReadRecord(); err == nil {
		t.Fatal("expected error for corrupted record")
	}
}

func TestFlateDictionarySupport(t *testing.T) {
	// Go 1.25/1.26 compress/flate leaks the preset dictionary into stored
	// blocks of WriterDict streams; tunnel/go.mod requires Go 1.27+.
	if !flateDictOK() {
		t.Fatal("this Go toolchain cannot encode preset-dictionary DEFLATE streams; build with Go 1.27 or newer")
	}
}

func TestRecordIncompressibleWithDictionary(t *testing.T) {
	// A non-empty history followed by an incompressible record is exactly the
	// case that used to desync the reader (see flateDictOK).
	var wire bytes.Buffer
	w := NewRecordWriter(&wire)
	seed := append([]byte{RecordRawPacket}, bytes.Repeat([]byte("seed;"), 100)...)
	big := make([]byte, 2049)
	if _, err := rand.Read(big); err != nil {
		t.Fatal(err)
	}
	big[0] = 0x25
	plain := append([]byte{RecordRawPacket}, big...)
	for i, rec := range [][]byte{seed, plain, plain} {
		if err := w.WriteRecord(rec); err != nil {
			t.Fatalf("WriteRecord %d: %v", i, err)
		}
	}
	r := NewRecordReader(bytes.NewReader(wire.Bytes()))
	for i, want := range [][]byte{seed, plain, plain} {
		got, err := r.ReadRecord()
		if err != nil {
			t.Fatalf("ReadRecord %d: %v", i, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("record %d mismatch: got %d bytes, want %d", i, len(got), len(want))
		}
	}
}

func TestSessionRing(t *testing.T) {
	r := NewSessionRing(1000)
	h1, h2, h3 := HashPayload([]byte("one")), HashPayload([]byte("two")), HashPayload([]byte("three"))
	if r.Size() != 0 || r.Has(h1) {
		t.Fatal("fresh ring must be empty")
	}
	r.Add(h1, 400)
	r.Add(h2, 400)
	if r.Size() != 800 || !r.Has(h1) || !r.Has(h2) {
		t.Fatalf("unexpected ring state: size=%d", r.Size())
	}
	r.Add(h3, 400) // total 1200 > 1000: oldest (h1) is evicted
	if r.Size() != 800 || r.Has(h1) || !r.Has(h2) || !r.Has(h3) {
		t.Fatalf("after eviction: size=%d h1=%v h2=%v h3=%v", r.Size(), r.Has(h1), r.Has(h2), r.Has(h3))
	}
	// A duplicate hash is counted twice: evicting the old entry must not
	// remove the newer one.
	r.Add(h2, 700) // total 1500: evicts old h2 and h3, leaving the new h2
	if r.Size() != 700 || !r.Has(h2) || r.Has(h3) || r.Has(h1) {
		t.Fatalf("after duplicate add: size=%d h1=%v h2=%v h3=%v", r.Size(), r.Has(h1), r.Has(h2), r.Has(h3))
	}
	// Sizes larger than the capacity evict everything, including themselves.
	r.Add(h1, 5000)
	if r.Size() != 0 || r.Has(h1) || r.Has(h2) {
		t.Fatalf("oversized add: size=%d h1=%v h2=%v", r.Size(), r.Has(h1), r.Has(h2))
	}
	// Zero-sized adds are ignored.
	r.Add(h3, 0)
	if r.Size() != 0 || r.Has(h3) {
		t.Fatal("zero-size add must be ignored")
	}
}

func TestServeOptimizedSession(t *testing.T) {
	f := startGateway(t)
	f.handshake(t, nil)

	rr := NewRecordReader(f.client)
	rw := NewRecordWriter(f.client)

	// Clientbound Login Success ends the login phase.
	loginSuccess := append(AppendVarInt(nil, loginSuccess), []byte("player-name")...)
	go func() {
		WriteFrame(f.backendSrv, FrameMode{}, loginSuccess)
	}()
	rec, err := rr.ReadRecord()
	if err != nil {
		t.Fatalf("read login success record: %v", err)
	}
	if rec[0] != RecordRawPacket || !bytes.Equal(rec[1:], loginSuccess) {
		t.Fatalf("unexpected login record type %d, len %d", rec[0], len(rec))
	}

	// A large play packet is sent raw the first time...
	big := make([]byte, 2048)
	if _, err := rand.Read(big); err != nil {
		t.Fatal(err)
	}
	big[0] = 0x25
	bigH := HashPayload(big)

	// ...and as a reference the second time.
	go func() {
		WriteFrame(f.backendSrv, FrameMode{}, big)
		WriteFrame(f.backendSrv, FrameMode{}, big)
	}()
	rec, err = rr.ReadRecord()
	if err != nil {
		t.Fatalf("read raw record: %v", err)
	}
	if rec[0] != RecordRawPacket || !bytes.Equal(rec[1:], big) {
		t.Fatalf("first big packet: type %d len %d", rec[0], len(rec))
	}
	rec, err = rr.ReadRecord()
	if err != nil {
		t.Fatalf("read ref record: %v", err)
	}
	if rec[0] != RecordRef || len(rec) != 1+len(Hash{}) || !bytes.Equal(rec[1:], bigH[:]) {
		t.Fatalf("second big packet: type %d len %d", rec[0], len(rec))
	}

	// Small packets (< MinCachePacket) are never turned into references.
	small := []byte{0x26, 1, 2, 3}
	go func() {
		WriteFrame(f.backendSrv, FrameMode{}, small)
		WriteFrame(f.backendSrv, FrameMode{}, small)
	}()
	for i := 0; i < 2; i++ {
		rec, err = rr.ReadRecord()
		if err != nil {
			t.Fatalf("read small record %d: %v", i, err)
		}
		if rec[0] != RecordRawPacket || !bytes.Equal(rec[1:], small) {
			t.Fatalf("small packet %d: type %d len %d", i, rec[0], len(rec))
		}
	}

	// Serverbound frames travel as raw packet records and reach the backend
	// encoded with the current framing mode.
	serverbound := []byte{0x0b, 0xde, 0xad, 0xbe, 0xef}
	if err := rw.WriteRecord(BuildRawPacket(serverbound)); err != nil {
		t.Fatalf("write serverbound record: %v", err)
	}
	got, err := ReadFrame(f.backendSrv, FrameMode{})
	if err != nil {
		t.Fatalf("backend ReadFrame: %v", err)
	}
	if !bytes.Equal(got, serverbound) {
		t.Fatalf("backend got %x, want %x", got, serverbound)
	}

	f.client.Close()
	f.expectDone(t)
}

func TestServeManifestReference(t *testing.T) {
	// A packet the client offers in its manifest is referenced without ever
	// being sent raw.
	big := make([]byte, 1024)
	if _, err := rand.Read(big); err != nil {
		t.Fatal(err)
	}
	big[0] = 0x10
	h := HashPayload(big)

	f := startGateway(t)
	f.handshake(t, []Hash{h})
	rr := NewRecordReader(f.client)

	loginSuccess := append(AppendVarInt(nil, loginSuccess), []byte("name")...)
	go func() {
		WriteFrame(f.backendSrv, FrameMode{}, loginSuccess)
		WriteFrame(f.backendSrv, FrameMode{}, big)
	}()
	if _, err := rr.ReadRecord(); err != nil {
		t.Fatalf("read login success: %v", err)
	}
	rec, err := rr.ReadRecord()
	if err != nil {
		t.Fatalf("read manifest ref: %v", err)
	}
	if rec[0] != RecordRef || !bytes.Equal(rec[1:], h[:]) {
		t.Fatalf("expected manifest reference, got type %d len %d", rec[0], len(rec))
	}
	// Login-phase packets are not cached and not replaced even if the packet
	// itself is large and identical.
	f2 := startGateway(t)
	f2.handshake(t, nil)
	rr2 := NewRecordReader(f2.client)
	encReq := append(AppendVarInt(nil, loginEncryptionRequest), bytes.Repeat([]byte{7}, 512)...)
	go func() {
		WriteFrame(f2.backendSrv, FrameMode{}, encReq)
	}()
	rec, err = rr2.ReadRecord()
	if err != nil {
		t.Fatalf("read encryption request: %v", err)
	}
	if rec[0] != RecordRawPacket || !bytes.Equal(rec[1:], encReq) {
		t.Fatalf("encryption request must be forwarded raw, got type %d", rec[0])
	}
	f2.client.Close()
	f2.expectDone(t)
}

func TestServeServerboundCompression(t *testing.T) {
	// After Set Compression the serverbound frames the client sends must be
	// forwarded to the backend with the negotiated compressed framing.
	f := startGateway(t)
	f.handshake(t, nil)
	rr := NewRecordReader(f.client)
	rw := NewRecordWriter(f.client)

	setCompression := append(AppendVarInt(nil, loginSetCompression), AppendVarInt(nil, 64)...)
	go func() {
		WriteFrame(f.backendSrv, FrameMode{}, setCompression)
	}()
	if _, err := rr.ReadRecord(); err != nil {
		t.Fatalf("read set compression: %v", err)
	}
	// Give the gateway a moment to publish the framing state before feeding a
	// frame that is decoded under the new mode.
	time.Sleep(50 * time.Millisecond)

	serverbound := append([]byte{0x05}, bytes.Repeat([]byte("hello"), 40)...)
	if err := rw.WriteRecord(BuildRawPacket(serverbound)); err != nil {
		t.Fatalf("write serverbound record: %v", err)
	}
	got, err := ReadFrame(f.backendSrv, FrameMode{Compression: true, Threshold: 64})
	if err != nil {
		t.Fatalf("backend ReadFrame: %v", err)
	}
	if !bytes.Equal(got, serverbound) {
		t.Fatalf("compressed serverbound mismatch")
	}
}

func TestServeEncryptionSwitch(t *testing.T) {
	f := startGateway(t)
	f.handshake(t, nil)
	rr := NewRecordReader(f.client)
	rw := NewRecordWriter(f.client)

	encReq := append(AppendVarInt(nil, loginEncryptionRequest), []byte("server-id-pubkey-verify-token")...)
	go func() {
		WriteFrame(f.backendSrv, FrameMode{}, encReq)
	}()
	rec, err := rr.ReadRecord()
	if err != nil {
		t.Fatalf("read encryption request record: %v", err)
	}
	if rec[0] != RecordRawPacket || !bytes.Equal(rec[1:], encReq) {
		t.Fatalf("encryption request not forwarded raw")
	}

	// Client answers with an Encryption Response frame, then asks for raw.
	encResp := append([]byte{0x01}, bytes.Repeat([]byte{0xAB}, 128)...)
	if err := rw.WriteRecord(BuildRawPacket(encResp)); err != nil {
		t.Fatalf("write encryption response record: %v", err)
	}
	got, err := ReadFrame(f.backendSrv, FrameMode{})
	if err != nil {
		t.Fatalf("backend read encryption response: %v", err)
	}
	if !bytes.Equal(got, encResp) {
		t.Fatalf("encryption response mismatch")
	}
	if err := rw.WriteRecord([]byte{RecordRawSwitch}); err != nil {
		t.Fatalf("write raw switch record: %v", err)
	}

	// From here on both directions are opaque bytes.
	opaqueDown := []byte("OPAQUE-FROM-SERVER\x00\x01\x02")
	done := make(chan error, 1)
	go func() {
		_, err := f.backendSrv.Write(opaqueDown)
		done <- err
	}()
	buf := make([]byte, len(opaqueDown))
	if _, err := io.ReadFull(f.client, buf); err != nil {
		t.Fatalf("read opaque downstream: %v", err)
	}
	if !bytes.Equal(buf, opaqueDown) {
		t.Fatalf("opaque downstream mismatch: %q", buf)
	}
	if err := <-done; err != nil {
		t.Fatalf("backend write: %v", err)
	}

	opaqueUp := []byte("OPAQUE-FROM-CLIENT")
	go func() {
		_, _ = f.client.Write(opaqueUp)
	}()
	buf = make([]byte, len(opaqueUp))
	if _, err := io.ReadFull(f.backendSrv, buf); err != nil {
		t.Fatalf("read opaque upstream: %v", err)
	}
	if !bytes.Equal(buf, opaqueUp) {
		t.Fatalf("opaque upstream mismatch: %q", buf)
	}

	f.client.Close()
	f.expectDone(t)
}

func TestServeLegacyClientPassthrough(t *testing.T) {
	f := startGateway(t)
	// A legacy client sends arbitrary bytes that do not start with the magic.
	msg := []byte("LEGACY-MINECRAFT-HANDSHAKE-STREAM")
	go func() {
		if _, err := f.client.Write(msg); err != nil {
			return
		}
	}()
	buf := make([]byte, len(msg))
	if _, err := io.ReadFull(f.backendSrv, buf); err != nil {
		t.Fatalf("backend read legacy: %v", err)
	}
	if string(buf) != string(msg) {
		t.Fatalf("legacy bytes = %q, want %q", buf, msg)
	}
	reply := []byte("SERVER-REPLY")
	go func() {
		f.backendSrv.Write(reply)
	}()
	buf = make([]byte, len(reply))
	if _, err := io.ReadFull(f.client, buf); err != nil {
		t.Fatalf("client read legacy reply: %v", err)
	}
	if string(buf) != string(reply) {
		t.Fatalf("legacy reply = %q", buf)
	}
	f.client.Close()
	f.expectDone(t)
}

func TestServeRejectsBadHello(t *testing.T) {
	t.Run("version", func(t *testing.T) {
		f := startGateway(t)
		go func() {
			f.client.Write(helloBytes(ProtocolVersion+1, nil))
		}()
		ack := readAck(t, f.client)
		if ack.status != 1 {
			t.Fatalf("status = %d, want 1", ack.status)
		}
		f.expectDone(t)
	})
	t.Run("manifest-too-large", func(t *testing.T) {
		f := startGateway(t)
		out := make([]byte, 0, 14)
		out = append(out, MagicHello...)
		out = binary.BigEndian.AppendUint16(out, ProtocolVersion)
		out = binary.BigEndian.AppendUint32(out, 0)
		out = binary.BigEndian.AppendUint32(out, MaxManifest+1)
		go func() {
			f.client.Write(out)
		}()
		ack := readAck(t, f.client)
		if ack.status != 2 {
			t.Fatalf("status = %d, want 2", ack.status)
		}
		f.expectDone(t)
	})
	t.Run("garbage-hello", func(t *testing.T) {
		f := startGateway(t)
		go func() {
			f.client.Write([]byte("KTUB\x00"))
		}()
		f.client.Close()
		f.expectDone(t)
	})
}

func TestServeReturnsOnBackendClose(t *testing.T) {
	f := startGateway(t)
	f.handshake(t, nil)
	f.backendSrv.Close()
	f.expectDone(t)
}

func TestHelloTimeoutIsBounded(t *testing.T) {
	if !strings.Contains(errHelloTimeout.Error(), "timeout") {
		t.Fatalf("unexpected error text %q", errHelloTimeout.Error())
	}
	if helloTimeout <= 0 || helloTimeout > 30*time.Second {
		t.Fatalf("unreasonable helloTimeout %v", helloTimeout)
	}
}
