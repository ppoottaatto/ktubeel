package ktubeel

import (
	"bytes"
	"encoding/binary"
	"errors"
	"net"
	"testing"
	"time"
)

func helloBytesFlags(version uint16, flags uint32, manifest []Hash) []byte {
	out := make([]byte, 0, 4+10+16*len(manifest))
	out = append(out, MagicHello...)
	out = binary.BigEndian.AppendUint16(out, version)
	out = binary.BigEndian.AppendUint32(out, flags)
	out = binary.BigEndian.AppendUint32(out, uint32(len(manifest)))
	for _, h := range manifest {
		out = append(out, h[:]...)
	}
	return out
}

func TestBatchEntryRoundTrip(t *testing.T) {
	h := HashPayload([]byte("hello"))
	batch := []byte{RecordBatch}
	batch = AppendBatchEntry(batch, RecordRawPacket, []byte{1, 2, 3})
	batch = AppendBatchEntry(batch, RecordRef, h[:])

	type entry struct {
		typ  byte
		body []byte
	}
	var got []entry
	if err := DecodeBatch(batch, func(typ byte, body []byte) error {
		got = append(got, entry{typ, append([]byte(nil), body...)})
		return nil
	}); err != nil {
		t.Fatalf("DecodeBatch: %v", err)
	}
	if len(got) != 2 || got[0].typ != RecordRawPacket || !bytes.Equal(got[0].body, []byte{1, 2, 3}) {
		t.Fatalf("unexpected entries: %+v", got)
	}
	if got[1].typ != RecordRef || !bytes.Equal(got[1].body, h[:]) {
		t.Fatalf("unexpected ref entry: %+v", got[1])
	}

	for _, bad := range [][]byte{
		{RecordRawPacket},
		{RecordBatch},
		{RecordBatch, RecordRawPacket, 0, 0},
		{RecordBatch, RecordRawPacket, 0, 0, 0, 9, 1},
		{RecordBatch, RecordBye, 0, 0, 0, 0},
	} {
		if err := DecodeBatch(bad, func(byte, []byte) error { return nil }); err == nil {
			t.Fatalf("DecodeBatch(%x) should fail", bad)
		}
	}
	if err := DecodeBatch(batch, func(byte, []byte) error { return errors.New("stop") }); err == nil {
		t.Fatal("callback error should abort decoding")
	}
}

func TestBatchWriterFlushesOnDelayAndThreshold(t *testing.T) {
	var buf bytes.Buffer
	writer := NewRecordWriter(&buf)
	bw := newBatchWriter(writer)
	bw.delay = 20 * time.Millisecond
	defer bw.stop()

	if err := bw.addRaw([]byte{1, 2, 3}); err != nil {
		t.Fatal(err)
	}
	if err := bw.addRef(HashPayload([]byte("payload"))); err != nil {
		t.Fatal(err)
	}
	if buf.Len() != 0 {
		t.Fatalf("batch flushed early: %d bytes", buf.Len())
	}
	deadline := time.Now().Add(2 * time.Second)
	for buf.Len() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if buf.Len() == 0 {
		t.Fatal("batch was not flushed by the timer")
	}
	reader := NewRecordReader(bytes.NewReader(buf.Bytes()))
	plain, err := reader.ReadRecord()
	if err != nil {
		t.Fatalf("ReadRecord: %v", err)
	}
	if plain[0] != RecordBatch {
		t.Fatalf("record type = %d, want RecordBatch", plain[0])
	}
	count := 0
	if err := DecodeBatch(plain, func(byte, []byte) error { count++; return nil }); err != nil {
		t.Fatal(err)
	}
	if count != 2 {
		t.Fatalf("batch entries = %d, want 2", count)
	}

	// A batch that reaches the plaintext limit flushes without waiting.
	var buf2 bytes.Buffer
	bw2 := newBatchWriter(NewRecordWriter(&buf2))
	bw2.delay = time.Hour
	defer bw2.stop()
	body := bytes.Repeat([]byte{0x5A}, 3000)
	for i := 0; i < 6; i++ {
		if err := bw2.addRaw(body); err != nil {
			t.Fatal(err)
		}
	}
	if buf2.Len() == 0 {
		t.Fatal("threshold flush did not happen")
	}
	plain2, err := NewRecordReader(bytes.NewReader(buf2.Bytes())).ReadRecord()
	if err != nil {
		t.Fatalf("ReadRecord: %v", err)
	}
	if plain2[0] != RecordBatch {
		t.Fatalf("record type = %d, want RecordBatch", plain2[0])
	}

	// A single entry larger than a batch goes out as its own record right away.
	var buf3 bytes.Buffer
	bw3 := newBatchWriter(NewRecordWriter(&buf3))
	bw3.delay = time.Hour
	defer bw3.stop()
	big := bytes.Repeat([]byte{0x33}, BatchMaxPlain)
	if err := bw3.addRaw(big); err != nil {
		t.Fatal(err)
	}
	plain3, err := NewRecordReader(bytes.NewReader(buf3.Bytes())).ReadRecord()
	if err != nil {
		t.Fatalf("ReadRecord: %v", err)
	}
	if plain3[0] != RecordRawPacket || !bytes.Equal(plain3[1:], big) {
		t.Fatalf("large entry was not sent as a plain raw packet record (type %d, len %d)", plain3[0], len(plain3))
	}
}

func TestGatewayBatchesSmallClientboundPacketsWhenNegotiated(t *testing.T) {
	clientIf, client := net.Pipe()
	backendGW, backendSrv := net.Pipe()
	done := make(chan struct{})
	go func() {
		ServeStream(clientIf, func() (net.Conn, error) { return backendGW, nil }, func(string, ...any) {})
		close(done)
	}()
	t.Cleanup(func() {
		client.Close()
		backendSrv.Close()
	})

	go func() {
		_, _ = client.Write(helloBytesFlags(ProtocolVersion, FlagBatch, nil))
	}()
	ack := readAck(t, client)
	if ack.status != AckOK || ack.version != ProtocolVersion {
		t.Fatalf("unexpected ack %+v", ack)
	}
	if ack.flags&FlagBatch == 0 {
		t.Fatalf("gateway did not negotiate batching, flags=%d", ack.flags)
	}

	mode := FrameMode{Compression: false}
	first := []byte{0x11, 1, 2, 3}
	second := []byte{0x22, 4, 5, 6, 7}
	// Deliver both frames in one TCP-like burst so they are already buffered
	// when the first one is processed; an isolated frame is sent immediately.
	burst := append(frameBytes(t, mode, first), frameBytes(t, mode, second)...)
	if _, err := backendSrv.Write(burst); err != nil {
		t.Fatalf("write frame burst: %v", err)
	}

	_ = client.SetReadDeadline(time.Now().Add(3 * time.Second))
	reader := NewRecordReader(client)
	plain, err := reader.ReadRecord()
	if err != nil {
		t.Fatalf("ReadRecord: %v", err)
	}
	if plain[0] != RecordBatch {
		t.Fatalf("first record type = %d, want RecordBatch", plain[0])
	}
	var payloads [][]byte
	if err := DecodeBatch(plain, func(typ byte, body []byte) error {
		if typ != RecordRawPacket {
			t.Fatalf("unexpected entry type %d", typ)
		}
		payloads = append(payloads, append([]byte(nil), body...))
		return nil
	}); err != nil {
		t.Fatalf("DecodeBatch: %v", err)
	}
	if len(payloads) != 2 || !bytes.Equal(payloads[0], first) || !bytes.Equal(payloads[1], second) {
		t.Fatalf("batched payloads mismatch: %q", payloads)
	}

	// Closing the backend ends the session without waiting for the batch timer.
	backendSrv.Close()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("gateway session did not end")
	}
}

func TestGatewayReportsVanillaBaselineWhenNegotiated(t *testing.T) {
	clientIf, client := net.Pipe()
	backendGW, backendSrv := net.Pipe()
	done := make(chan struct{})
	go func() {
		ServeStream(clientIf, func() (net.Conn, error) { return backendGW, nil }, func(string, ...any) {})
		close(done)
	}()
	t.Cleanup(func() {
		client.Close()
		backendSrv.Close()
	})

	go func() {
		_, _ = client.Write(helloBytesFlags(ProtocolVersion, FlagBatch|FlagStats, nil))
	}()
	ack := readAck(t, client)
	if ack.flags&FlagStats == 0 {
		t.Fatalf("gateway did not negotiate stats, flags=%d", ack.flags)
	}

	mode := FrameMode{Compression: false}
	payload := []byte{0x33, 1, 2, 3, 4, 5, 6, 7}
	frame := frameBytes(t, mode, payload)
	if _, err := backendSrv.Write(frame); err != nil {
		t.Fatalf("write frame: %v", err)
	}

	_ = client.SetReadDeadline(time.Now().Add(3 * time.Second))
	reader := NewRecordReader(client)
	var got uint64
	found := false
	for !found {
		plain, err := reader.ReadRecord()
		if err != nil {
			t.Fatalf("ReadRecord: %v", err)
		}
		switch plain[0] {
		case RecordServerStats:
			if len(plain) != 9 {
				t.Fatalf("stats record length = %d", len(plain))
			}
			got = binary.BigEndian.Uint64(plain[1:])
			found = true
		case RecordRawPacket, RecordBatch:
			// data record precedes the first stats report
		default:
			t.Fatalf("unexpected record type %d", plain[0])
		}
	}
	if got != uint64(len(frame)) {
		t.Fatalf("reported vanilla baseline = %d, want %d", got, len(frame))
	}
	backendSrv.Close()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("gateway session did not end")
	}
}
