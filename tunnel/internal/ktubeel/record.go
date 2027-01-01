package ktubeel

import (
	"bytes"
	"compress/flate"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"sync"
)

// Record types carried inside the compressed record layer.
const (
	// RecordRawPacket carries one raw Minecraft packet payload (id + data).
	RecordRawPacket byte = 0x01
	// RecordRef carries a 16 byte content hash of a clientbound packet the
	// client already has cached.
	RecordRef byte = 0x02
	// RecordRawSwitch tells the peer that the rest of the stream is opaque
	// bytes (used after an Encryption Request / Encryption Response exchange).
	RecordRawSwitch byte = 0x03
	// RecordBye marks a clean end of a resumable session so the peer closes
	// instead of waiting for a reconnect.
	RecordBye byte = 0x04
	// RecordBatch carries several raw packet / reference entries in one
	// compressed record (only after FlagBatch was negotiated).
	RecordBatch byte = 0x05
	// RecordServerStats carries the gateway's cumulative vanilla wire bytes
	// read from the Minecraft server for this session (only after FlagStats).
	RecordServerStats byte = 0x06
)

const (
	// HistorySize is the size of the shared compression dictionary, kept as
	// the last bytes of plaintext seen on that direction.
	HistorySize = 32768
	// MaxRecordPlain bounds one record plaintext.
	MaxRecordPlain = 16 << 20
)

// both sides of the record layer simply run the same arithmetic: raw DEFLATE
// with a preset dictionary equal to the last HistorySize plaintext bytes.

func appendHistory(hist, plain []byte) []byte {
	if len(plain) >= HistorySize {
		out := make([]byte, HistorySize)
		copy(out, plain[len(plain)-HistorySize:])
		return out
	}
	total := len(hist) + len(plain)
	if total > HistorySize {
		drop := total - HistorySize
		hist = append(hist, plain...)
		out := make([]byte, HistorySize)
		copy(out, hist[drop:])
		return out
	}
	if cap(hist) < total {
		grown := make([]byte, len(hist), total+1024)
		copy(grown, hist)
		hist = grown
	}
	return append(hist, plain...)
}

// RecordWriter encodes records onto a byte stream.
type RecordWriter struct {
	w    io.Writer
	hist []byte
	// BytesWritten counts wire bytes (headers included).
	BytesWritten int64
}

// NewRecordWriter creates a writer over w.
func NewRecordWriter(w io.Writer) *RecordWriter {
	return &RecordWriter{w: w}
}

// flateDictOK reports whether this Go toolchain encodes preset-dictionary
// streams correctly.  Go 1.25 and 1.26 have a bug in compress/flate: when the
// first block of a WriterDict stream is stored uncompressed (which happens for
// incompressible records), the dictionary bytes are written out together with
// the block, so the peer inflates history+record instead of the record.  Go
// 1.27 rewrote flate and does not have the bug, and tunnel/go.mod requires it;
// the check below keeps a gateway built with an older toolchain interoperable
// instead of silently corrupting the stream, at the cost of cross-record
// dictionary compression.
var flateDictOK = sync.OnceValue(func() bool {
	dict := []byte{0x01, 0x02, 'p', 'l', 'a', 'y', 'e', 'r', '-', 'n', 'a', 'm', 'e'}
	plain := make([]byte, 2049)
	// xorshift32: deterministic, incompressible test payload.
	x := uint32(2463534242)
	for i := range plain {
		x ^= x << 13
		x ^= x >> 17
		x ^= x << 5
		plain[i] = byte(x)
	}
	var buf bytes.Buffer
	fw, err := flate.NewWriterDict(&buf, flate.DefaultCompression, dict)
	if err != nil {
		return false
	}
	if _, err := fw.Write(plain); err != nil {
		return false
	}
	if err := fw.Close(); err != nil {
		return false
	}
	fr := flate.NewReaderDict(bytes.NewReader(buf.Bytes()), dict)
	got, err := io.ReadAll(fr)
	fr.Close()
	if err != nil {
		return false
	}
	return bytes.Equal(got, plain)
})

// WriteRecord compresses one plaintext (type byte + body) with the current
// history as preset dictionary and writes it to the stream.
func (rw *RecordWriter) WriteRecord(plain []byte) error {
	if len(plain) == 0 || len(plain) > MaxRecordPlain {
		return fmt.Errorf("ktubeel: invalid record plaintext size %d", len(plain))
	}
	var compressed bytes.Buffer
	var fw *flate.Writer
	var err error
	if flateDictOK() {
		fw, err = flate.NewWriterDict(&compressed, flate.DefaultCompression, rw.hist)
	} else {
		// Broken toolchain: emit a standard dictionary-free stream.  The
		// reader still supplies its history to the inflater, which is harmless
		// when the stream never references it.
		fw, err = flate.NewWriter(&compressed, flate.DefaultCompression)
	}
	if err != nil {
		return err
	}
	if _, err := fw.Write(plain); err != nil {
		return err
	}
	if err := fw.Close(); err != nil {
		return err
	}
	out := make([]byte, 8+compressed.Len())
	binary.BigEndian.PutUint32(out[0:4], uint32(len(plain)))
	binary.BigEndian.PutUint32(out[4:8], uint32(compressed.Len()))
	copy(out[8:], compressed.Bytes())
	if _, err := rw.w.Write(out); err != nil {
		return err
	}
	rw.BytesWritten += int64(len(out))
	rw.hist = appendHistory(rw.hist, plain)
	return nil
}

// RecordReader decodes records from a byte stream.
type RecordReader struct {
	r    io.Reader
	hist []byte
	// BytesRead counts wire bytes consumed (headers included).
	BytesRead int64
}

// NewRecordReader creates a reader over r.
func NewRecordReader(r io.Reader) *RecordReader {
	return &RecordReader{r: r}
}

// ReadRecord reads and decompresses one record, returning its plaintext.
func (rr *RecordReader) ReadRecord() ([]byte, error) {
	var header [8]byte
	if _, err := io.ReadFull(rr.r, header[:]); err != nil {
		return nil, err
	}
	plainLen := int(binary.BigEndian.Uint32(header[0:4]))
	compLen := int(binary.BigEndian.Uint32(header[4:8]))
	if plainLen <= 0 || plainLen > MaxRecordPlain {
		return nil, fmt.Errorf("ktubeel: invalid record plaintext length %d", plainLen)
	}
	if compLen <= 0 || compLen > MaxRecordPlain+4096 {
		return nil, fmt.Errorf("ktubeel: invalid record compressed length %d", compLen)
	}
	comp := make([]byte, compLen)
	if _, err := io.ReadFull(rr.r, comp); err != nil {
		return nil, err
	}
	fr := flate.NewReaderDict(bytes.NewReader(comp), rr.hist)
	plain, err := io.ReadAll(io.LimitReader(fr, int64(plainLen)+1))
	closeErr := fr.Close()
	if err != nil {
		return nil, err
	}
	if closeErr != nil {
		return nil, closeErr
	}
	if len(plain) != plainLen {
		return nil, errors.New("ktubeel: record length mismatch")
	}
	rr.BytesRead += int64(len(header) + compLen)
	rr.hist = appendHistory(rr.hist, plain)
	return plain, nil
}

// BuildRawPacket builds a RecordRawPacket plaintext.
func BuildRawPacket(payload []byte) []byte {
	plain := make([]byte, 1+len(payload))
	plain[0] = RecordRawPacket
	copy(plain[1:], payload)
	return plain
}

// BuildRef builds a RecordRef plaintext.
func BuildRef(h Hash) []byte {
	var plain [1 + len(Hash{})]byte
	plain[0] = RecordRef
	copy(plain[1:], h[:])
	return plain[:]
}

// BuildServerStats builds a RecordServerStats plaintext.
func BuildServerStats(vanillaWire uint64) []byte {
	var plain [1 + 8]byte
	plain[0] = RecordServerStats
	binary.BigEndian.PutUint64(plain[1:], vanillaWire)
	return plain[:]
}
