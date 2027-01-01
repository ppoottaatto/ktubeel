package ktubeel

import (
	"bytes"
	"compress/flate"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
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

// WriteRecord compresses one plaintext (type byte + body) with the current
// history as preset dictionary and writes it to the stream.
func (rw *RecordWriter) WriteRecord(plain []byte) error {
	if len(plain) == 0 || len(plain) > MaxRecordPlain {
		return fmt.Errorf("ktubeel: invalid record plaintext size %d", len(plain))
	}
	var compressed bytes.Buffer
	fw, err := flate.NewWriterDict(&compressed, flate.DefaultCompression, rw.hist)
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
