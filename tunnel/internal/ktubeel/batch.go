package ktubeel

import (
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"time"
)

const (
	// FlagBatch is the hello/ack capability flag for batched records. It is
	// negotiated independently of FlagResume: peers that do not set it keep
	// receiving one record per packet.
	FlagBatch uint32 = 1 << 1

	// FlagStats is the hello/ack capability flag for periodic
	// RecordServerStats updates (cumulative vanilla wire bytes read from the
	// Minecraft server, used as the download baseline by the overlay).
	FlagStats uint32 = 1 << 2

	// BatchMaxPlain bounds the plaintext of one RecordBatch. Small packets
	// are packed until this size or BatchDelay, whichever comes first.
	BatchMaxPlain = 16 << 10

	// BatchDelay is how long the gateway waits for more small packets before
	// flushing a partially filled batch.
	BatchDelay = 4 * time.Millisecond
)

// AppendBatchEntry appends one entry (type, u32 length, body) to a
// RecordBatch plaintext buffer that starts with the RecordBatch type byte.
func AppendBatchEntry(dst []byte, typ byte, body []byte) []byte {
	dst = append(dst, typ)
	var lenBuf [4]byte
	binary.BigEndian.PutUint32(lenBuf[:], uint32(len(body)))
	dst = append(dst, lenBuf[:]...)
	return append(dst, body...)
}

// DecodeBatch parses a RecordBatch plaintext and calls fn for every entry in
// order. Only raw packet and reference entries may appear in a batch.
func DecodeBatch(plain []byte, fn func(typ byte, body []byte) error) error {
	if len(plain) == 0 || plain[0] != RecordBatch {
		return errors.New("ktubeel: not a batch record")
	}
	rest := plain[1:]
	if len(rest) == 0 {
		return errors.New("ktubeel: empty batch record")
	}
	for len(rest) > 0 {
		if len(rest) < 5 {
			return errors.New("ktubeel: truncated batch entry header")
		}
		typ := rest[0]
		n := int(binary.BigEndian.Uint32(rest[1:5]))
		rest = rest[5:]
		if n < 0 || n > len(rest) {
			return errors.New("ktubeel: invalid batch entry length")
		}
		if typ != RecordRawPacket && typ != RecordRef {
			return fmt.Errorf("ktubeel: invalid batch entry type %d", typ)
		}
		if err := fn(typ, rest[:n]); err != nil {
			return err
		}
		rest = rest[n:]
	}
	return nil
}

// batchWriter groups several small records into one RecordBatch so many
// per-packet record headers and DEFLATE streams collapse into one, and the
// tunnel receives fewer, larger writes. Entries leaving no room in a batch,
// or arriving when a batch is empty and simply large, are written as ordinary
// top-level records.
type batchWriter struct {
	writer   *RecordWriter
	mu       sync.Mutex
	pending  []byte // entries only, without the RecordBatch type byte
	timer    *time.Timer
	delay    time.Duration
	maxPlain int
	err      error
	batches  int64
}

func newBatchWriter(writer *RecordWriter) *batchWriter {
	return &batchWriter{
		writer:   writer,
		delay:    BatchDelay,
		maxPlain: BatchMaxPlain,
	}
}

func (b *batchWriter) addRaw(payload []byte) error {
	return b.add(RecordRawPacket, payload)
}

func (b *batchWriter) addRef(h Hash) error {
	return b.add(RecordRef, h[:])
}

func (b *batchWriter) add(typ byte, body []byte) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.err != nil {
		return b.err
	}
	entrySize := 5 + len(body)
	if 1+entrySize > b.maxPlain {
		// Too large to batch: flush what is pending and send it on its own.
		if err := b.flushLocked(); err != nil {
			return err
		}
		return b.writeSingleLocked(typ, body)
	}
	if len(b.pending) > 0 && 1+len(b.pending)+entrySize > b.maxPlain {
		if err := b.flushLocked(); err != nil {
			return err
		}
	}
	b.pending = AppendBatchEntry(b.pending, typ, body)
	if 1+len(b.pending) >= b.maxPlain {
		return b.flushLocked()
	}
	if b.timer == nil {
		b.timer = time.AfterFunc(b.delay, b.onTimer)
	}
	return nil
}

// Flush writes the pending batch immediately, if any.
func (b *batchWriter) Flush() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.flushLocked()
}

// Batches reports how many batch records have been emitted so far.
func (b *batchWriter) Batches() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.batches
}

func (b *batchWriter) onTimer() {
	b.mu.Lock()
	b.timer = nil
	if b.err == nil {
		b.err = b.flushLocked()
	}
	b.mu.Unlock()
}

func (b *batchWriter) writeSingleLocked(typ byte, body []byte) error {
	plain := make([]byte, 1+len(body))
	plain[0] = typ
	copy(plain[1:], body)
	if err := b.writer.WriteRecord(plain); err != nil {
		b.err = err
		return err
	}
	return nil
}

func (b *batchWriter) flushLocked() error {
	if b.timer != nil {
		b.timer.Stop()
		b.timer = nil
	}
	if b.err != nil {
		return b.err
	}
	if len(b.pending) == 0 {
		return nil
	}
	plain := make([]byte, 1+len(b.pending))
	plain[0] = RecordBatch
	copy(plain[1:], b.pending)
	b.pending = b.pending[:0]
	if err := b.writer.WriteRecord(plain); err != nil {
		b.err = err
		return err
	}
	b.batches++
	return nil
}

// batchDiscarder is used by tests that need to stop a pending timer.
func (b *batchWriter) stop() {
	b.mu.Lock()
	if b.timer != nil {
		b.timer.Stop()
		b.timer = nil
	}
	b.pending = nil
	b.mu.Unlock()
}
