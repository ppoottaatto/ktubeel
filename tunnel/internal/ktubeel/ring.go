package ktubeel

import (
	"crypto/sha256"
	"fmt"
)

// Hash is the 16 byte content identifier of a clientbound packet payload.
type Hash [16]byte

// HashPayload returns the truncated SHA-256 of a raw packet payload.
func HashPayload(payload []byte) Hash {
	sum := sha256.Sum256(payload)
	var h Hash
	copy(h[:], sum[:16])
	return h
}

func (h Hash) String() string {
	return fmt.Sprintf("%x", h[:])
}

// SessionRing is the deterministic, size-bounded window of RAW packets both
// peers remember for the current session.  The gateway and the client run the
// exact same algorithm over the same ordered sequence of RAW packets, so both
// always agree on which hashes are still eligible for a reference.
type SessionRing struct {
	capacity int
	total    int
	items    []ringItem
	head     int
	counts   map[Hash]int
}

type ringItem struct {
	hash Hash
	size int
}

// NewSessionRing creates a ring holding at most capacity payload bytes.
func NewSessionRing(capacity int) *SessionRing {
	return &SessionRing{capacity: capacity, counts: make(map[Hash]int)}
}

// Add records one RAW packet and evicts the oldest entries until the total
// payload size fits capacity.
func (r *SessionRing) Add(h Hash, size int) {
	if size <= 0 {
		return
	}
	r.items = append(r.items, ringItem{hash: h, size: size})
	r.counts[h]++
	r.total += size
	for r.total > r.capacity && r.head < len(r.items) {
		old := r.items[r.head]
		r.head++
		r.total -= old.size
		r.counts[old.hash]--
		if r.counts[old.hash] <= 0 {
			delete(r.counts, old.hash)
		}
	}
	if r.head > 256 && r.head*2 >= len(r.items) {
		r.items = append([]ringItem(nil), r.items[r.head:]...)
		r.head = 0
	}
}

// Has reports whether h is still in the ring.
func (r *SessionRing) Has(h Hash) bool {
	return r.counts[h] > 0
}

// Size returns the bytes currently held in the ring.
func (r *SessionRing) Size() int { return r.total }
