// Package ktubeel implements the gateway side of the Ktubeel protocol.
//
// Ktubeel sits in front of a vanilla Minecraft server and re-encodes the
// vanilla packet stream for clients that run the Ktubeel mod.  It never
// changes game semantics: it only understands the outer Minecraft framing
// (length prefix, optional per-packet zlib, login packet ids) and the packets
// themselves are forwarded verbatim, either compressed across packet
// boundaries with a shared dictionary or replaced by a compact reference when
// the client already has the exact same packet cached.
//
// The StreamCodec layer is deliberately version agnostic: the only packet ids
// it interprets are the three login-state packets below, which have kept the
// same ids across every Java Edition version since 1.7.
package ktubeel

import (
	"bytes"
	"compress/zlib"
	"errors"
	"fmt"
	"io"
	"sync"
)

const (
	// MaxFrameSize bounds one vanilla frame payload (generous; 1.20.5+
	// allows packets over 2 MiB).
	MaxFrameSize = 16 << 20
	// maxVarIntBytes is the longest valid Minecraft VarInt encoding.
	maxVarIntBytes = 5
)

// Clientbound login-state packet ids.  Only these are ever inspected.
const (
	loginEncryptionRequest = 0x01
	loginSuccess           = 0x02
	loginSetCompression    = 0x03
)

// ErrBadVarInt reports a malformed or overlong VarInt.
var ErrBadVarInt = errors.New("ktubeel: malformed VarInt")

// ReadVarInt reads one Minecraft VarInt from r.  It never reads past the
// bytes that belong to the value, so the same reader can be handed to raw
// byte copying afterwards.
func ReadVarInt(r io.Reader) (int32, error) {
	var result uint32
	var shift uint
	var one [1]byte
	for i := 0; i < maxVarIntBytes; i++ {
		if _, err := io.ReadFull(r, one[:]); err != nil {
			return 0, err
		}
		b := one[0]
		result |= uint32(b&0x7f) << shift
		if b&0x80 == 0 {
			return int32(result), nil
		}
		shift += 7
	}
	return 0, ErrBadVarInt
}

// AppendVarInt appends the Minecraft VarInt encoding of v to dst.
func AppendVarInt(dst []byte, v int32) []byte {
	u := uint32(v)
	for {
		if u&^0x7f == 0 {
			return append(dst, byte(u))
		}
		dst = append(dst, byte(u&0x7f|0x80))
		u >>= 7
	}
}

// VarIntSize returns the encoded size of v.
func VarIntSize(v int32) int {
	u := uint32(v)
	n := 1
	for u >= 0x80 {
		u >>= 7
		n++
	}
	return n
}

// FrameMode is the vanilla framing mode in effect for one direction.
type FrameMode struct {
	Compression bool
	Threshold   int
}

// FramingState tracks the login-phase facts that decide how the vanilla
// stream is framed.  It is updated from the clientbound packet stream and read
// by both directions.
type FramingState struct {
	mu                  sync.Mutex
	loginPhase          bool
	compression         bool
	threshold           int
	encryptionRequested bool
	handshakeSeen       bool
	statusState         bool
}

// NewFramingState returns the state of a fresh connection: login phase,
// no compression, nothing negotiated yet.
func NewFramingState() *FramingState {
	return &FramingState{loginPhase: true, threshold: -1}
}

// Mode returns the framing mode for the next frame.
func (s *FramingState) Mode() FrameMode {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.compression {
		return FrameMode{}
	}
	return FrameMode{Compression: true, Threshold: s.threshold}
}

// EncryptionRequested reports whether an Encryption Request was observed.
func (s *FramingState) EncryptionRequested() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.encryptionRequested
}

// LoginDone reports whether Login Success has been observed.  Caching is only
// allowed after that point: login-phase packets carry credentials and key
// exchange material and must never be replayed from a cache.
func (s *FramingState) LoginDone() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return !s.loginPhase
}

// ObserveServerbound inspects one decompressed serverbound packet.  Only the
// first packet (Handshake) matters: its next-state field tells a server-list
// status ping (1) apart from a real login (2) or transfer (3).  Without it a
// status Pong, which also has packet id 0x01, would look exactly like a login
// Encryption Request.
func (s *FramingState) ObserveServerbound(payload []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.handshakeSeen || len(payload) == 0 {
		return
	}
	s.handshakeSeen = true
	br := bytes.NewReader(payload)
	id, err := ReadVarInt(br)
	if err != nil || id != 0 {
		return
	}
	if _, err := ReadVarInt(br); err != nil { // protocol version
		return
	}
	addrLen, err := ReadVarInt(br)
	if err != nil || addrLen < 0 || addrLen > 4*255 {
		return
	}
	if _, err := io.CopyN(io.Discard, br, int64(addrLen)); err != nil { // server address
		return
	}
	var port [2]byte
	if _, err := io.ReadFull(br, port[:]); err != nil {
		return
	}
	next, err := ReadVarInt(br)
	if err != nil {
		return
	}
	if next == 1 {
		s.statusState = true
	}
}

// ObserveClientbound inspects one decompressed clientbound packet payload and
// updates the framing state.  It returns true when this payload is an
// Encryption Request, which means the connection switches to opaque bytes
// right after the client's Encryption Response.
func (s *FramingState) ObserveClientbound(payload []byte) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(payload) == 0 || !s.loginPhase || s.statusState {
		return false
	}
	br := bytes.NewReader(payload)
	id, err := ReadVarInt(br)
	if err != nil {
		return false
	}
	switch id {
	case loginEncryptionRequest:
		s.encryptionRequested = true
		return true
	case loginSuccess:
		s.loginPhase = false
	case loginSetCompression:
		threshold, err := ReadVarInt(br)
		if err != nil {
			return false
		}
		if threshold >= 0 {
			s.compression = true
			s.threshold = int(threshold)
		} else {
			s.compression = false
			s.threshold = -1
		}
	}
	return false
}

// ReadFrame reads one vanilla Minecraft frame (length VarInt, optional
// compression) from r.  It reads exactly the bytes of that frame.
func ReadFrame(r io.Reader, mode FrameMode) ([]byte, error) {
	length, err := ReadVarInt(r)
	if err != nil {
		return nil, err
	}
	if length < 0 || int(length) > MaxFrameSize {
		return nil, fmt.Errorf("ktubeel: invalid frame length %d", length)
	}
	body := make([]byte, int(length))
	if _, err := io.ReadFull(r, body); err != nil {
		return nil, err
	}
	if !mode.Compression {
		return body, nil
	}
	br := bytes.NewReader(body)
	dataLen, err := ReadVarInt(br)
	if err != nil {
		return nil, err
	}
	if dataLen < 0 || int(dataLen) > MaxFrameSize {
		return nil, fmt.Errorf("ktubeel: invalid uncompressed length %d", dataLen)
	}
	rest := body[len(body)-br.Len():]
	if dataLen == 0 {
		if len(rest) == 0 {
			return nil, errors.New("ktubeel: empty uncompressed frame")
		}
		return rest, nil
	}
	zr, err := zlib.NewReader(bytes.NewReader(rest))
	if err != nil {
		return nil, err
	}
	payload, err := io.ReadAll(io.LimitReader(zr, int64(dataLen)+1))
	closeErr := zr.Close()
	if err != nil {
		return nil, err
	}
	if closeErr != nil {
		return nil, closeErr
	}
	if len(payload) != int(dataLen) {
		return nil, fmt.Errorf("ktubeel: uncompressed length %d does not match header %d", len(payload), dataLen)
	}
	return payload, nil
}

// WriteFrame writes one vanilla Minecraft frame to w.
func WriteFrame(w io.Writer, mode FrameMode, payload []byte) error {
	out := make([]byte, 0, len(payload)+10)
	if !mode.Compression {
		out = AppendVarInt(out, int32(len(payload)))
		out = append(out, payload...)
		_, err := w.Write(out)
		return err
	}
	threshold := mode.Threshold
	if threshold < 0 {
		threshold = 0
	}
	if len(payload) >= threshold {
		var compressed bytes.Buffer
		zw, err := zlib.NewWriterLevel(&compressed, zlib.DefaultCompression)
		if err != nil {
			return err
		}
		if _, err := zw.Write(payload); err != nil {
			return err
		}
		if err := zw.Close(); err != nil {
			return err
		}
		bodyLen := VarIntSize(int32(len(payload))) + compressed.Len()
		out = AppendVarInt(out, int32(bodyLen))
		out = AppendVarInt(out, int32(len(payload)))
		out = append(out, compressed.Bytes()...)
	} else {
		bodyLen := 1 + len(payload) // VarInt(0) is one byte
		out = AppendVarInt(out, int32(bodyLen))
		out = append(out, 0)
		out = append(out, payload...)
	}
	_, err := w.Write(out)
	return err
}
