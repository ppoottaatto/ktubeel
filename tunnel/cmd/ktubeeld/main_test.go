package main

import (
	"bytes"
	"io"
	"log"
	"net"
	"testing"
	"time"
)

// TestServeTCPRawPassthrough verifies that a TCP client whose first bytes are
// not the Ktubeel hello still receives plain byte-for-byte forwarding to the
// Minecraft server, just like the old TCP forwarder did.
func TestServeTCPRawPassthrough(t *testing.T) {
	backend, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen backend: %v", err)
	}
	defer backend.Close()
	go func() {
		conn, err := backend.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		_, _ = io.Copy(conn, conn)
	}()

	front, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen front: %v", err)
	}
	defer front.Close()
	logger := log.New(io.Discard, "", 0)
	go serveTCP(front, backend.Addr().String(), logger)

	conn, err := net.DialTimeout("tcp", front.Addr().String(), 2*time.Second)
	if err != nil {
		t.Fatalf("dial front: %v", err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))

	// First four bytes must not be "KTUB"; vanilla Minecraft handshakes start
	// with a length VarInt, so this is the ordinary legacy TCP client case.
	want := []byte{0x10, 0x00, 0x7a, 0x06, 'h', 'e', 'l', 'l', 'o'}
	if _, err := conn.Write(want); err != nil {
		t.Fatalf("write: %v", err)
	}
	got := make([]byte, len(want))
	if _, err := io.ReadFull(conn, got); err != nil {
		t.Fatalf("read echo: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("echo = %x, want %x", got, want)
	}
}
