// Command ktubeel-mockmc is a scripted fake Minecraft server used by the
// interop tests. It speaks only the outer vanilla frame format and follows a
// fixed script so both the Go and the Java side can assert on it:
//
//  1. Set Compression (threshold 64), sent uncompressed
//  2. Login Success                     [0x02] "ktubeel-login"
//  3. big packet, repeated -big-repeat times
//  4. small packet, twice
//  5. every serverbound frame is echoed back verbatim as a clientbound frame
//
// The big packet is produced by BigPayload: id byte 0x1f followed by an
// incompressible xorshift32 stream (so the gateway has to take the stored /
// raw deflate path for it, which is the fragile case for preset dictionaries).
package main

import (
	"flag"
	"io"
	"log"
	"net"
	"os"
	"strconv"
	"time"

	"github.com/ppoottaatto/ktubeel/tunnel/internal/ktubeel"
)

const (
	loginSuccessID   = 0x02
	setCompressionID = 0x03
	threshold        = 64
)

// BigPayload returns the deterministic repeated packet both the Java and the
// Go interop tests expect.
func BigPayload(size int) []byte {
	if size < 2 {
		size = 2
	}
	out := make([]byte, size)
	out[0] = 0x1F
	x := uint32(0x9e3779b9)
	for i := 1; i < size; i++ {
		x ^= x << 13
		x ^= x >> 17
		x ^= x << 5
		out[i] = byte(x)
	}
	return out
}

func main() {
	listen := flag.String("listen", "127.0.0.1:26003", "TCP address to listen on")
	bigSize := flag.Int("big", 32768, "payload size of the repeated packet")
	repeats := flag.Int("repeats", 3, "number of times the big packet is sent")
	pauseAfter := flag.Int("pause-after", 0, "pause after sending this many frames (0 disables)")
	pauseMs := flag.Int("pause-ms", 0, "pause length in milliseconds when -pause-after triggers")
	flag.Parse()

	logger := log.New(os.Stdout, "ktubeel-mockmc ", log.LstdFlags|log.Lmicroseconds)
	ln, err := net.Listen("tcp", *listen)
	if err != nil {
		logger.Fatalf("listen %s: %v", *listen, err)
	}
	logger.Printf("listening on %s (big=%d repeats=%d)", ln.Addr(), *bigSize, *repeats)
	for {
		conn, err := ln.Accept()
		if err != nil {
			logger.Fatalf("accept: %v", err)
		}
		go serve(conn, *bigSize, *repeats, *pauseAfter, *pauseMs, logger)
	}
}

func serve(conn net.Conn, bigSize, repeats, pauseAfter, pauseMs int, logger *log.Logger) {
	defer conn.Close()
	if tc, ok := conn.(*net.TCPConn); ok {
		tc.SetNoDelay(true)
	}
	plain := ktubeel.FrameMode{}
	compressed := ktubeel.FrameMode{Compression: true, Threshold: threshold}

	frames := 0
	pause := func() {
		if pauseAfter > 0 && frames == pauseAfter && pauseMs > 0 {
			logger.Printf("pausing after frame %d for %dms", frames, pauseMs)
			time.Sleep(time.Duration(pauseMs) * time.Millisecond)
		}
	}
	setCompression := append(ktubeel.AppendVarInt(nil, setCompressionID), ktubeel.AppendVarInt(nil, threshold)...)
	if err := ktubeel.WriteFrame(conn, plain, setCompression); err != nil {
		logger.Printf("write set compression: %v", err)
		return
	}
	frames++
	pause()
	login := append(ktubeel.AppendVarInt(nil, loginSuccessID), []byte("ktubeel-login")...)
	if err := ktubeel.WriteFrame(conn, compressed, login); err != nil {
		logger.Printf("write login success: %v", err)
		return
	}
	frames++
	pause()
	big := BigPayload(bigSize)
	for i := 0; i < repeats; i++ {
		if err := ktubeel.WriteFrame(conn, compressed, big); err != nil {
			logger.Printf("write big %d: %v", i, err)
			return
		}
		frames++
		pause()
	}
	small := []byte{0x26, 1, 2, 3}
	for i := 0; i < 2; i++ {
		if err := ktubeel.WriteFrame(conn, compressed, small); err != nil {
			logger.Printf("write small %d: %v", i, err)
			return
		}
		frames++
		pause()
	}
	logger.Printf("script sent to %s (login=%s, big=%s)", conn.RemoteAddr(), strconv.Itoa(len(login)), strconv.Itoa(len(big)))

	for {
		payload, err := ktubeel.ReadFrame(conn, compressed)
		if err != nil {
			if err != io.EOF {
				logger.Printf("read serverbound: %v", err)
			}
			return
		}
		if err := ktubeel.WriteFrame(conn, compressed, payload); err != nil {
			logger.Printf("echo: %v", err)
			return
		}
	}
}
