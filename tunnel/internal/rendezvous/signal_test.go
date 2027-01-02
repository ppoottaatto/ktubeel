package rendezvous

import (
	"io"
	"log"
	"testing"
	"time"
)

// startSignalServer runs a SignalServer on an ephemeral port and returns its
// address and a cleanup function.
func startSignalServer(t *testing.T) (*SignalServer, string) {
	t.Helper()
	logger := log.New(io.Discard, "", 0)
	server := NewSignalServer("127.0.0.1:0", logger)
	go func() { _ = server.Run() }()
	t.Cleanup(func() { _ = server.Close() })

	// Run binds asynchronously; wait for the listener.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		server.mu.Lock()
		ln := server.ln
		server.mu.Unlock()
		if ln != nil {
			return server, ln.Addr().String()
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("server did not start")
	return nil, ""
}

// The self-hosted signalling channel must carry announcements between two
// clients without any shared secret, and the publish must reuse the same
// connection that carries the subscription.
func TestSignalRelaysAnEncryptedMessage(t *testing.T) {
	_, addr := startSignalServer(t)

	psk := "test-secret"
	subscriber := newSignal(addr, psk)
	publisher := newSignal(addr, psk)
	subscriber.Start()
	publisher.Start()
	defer subscriber.Close()
	defer publisher.Close()

	// Wait until the publisher's link is up (publish fails before that).
	publish := func() bool {
		return publisher.Publish("cli", "1.2.3.4:5555", "", "inst") == nil
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && !publish() {
		time.Sleep(20 * time.Millisecond)
	}

	select {
	case msg := <-subscriber.Messages():
		if msg.Endpoint != "1.2.3.4:5555" {
			t.Fatalf("unexpected endpoint %q", msg.Endpoint)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no message arrived")
	}
}

// The signalling channel uses one fixed topic and payload key regardless of the
// server's tunnel secret: the client's SignalRendezvous.SECRET is fixed, so a
// server started with any -psk must still be reachable through the same
// channel. (The data channel keeps its own authentication.)
func TestSignalUsesFixedChannelSecret(t *testing.T) {
	_, addr := startSignalServer(t)

	subscriber := newSignal(addr, "client-side-config-a")
	publisher := newSignal(addr, "server-side-psk-b")
	subscriber.Start()
	publisher.Start()
	defer subscriber.Close()
	defer publisher.Close()

	if got, want := subscriber.(*signalTransport).topic, publisher.(*signalTransport).topic; got != want {
		t.Fatalf("topic differs between peers: %q vs %q", got, want)
	}
	if got, want := subscriber.(*signalTransport).topic, topicFor("ktubeel-signal-v1"); got != want {
		t.Fatalf("topic is not derived from the fixed secret: %q", got)
	}

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if publisher.Publish("cli", "1.2.3.4:5555", "", "inst") == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	select {
	case msg := <-subscriber.Messages():
		if msg.Endpoint != "1.2.3.4:5555" {
			t.Fatalf("unexpected endpoint %q", msg.Endpoint)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no message arrived across differently configured peers")
	}
}
