package raft

import (
	"errors"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/basekick-labs/arc/internal/testnet"
	"github.com/rs/zerolog"
)

// adoptOnce returns a ListenFunc that hands over r's listener on its first
// call and records it, and plain net.Listen after (#2071).
func adoptOnce(t *testing.T, r *testnet.Reservation, got *net.Listener, calls *int) func(network, address string) (net.Listener, error) {
	var once sync.Once
	return func(network, address string) (net.Listener, error) {
		*calls++
		var ln net.Listener
		var err error
		adopted := false
		once.Do(func() {
			adopted = true
			if address != r.Addr() {
				t.Errorf("ListenFunc asked for %s, reserved %s", address, r.Addr())
			}
			ln, err = r.Listener()
			*got = ln
		})
		if adopted {
			return ln, err
		}
		return net.Listen(network, address)
	}
}

func startFailNode(t *testing.T, r *testnet.Reservation, secret string, listen func(string, string) (net.Listener, error)) *Node {
	t.Helper()
	dataDir := t.TempDir()
	// A directory where the log store's file belongs makes NewBoltStore fail
	// after the transport has bound the port.
	if err := os.Mkdir(filepath.Join(dataDir, "raft-log.db"), 0700); err != nil {
		t.Fatal(err)
	}
	node, err := NewNode(&NodeConfig{
		NodeID:           "start-fail",
		SharedSecret:     secret,
		DataDir:          dataDir,
		BindAddr:         r.Addr(),
		ListenFunc:       listen,
		Bootstrap:        true,
		ElectionTimeout:  500 * time.Millisecond,
		HeartbeatTimeout: 500 * time.Millisecond,
		Logger:           zerolog.Nop(),
	}, NewClusterFSM(zerolog.Nop()))
	if err != nil {
		t.Fatal(err)
	}
	return node
}

// A Start that fails after the transport is up must release the Raft port;
// before, the listener (and, since #1431, the auth layer's accept goroutine)
// stayed alive for the life of the process. Checked on the listener Start
// was given, not by binding the port again (#2071).
func TestNodeStartFailureReleasesRaftPort(t *testing.T) {
	r := testnet.Reserve(t)
	var got net.Listener
	calls := 0
	node := startFailNode(t, r, "test-cluster-secret-32-bytes-long!", adoptOnce(t, r, &got, &calls))
	if err := node.Start(); err == nil {
		node.Stop()
		t.Fatal("Start succeeded with an unopenable log store")
	}
	if calls != 1 || got == nil {
		t.Fatalf("ListenFunc called %d times (listener %v), want once", calls, got)
	}
	// A deadline, so a listener left open fails the test instead of
	// blocking it: the transport's own accept goroutine would be waiting on
	// the same listener.
	tl, ok := got.(*net.TCPListener)
	if !ok {
		t.Fatalf("adopted listener is %T", got)
	}
	_ = tl.SetDeadline(time.Now().Add(time.Second))
	if _, err := tl.Accept(); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("Raft listener still open after a failed Start: Accept = %v", err)
	}
}

// A Start that fails before the transport is built never binds.
func TestNodeStartFailureBeforeTheTransportNeverBinds(t *testing.T) {
	r := testnet.Reserve(t)
	var got net.Listener
	calls := 0
	node := startFailNode(t, r, "", adoptOnce(t, r, &got, &calls)) // no secret: refused before the transport
	if err := node.Start(); err == nil {
		node.Stop()
		t.Fatal("Start succeeded without a shared secret")
	}
	if calls != 0 {
		t.Fatalf("ListenFunc called %d times before the transport", calls)
	}
}
