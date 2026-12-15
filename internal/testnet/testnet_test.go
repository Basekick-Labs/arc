//go:build unix

package testnet

import (
	"errors"
	"net"
	"syscall"
	"testing"
	"time"
)

// While reserved, no other socket can bind the port (net.Listen sets
// SO_REUSEADDR): the window the old listen-close-rebind left open is gone.
func TestReservationExcludesOtherBinds(t *testing.T) {
	r := Reserve(t)
	if ln, err := net.Listen("tcp", r.Addr()); err == nil {
		ln.Close()
		t.Fatalf("%s was bindable while reserved", r.Addr())
	}
}

// Listener serves on the reserved port itself, once; the port is never free
// in between.
func TestReservationListenerServesOnTheSamePort(t *testing.T) {
	r := Reserve(t)
	ln, err := r.Listener()
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	if ln.Addr().String() != r.Addr() {
		t.Fatalf("listener on %s, reserved %s", ln.Addr(), r.Addr())
	}
	go func() {
		if c, err := ln.Accept(); err == nil {
			c.Close()
		}
	}()
	c, err := net.DialTimeout("tcp", r.Addr(), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	c.Close()
	if _, err := r.Listener(); !errors.Is(err, errUsed) {
		t.Fatalf("second Listener: %v, want errUsed", err)
	}
}

// A server restarted on the port after its listener closed, with a
// connection it closed first left in TIME_WAIT, binds again: the adopted
// listener carries SO_REUSEADDR (#2071 validation B2; on Linux the restart
// failed without it).
func TestReservationPortRebindsAfterAServerClosedConnection(t *testing.T) {
	r := Reserve(t)
	ln, err := r.Listener()
	if err != nil {
		t.Fatal(err)
	}
	accepted := make(chan net.Conn, 1)
	go func() {
		if c, err := ln.Accept(); err == nil {
			accepted <- c
		}
	}()
	client, err := net.DialTimeout("tcp", r.Addr(), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	select {
	case c := <-accepted:
		c.Close() // the server side closes first: TIME_WAIT on the server's port
	case <-time.After(5 * time.Second):
		t.Fatal("no connection accepted")
	}
	ln.Close()
	again, err := net.Listen("tcp", r.Addr())
	if err != nil {
		t.Fatalf("restart on %s: %v", r.Addr(), err)
	}
	again.Close()
}

// A reservation the test never used is released when the test ends.
func TestReservationIsReleasedAtCleanup(t *testing.T) {
	var addr string
	t.Run("holder", func(t *testing.T) { addr = Reserve(t).Addr() })
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("%s still held after its test ended: %v", addr, err)
	}
	ln.Close()
}

// RefusedAddr refuses a connection at once.
func TestRefusedAddrRefuses(t *testing.T) {
	start := time.Now()
	_, err := net.DialTimeout("tcp", RefusedAddr, 5*time.Second)
	if !errors.Is(err, syscall.ECONNREFUSED) {
		t.Fatalf("dial %s: %v, want connection refused", RefusedAddr, err)
	}
	if d := time.Since(start); d > time.Second {
		t.Fatalf("refusal took %v", d)
	}
}
