//go:build !unix

package testnet

import (
	"net"
	"testing"
)

// Reserve on a platform without the unix socket calls falls back to the old
// listen-then-close reservation: racy, as before (#2071). Arc's tests run on
// Linux.
func Reserve(t testing.TB) *Reservation {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("testnet: listen 127.0.0.1:0: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return &Reservation{addr: addr}
}

// Listener binds the reserved address again.
func (r *Reservation) Listener() (net.Listener, error) {
	return net.Listen("tcp", r.addr)
}
