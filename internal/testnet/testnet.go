// Package testnet holds test addresses without the reserve-close-rebind race
// (#2067, #2071). Reserving a port by listening on 127.0.0.1:0, closing the
// listener and binding the port again later leaves a window in which a
// parallel test can take it ("bind: address already in use"). Imported only
// by tests.
package testnet

import (
	"errors"
	"os"
	"sync"
)

// RefusedAddr is a loopback address nothing listens on: a connection to it is
// refused at once, on Linux and macOS. A bind to port 0 never hands out port 1
// (it is below every ephemeral range), so a parallel test reserving a port
// cannot take it; only a test binding port 1 by name could, and none does.
// (Binding it needs privileges on a host, but not as root or in a container
// that lowers ip_unprivileged_port_start.) Use it where a test means "a peer
// that is down". A closed port from a released :0 listener is not: another
// test can bind it in the meantime.
const RefusedAddr = "127.0.0.1:1"

// Reservation holds a loopback port for a component that will serve on it.
// Until Listener is called nothing listens on the port and no other socket can
// bind it. Then the same socket starts listening, so the port is never
// released between reservation and serving.
//
// An unused reservation is not a refusing address: macOS drops a connection
// to a socket that is bound and not listening, so a dial times out. Use
// RefusedAddr for a peer that is down.
type Reservation struct {
	addr string
	mu   sync.Mutex
	file *os.File // the bound socket; nil once used or released
}

// Addr is the reserved address, "127.0.0.1:<port>".
func (r *Reservation) Addr() string { return r.addr }

var errUsed = errors.New("testnet: reservation already used or released")

func (r *Reservation) release() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.file != nil {
		_ = r.file.Close()
		r.file = nil
	}
}
