//go:build unix

package testnet

import (
	"fmt"
	"net"
	"os"
	"strconv"
	"syscall"
	"testing"
)

// Reserve binds a TCP socket to 127.0.0.1:0 without listening on it, and
// holds it until the test ends or Listener is called. The socket does not set
// SO_REUSEADDR. On Linux (CI) no other socket can then bind the port, with or
// without that option, and a bind to port 0 never receives it. On macOS that
// holds for binds to 127.0.0.1, which is what Arc's tests use; a wildcard
// bind (":0", "0.0.0.0:<port>") can still land on the port there.
func Reserve(t testing.TB) *Reservation {
	t.Helper()
	syscall.ForkLock.RLock()
	fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM, 0)
	if err == nil {
		syscall.CloseOnExec(fd)
	}
	syscall.ForkLock.RUnlock()
	if err != nil {
		t.Fatalf("testnet: socket: %v", err)
	}
	if err := syscall.Bind(fd, &syscall.SockaddrInet4{Addr: [4]byte{127, 0, 0, 1}}); err != nil {
		_ = syscall.Close(fd)
		t.Fatalf("testnet: bind 127.0.0.1:0: %v", err)
	}
	sa, err := syscall.Getsockname(fd)
	if err != nil {
		_ = syscall.Close(fd)
		t.Fatalf("testnet: getsockname: %v", err)
	}
	in4, ok := sa.(*syscall.SockaddrInet4)
	if !ok {
		_ = syscall.Close(fd)
		t.Fatalf("testnet: getsockname returned %T", sa)
	}
	r := &Reservation{
		addr: net.JoinHostPort("127.0.0.1", strconv.Itoa(in4.Port)),
		file: os.NewFile(uintptr(fd), "testnet-reservation"),
	}
	t.Cleanup(r.release)
	return r
}

// Listener starts listening on the reserved socket and returns it; the
// caller owns it from then on. It can be called once.
//
// SO_REUSEADDR is set after listen(2), never before: accepted connections
// inherit it, and without it a server restarted on this port after the
// listener closes gets EADDRINUSE on Linux from the old connections'
// TIME_WAIT. Once the socket listens it already excludes other binds, so
// setting it then opens no window.
func (r *Reservation) Listener() (net.Listener, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.file == nil {
		return nil, errUsed
	}
	f := r.file
	r.file = nil
	defer f.Close()
	raw, err := f.SyscallConn()
	if err != nil {
		return nil, err
	}
	var opErr error
	if err := raw.Control(func(fd uintptr) {
		if opErr = syscall.Listen(int(fd), syscall.SOMAXCONN); opErr != nil {
			opErr = fmt.Errorf("listen %s: %w", r.addr, opErr)
			return
		}
		if opErr = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_REUSEADDR, 1); opErr != nil {
			opErr = fmt.Errorf("SO_REUSEADDR on %s: %w", r.addr, opErr)
		}
	}); err != nil {
		return nil, err
	}
	if opErr != nil {
		return nil, opErr
	}
	return net.FileListener(f)
}
