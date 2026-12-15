//go:build duckdb_arrow

package api

import (
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// #2067: the Flight SQL tests reserved a free port, closed it, and let the
// server bind it again in Start; a parallel test could take it in between
// ("bind: address already in use"). They now hand the reservation to the
// server, which serves on it: the port is held from reservation to shutdown.
func TestFlightSQLServesOnTheAdoptedListener(t *testing.T) {
	s := newBridgeTestServer(t, nil)
	reserved := s.prebound
	require.NotNil(t, reserved, "the test helper hands its reservation to the server")
	port := reserved.Addr().(*net.TCPAddr).Port

	// The window the old pattern had: another listener tries the port
	// between reservation and Start. It cannot get it.
	if other, err := net.Listen("tcp", "127.0.0.1:"+strconv.Itoa(port)); err == nil {
		other.Close()
		t.Fatalf("port %d was free between reservation and Start", port)
	}

	startBridgeTestServer(t, s)
	require.Nil(t, s.prebound, "Listen keeps no reference to the listener it adopted")
	// The very listener, not the same port bound again: a Listen that closed
	// the reservation and rebound its port would reopen the race.
	require.Same(t, reserved, s.flightLn.Listener, "the server serves on the reserved listener itself")
	conn, err := net.DialTimeout("tcp", s.flightLn.Addr().String(), 5*time.Second)
	require.NoError(t, err)
	conn.Close()
}
