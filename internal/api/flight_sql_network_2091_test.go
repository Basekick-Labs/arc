//go:build duckdb_arrow

package api

import (
	"context"
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/basekick-labs/arc/internal/testnet"
	"github.com/rs/zerolog"
)

// #2091: Flight SQL binds server.host on the API's network: an IPv4 wildcard
// is IPv4-only ("tcp4"), the unset host the dual-stack wildcard ("tcp"). It
// used "tcp" for every host, so "0.0.0.0" listened on IPv6 too.
func TestFlightSQLBindsOnTheHostNetwork(t *testing.T) {
	for host, want := range map[string]string{"": "tcp", "::": "tcp", "0.0.0.0": "tcp4", "127.0.0.1": "tcp"} {
		r := testnet.Reserve(t)
		_, portStr, _ := net.SplitHostPort(r.Addr())
		port, err := strconv.Atoi(portStr)
		if err != nil {
			t.Fatal(err)
		}
		qh := NewQueryHandler(nil, nil, zerolog.Nop(), 0, 0)
		s, err := NewFlightSQLServer(qh, FlightSQLServerConfig{Host: host, Port: port}, zerolog.Nop())
		if err != nil {
			t.Fatal(err)
		}
		var got string
		s.listenTCP = func(network, address string) (net.Listener, error) {
			got = network
			return r.Listener()
		}
		if err := s.Listen(); err != nil {
			t.Fatalf("host %q: %v", host, err)
		}
		if got != want {
			t.Errorf("host %q: Flight SQL bound on %q, want %q", host, got, want)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = s.Shutdown(ctx)
		cancel()
	}
}
