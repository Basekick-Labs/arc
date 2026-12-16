package api

import (
	"crypto/tls"
	"io"
	"net"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/gofiber/fiber/v2"
	"github.com/rs/zerolog"
)

// #2091: the API binds the dual-stack wildcard by default (Fiber's default
// network, tcp4, bound IPv4 only while the log said dual-stack), an explicit
// IPv4 wildcard stays IPv4-only, and an IPv6 literal binds (tcp4 refused it).

func TestListenNetwork(t *testing.T) {
	for host, want := range map[string]string{
		"":                "tcp",
		"::":              "tcp",
		"0:0:0:0:0:0:0:0": "tcp",
		"0.0.0.0":         "tcp4",
		"::ffff:0.0.0.0":  "tcp4",
		"::FFFF:0.0.0.0":  "tcp4",
		"127.0.0.1":       "tcp",
		"::1":             "tcp",
		"localhost":       "tcp",
		"arc.example":     "tcp",
	} {
		if got := ListenNetwork(host); got != want {
			t.Errorf("ListenNetwork(%q) = %q, want %q", host, got, want)
		}
	}
}

// The network is the canonical host's: brackets are stripped first.
func TestAppConfigNetwork(t *testing.T) {
	for host, want := range map[string]string{"": "tcp", "[::]": "tcp", "0.0.0.0": "tcp4", "[0.0.0.0]": "tcp4", "[::1]": "tcp"} {
		cfg := DefaultServerConfig()
		cfg.Host = host
		if got := appConfig(cfg, zerolog.Nop()).Network; got != want {
			t.Errorf("host %q: Network = %q, want %q", host, got, want)
		}
	}
}

func hasIPv6Loopback() bool {
	ln, err := net.Listen("tcp6", "[::1]:0")
	if err != nil {
		return false
	}
	ln.Close()
	return true
}

// reaches reports whether a GET to host:port is answered by the server whose
// token is want (not merely by something listening on that address).
func reaches(scheme, host string, port int, want string) bool {
	client := &http.Client{Timeout: 3 * time.Second, Transport: &http.Transport{
		TLSClientConfig: &tls.Config{InsecureSkipVerify: true}, //nolint:gosec // test
	}}
	resp, err := client.Get(scheme + "://" + net.JoinHostPort(host, strconv.Itoa(port)) + "/whoami-2091")
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return string(b) == want
}

func TestAPIBindsByHost(t *testing.T) {
	v6 := hasIPv6Loopback()
	for _, tc := range []struct {
		host       string
		v4, v6Want bool
	}{
		{"", true, true},
		{"::", true, true},
		{"0.0.0.0", true, false},
		{"::1", false, true},
	} {
		t.Run("host="+tc.host, func(t *testing.T) {
			if tc.host == "::1" && !v6 {
				t.Skip("no IPv6 loopback")
			}
			cfg := DefaultServerConfig()
			cfg.Host = tc.host
			s := NewServer(cfg, zerolog.Nop())
			token := "arc-2091-" + tc.host
			s.app.Get("/whoami-2091", func(c *fiber.Ctx) error { return c.SendString(token) })
			_, addr := ListenAddr(tc.host, 0)
			ln, err := s.listen(s.app.Config().Network, addr)
			if err != nil {
				t.Fatalf("bind %s on %s: %v", addr, s.app.Config().Network, err)
			}
			go func() { _ = s.app.Listener(ln) }()
			t.Cleanup(func() { _ = s.app.Shutdown() })
			port := ln.Addr().(*net.TCPAddr).Port

			if got := reaches("http", "127.0.0.1", port, token); got != tc.v4 {
				t.Errorf("IPv4 client reached it: %v, want %v", got, tc.v4)
			}
			if v6 {
				if got := reaches("http", "::1", port, token); got != tc.v6Want {
					t.Errorf("IPv6 client reached it: %v, want %v", got, tc.v6Want)
				}
			}
		})
	}
}

// The FIPS build's TLS listener binds on the same network: an explicit
// "0.0.0.0" is IPv4-only there too (it hardcoded "tcp", dual-stack).
func TestHardenedTLSListenerFollowsTheHostNetwork(t *testing.T) {
	if !hasIPv6Loopback() {
		t.Skip("no IPv6 loopback")
	}
	certFile, keyFile := writeSelfSignedCert(t)
	for _, tc := range []struct {
		host   string
		v6Want bool
	}{{"", true}, {"0.0.0.0", false}} {
		cfg := DefaultServerConfig()
		cfg.Host = tc.host
		cfg.TLSEnabled, cfg.TLSCertFile, cfg.TLSKeyFile = true, certFile, keyFile
		s := NewServer(cfg, zerolog.Nop())
		token := "arc-2091-tls-" + tc.host
		s.app.Get("/whoami-2091", func(c *fiber.Ctx) error { return c.SendString(token) })
		_, addr := ListenAddr(tc.host, 0)
		ln, err := s.hardenedTLSListener(addr)
		if err != nil {
			t.Fatal(err)
		}
		go func() { _ = s.app.Listener(ln) }()
		port := ln.Addr().(*net.TCPAddr).Port
		if !reaches("https", "127.0.0.1", port, token) {
			t.Errorf("host %q: IPv4 client not served", tc.host)
		}
		if got := reaches("https", "::1", port, token); got != tc.v6Want {
			t.Errorf("host %q: IPv6 client reached it: %v, want %v", tc.host, got, tc.v6Want)
		}
		_ = s.app.Shutdown()
	}
}
