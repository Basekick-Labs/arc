package main

import (
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/basekick-labs/arc/internal/shutdown"
	"github.com/basekick-labs/arc/internal/testnet"
	"github.com/rs/zerolog"
)

// swapDebugPprofListen replaces debugPprofListen for the test. Safe because
// these tests set environment variables and so never run in parallel.
func swapDebugPprofListen(t *testing.T, fn func(network, address string) (net.Listener, error)) {
	t.Helper()
	orig := debugPprofListen
	debugPprofListen = fn
	t.Cleanup(func() { debugPprofListen = orig })
}

// TestStartDebugPprofIfEnabled_NoopWhenDisabled asserts the security
// invariant: when ARC_DEBUG_PPROF is unset (or evaluates to false), the
// helper opens no listener, registers no shutdown hook, and an attacker
// cannot reach pprof in principle.
func TestStartDebugPprofIfEnabled_NoopWhenDisabled(t *testing.T) {
	t.Setenv(debugPprofEnvVar, "")
	t.Setenv(debugPprofAddrEnvVar, "127.0.0.1:6060")
	// Nothing must bind: the listen seam records any attempt. (A dial to a
	// released free port proved nothing once a parallel test could bind it,
	// #2071.)
	binds := 0
	swapDebugPprofListen(t, func(network, address string) (net.Listener, error) {
		binds++
		return nil, errors.New("pprof must not bind while disabled")
	})

	coord := shutdown.New(5*time.Second, zerolog.Nop())
	startDebugPprofIfEnabled(coord, zerolog.Nop())

	if binds != 0 {
		t.Errorf("pprof tried to bind %d time(s) with ARC_DEBUG_PPROF unset; it must be a true no-op when disabled", binds)
	}
}

// TestStartDebugPprofIfEnabled_BindsAndServes asserts that with the env
// var set, pprof comes up on the configured address, /debug/pprof/ is
// reachable, and a non-pprof path on the same listener 404s (the helper
// uses a private *http.ServeMux, so it must not respond to arbitrary
// URLs).
func TestStartDebugPprofIfEnabled_BindsAndServes(t *testing.T) {
	// Held from here to serving: not a released free port bound again (#2071).
	r := testnet.Reserve(t)
	addr := r.Addr()
	t.Setenv(debugPprofEnvVar, "1")
	t.Setenv(debugPprofAddrEnvVar, addr)
	swapDebugPprofListen(t, func(network, address string) (net.Listener, error) {
		if address != addr {
			t.Errorf("pprof bound %s, configured %s", address, addr)
		}
		return r.Listener()
	})

	coord := shutdown.New(5*time.Second, zerolog.Nop())
	startDebugPprofIfEnabled(coord, zerolog.Nop())

	// Wait until the listener is actually accepting. The goroutine inside
	// startDebugPprofIfEnabled is async; without this poll the test is
	// flaky on a busy CI host.
	client := &http.Client{Timeout: 2 * time.Second}
	url := "http://" + addr + "/debug/pprof/"
	deadline := time.Now().Add(2 * time.Second)
	var resp *http.Response
	var err error
	for time.Now().Before(deadline) {
		resp, err = client.Get(url)
		if err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("pprof listener never came up at %s: %v", addr, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("/debug/pprof/ on %s: expected 200, got %d", addr, resp.StatusCode)
	}
	body, _ := io.ReadAll(resp.Body)
	// The pprof index page lists the available profiles by name. If we
	// got something else, the wrong handler is registered.
	if !strings.Contains(string(body), "Profile Descriptions") && !strings.Contains(string(body), "pprof") {
		t.Errorf("/debug/pprof/ body does not look like the pprof index page: %q", string(body[:min(200, len(body))]))
	}

	// The four non-runtime-profile endpoints (cmdline, profile, symbol,
	// trace) MUST be reachable. These do NOT live in the runtime/pprof
	// Lookup table, so pprof.Index alone would return 404 "Unknown
	// profile" for them — they need explicit HandleFunc registrations
	// next to pprof.Index. This sub-test prevents a future "simplification"
	// that drops the explicit registrations (e.g. PR #443 review G3
	// suggested it; empirically refuted).
	//
	// Skip /debug/pprof/profile and /debug/pprof/trace because those
	// actively capture data over seconds; the test would either take
	// 30+s or have to fight the seconds query param. Cmdline and symbol
	// are O(1) and prove the registrations work.
	for _, p := range []string{"/debug/pprof/cmdline", "/debug/pprof/symbol"} {
		r, err := client.Get("http://" + addr + p)
		if err != nil {
			t.Errorf("GET %s on pprof listener: %v", p, err)
			continue
		}
		_ = r.Body.Close()
		if r.StatusCode == http.StatusNotFound {
			t.Errorf("GET %s on pprof listener: 404 — pprof.Index alone does not cover this endpoint; explicit HandleFunc(%q, ...) registration is required", p, p)
		}
	}

	// Non-pprof path must NOT be served by this listener: we registered a
	// fresh *http.ServeMux, not the default mux. A request for
	// "/something-else" must 404, proving we did not leak handlers onto
	// http.DefaultServeMux.
	resp2, err := client.Get("http://" + addr + "/")
	if err != nil {
		t.Fatalf("GET / on pprof listener: %v", err)
	}
	defer resp2.Body.Close()
	if resp2.StatusCode != http.StatusNotFound {
		t.Errorf("GET / on pprof listener: expected 404 (fresh ServeMux must not serve arbitrary paths), got %d", resp2.StatusCode)
	}

	// Graceful shutdown closes the listener and the goroutine exits. The
	// coordinator carries its own timeout (set at New) so Shutdown takes
	// no args.
	if err := coord.Shutdown(); err != nil {
		t.Errorf("pprof listener shutdown returned error: %v", err)
	}

	// After shutdown, the same port should no longer accept connections.
	c, err := net.DialTimeout("tcp", addr, 200*time.Millisecond)
	if err == nil {
		_ = c.Close()
		t.Errorf("pprof listener at %s still accepts connections after shutdown", addr)
	}
}

// TestIsTruthy pins the env-var truthiness contract. The matcher is
// case-insensitive across the canonical forms (1/true/yes/on); anything
// else — including numeric-other-than-1 — is false.
func TestIsTruthy(t *testing.T) {
	t.Parallel()
	truthy := []string{
		"1", "true", "TRUE", "True", "tRuE",
		"yes", "YES", "Yes",
		"on", "ON", "On",
	}
	falsy := []string{
		"", "0", "false", "no", "off",
		"FALSE", "No", "Off",
		"anything-else", "2", "enabled", "y", "t",
	}
	for _, s := range truthy {
		if !isTruthy(s) {
			t.Errorf("isTruthy(%q) = false, want true", s)
		}
	}
	for _, s := range falsy {
		if isTruthy(s) {
			t.Errorf("isTruthy(%q) = true, want false", s)
		}
	}
}

// TestIsLoopbackBindAddr pins the loopback-detection contract. Drives the
// debugPprofAllowNonLoopbackEnvVar fail-closed branch in
// startDebugPprofIfEnabled.
func TestIsLoopbackBindAddr(t *testing.T) {
	t.Parallel()
	loopback := []string{
		"127.0.0.1:6060",
		"localhost:6060",
		"[::1]:6060",
		"127.0.0.5:6060",
	}
	nonLoopback := []string{
		":6060",            // wildcard
		"0.0.0.0:6060",     // v4 wildcard
		"[::]:6060",        // v6 wildcard
		"192.168.1.5:6060", // LAN
		"10.0.0.1:6060",    // RFC 1918
		"example.com:6060", // unresolved hostname — fail-closed
		"not-a-valid-addr", // SplitHostPort fails — fail-closed
	}
	for _, s := range loopback {
		if !isLoopbackBindAddr(s) {
			t.Errorf("isLoopbackBindAddr(%q) = false, want true", s)
		}
	}
	for _, s := range nonLoopback {
		if isLoopbackBindAddr(s) {
			t.Errorf("isLoopbackBindAddr(%q) = true, want false", s)
		}
	}
}
