package cluster

import (
	"bytes"
	"crypto/tls"
	"net"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/rs/zerolog"
)

func peerAcceptErr(errno syscall.Errno) error {
	return &net.OpError{Op: "accept", Net: "tcp", Err: os.NewSyscallError("accept4", errno)}
}

// scriptedPeerListener plays its script, then does real accepts on an inner
// loopback listener. A nil entry is one real accept, so a test scripts every
// phase before the loop starts.
type scriptedPeerListener struct {
	net.Listener
	mu   sync.Mutex
	errs []error
}

func (l *scriptedPeerListener) Accept() (net.Conn, error) {
	l.mu.Lock()
	if len(l.errs) > 0 {
		err := l.errs[0]
		l.errs = l.errs[1:]
		l.mu.Unlock()
		if err == nil {
			return l.Listener.Accept()
		}
		return nil, err
	}
	l.mu.Unlock()
	return l.Listener.Accept()
}

func newScriptedPeer(t *testing.T, errs ...error) *scriptedPeerListener {
	t.Helper()
	inner, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { inner.Close() })
	return &scriptedPeerListener{Listener: inner, errs: errs}
}

type lockedBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (b *lockedBuf) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.Write(p)
}

func (b *lockedBuf) lines(substr string) []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	var out []string
	for _, l := range strings.Split(b.b.String(), "\n") {
		if strings.Contains(l, substr) {
			out = append(out, l)
		}
	}
	return out
}

// startLoop runs a peerAcceptLoop recording its sleeps; handled receives each
// accepted connection.
func startLoop(t *testing.T, ln net.Listener, stop chan struct{}) (*peerAcceptLoop, *lockedBuf, chan net.Conn, *[]time.Duration, *sync.Mutex, chan struct{}) {
	t.Helper()
	buf := &lockedBuf{}
	handled := make(chan net.Conn, 4)
	p := newPeerAcceptLoop(ln, stop, func(c net.Conn) { handled <- c }, zerolog.New(buf).Level(zerolog.DebugLevel))
	var mu sync.Mutex
	var slept []time.Duration
	p.sleep = func(d time.Duration, done <-chan struct{}) bool {
		mu.Lock()
		slept = append(slept, d)
		mu.Unlock()
		select {
		case <-done:
			return false
		default:
			return true
		}
	}
	exited := make(chan struct{})
	go func() { p.run(); close(exited) }()
	return p, buf, handled, &slept, &mu, exited
}

// Out of descriptors: the loop backs off 5 ms doubling to 1 s, logs once for
// the burst, then accepts the next connection and resets its backoff.
func TestPeerAcceptBacksOffOnExhaustion(t *testing.T) {
	errs := make([]error, 0, 12)
	for i := 0; i < 12; i++ {
		errs = append(errs, peerAcceptErr(syscall.EMFILE))
	}
	// Then one connection, then one more failure before the next.
	errs = append(errs, nil, peerAcceptErr(syscall.EMFILE))
	ln := newScriptedPeer(t, errs...)
	stop := make(chan struct{})
	defer close(stop)
	_, buf, handled, slept, mu, _ := startLoop(t, ln, stop)

	c, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	select {
	case hc := <-handled:
		hc.Close()
	case <-time.After(5 * time.Second):
		t.Fatal("the connection after the exhaustion was not handled")
	}
	c2, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()
	select {
	case hc := <-handled:
		hc.Close()
	case <-time.After(5 * time.Second):
		t.Fatal("second connection not handled")
	}
	mu.Lock()
	got := append([]time.Duration(nil), (*slept)...)
	mu.Unlock()
	// The backoff starts over after a success: the last wait is 5 ms.
	want := []time.Duration{5, 10, 20, 40, 80, 160, 320, 640, 1000, 1000, 1000, 1000, 5}
	if len(got) != len(want) {
		t.Fatalf("slept %v, want %v ms", got, want)
	}
	for i := range want {
		if got[i] != want[i]*time.Millisecond {
			t.Fatalf("slept %v, want %v ms", got, want)
		}
	}
	if n := len(buf.lines("out of file descriptors")); n != 1 {
		t.Fatalf("logged %d exhaustion lines for one burst, want 1", n)
	}
	if n := len(buf.lines(`"level":"error"`)); n != 0 {
		t.Fatalf("exhaustion logged %d Error lines", n)
	}

}

// The failed-accept count is logged once a minute with the count since the
// previous line.
func TestPeerAcceptLogsOnceAMinute(t *testing.T) {
	ln := newScriptedPeer(t)
	p := newPeerAcceptLoop(ln, make(chan struct{}), nil, zerolog.Nop())
	buf := &lockedBuf{}
	p.logger = zerolog.New(buf)
	clock := time.Unix(1000, 0)
	p.now = func() time.Time { return clock }
	for i := 0; i < 5; i++ {
		p.logFailure(peerAcceptErr(syscall.EMFILE), time.Second)
		clock = clock.Add(10 * time.Second)
	}
	clock = clock.Add(20 * time.Second)
	p.logFailure(peerAcceptErr(syscall.EMFILE), time.Second)
	lines := buf.lines("out of file descriptors")
	if len(lines) != 2 || !strings.Contains(lines[0], `"failed_accepts":1`) || !strings.Contains(lines[1], `"failed_accepts":5`) {
		t.Fatalf("lines %q, want failed_accepts 1 then 5", lines)
	}
	// Another kind of error has its own limiter: logged at once, at Error.
	p.logFailure(peerAcceptErr(syscall.EINVAL), time.Second)
	if n := len(buf.lines("Failed to accept peer connection")); n != 1 {
		t.Fatalf("an unknown error was hidden by the exhaustion limiter: %d lines", n)
	}
}

// Stop wakes a loop waiting out a backoff.
func TestPeerAcceptStopWakesTheBackoff(t *testing.T) {
	ln := newScriptedPeer(t, peerAcceptErr(syscall.EMFILE))
	stop := make(chan struct{})
	p := newPeerAcceptLoop(ln, stop, func(c net.Conn) { c.Close() }, zerolog.Nop())
	sleeping := make(chan struct{})
	p.sleep = func(d time.Duration, done <-chan struct{}) bool {
		close(sleeping)
		select {
		case <-done:
			return false
		case <-time.After(time.Hour):
			return true
		}
	}
	exited := make(chan struct{})
	go func() { p.run(); close(exited) }()
	<-sleeping
	close(stop)
	select {
	case <-exited:
	case <-time.After(5 * time.Second):
		t.Fatal("Stop did not end a loop waiting out a backoff")
	}
}

// A listener closed without Stop ends the loop with an Error, rather than
// spinning; closed with Stop, it ends quietly. Over TLS too.
func TestPeerAcceptClosedListener(t *testing.T) {
	ts := httptest.NewTLSServer(nil)
	cert := ts.TLS.Certificates
	ts.Close()
	for _, useTLS := range []bool{false, true} {
		for _, stopFirst := range []bool{false, true} {
			inner, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			var ln net.Listener = inner
			if useTLS {
				ln = tls.NewListener(inner, &tls.Config{Certificates: cert})
			}
			stop := make(chan struct{})
			_, buf, _, slept, mu, exited := startLoop(t, ln, stop)
			if stopFirst {
				close(stop)
			}
			ln.Close()
			select {
			case <-exited:
			case <-time.After(5 * time.Second):
				t.Fatalf("tls=%v stopFirst=%v: the loop did not end on a closed listener", useTLS, stopFirst)
			}
			mu.Lock()
			n := len(*slept)
			mu.Unlock()
			if n != 0 {
				t.Fatalf("tls=%v stopFirst=%v: backed off %d times on a closed listener", useTLS, stopFirst, n)
			}
			errLines := len(buf.lines("no further peer connections"))
			if stopFirst && errLines != 0 || !stopFirst && errLines != 1 {
				t.Fatalf("tls=%v stopFirst=%v: %d closed-listener Error lines", useTLS, stopFirst, errLines)
			}
			if !stopFirst {
				close(stop)
			}
		}
	}
}

// A per-connection error is skipped without waiting; a long run of them backs
// off.
func TestPeerAcceptSkipsConnErrors(t *testing.T) {
	script := []error{peerAcceptErr(syscall.ECONNRESET), peerAcceptErr(syscall.EPROTO), nil}
	for i := 0; i < maxPeerConnErrorSkips+1; i++ {
		script = append(script, peerAcceptErr(syscall.ECONNRESET))
	}
	ln := newScriptedPeer(t, script...)
	stop := make(chan struct{})
	defer close(stop)
	_, _, handled, slept, mu, _ := startLoop(t, ln, stop)
	c, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	select {
	case hc := <-handled:
		hc.Close()
	case <-time.After(5 * time.Second):
		t.Fatal("connection after the skipped errors not handled")
	}
	// The two leading per-connection errors waited 0 times, the run of
	// maxPeerConnErrorSkips+1 once: checked together below, since the loop
	// is already into the run by now.
	c2, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()
	select {
	case hc := <-handled:
		hc.Close()
	case <-time.After(5 * time.Second):
		t.Fatal("connection after the run not handled")
	}
	mu.Lock()
	defer mu.Unlock()
	if len(*slept) != 1 {
		t.Fatalf("2 skipped errors and a run of %d waited %d times, want 1", maxPeerConnErrorSkips+1, len(*slept))
	}
}

// An unrecognised error backs off and is logged at Error, rate-limited, and
// does not end the loop.
func TestPeerAcceptBacksOffOnUnknownErrors(t *testing.T) {
	errs := make([]error, 6)
	for i := range errs {
		errs[i] = peerAcceptErr(syscall.EINVAL)
	}
	ln := newScriptedPeer(t, errs...)
	stop := make(chan struct{})
	defer close(stop)
	_, buf, handled, slept, mu, _ := startLoop(t, ln, stop)
	c, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	select {
	case hc := <-handled:
		hc.Close()
	case <-time.After(5 * time.Second):
		t.Fatal("the loop ended on an unknown error")
	}
	mu.Lock()
	n := len(*slept)
	mu.Unlock()
	if n != 6 {
		t.Fatalf("waited %d times for 6 unknown errors", n)
	}
	if lines := buf.lines("Failed to accept peer connection"); len(lines) != 1 || !strings.Contains(lines[0], `"level":"error"`) {
		t.Fatalf("lines %q, want one Error line", lines)
	}
}

// Coordinator.acceptLoop is wired to stopCh: Stop's order (stopCh, then the
// listener) ends it without the closed-listener Error.
func TestCoordinatorAcceptLoopEndsQuietlyOnStop(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	buf := &lockedBuf{}
	c := &Coordinator{listener: ln, stopCh: make(chan struct{}), logger: zerolog.New(buf)}
	exited := make(chan struct{})
	go func() { c.acceptLoop(); close(exited) }()
	close(c.stopCh)
	ln.Close()
	select {
	case <-exited:
	case <-time.After(5 * time.Second):
		t.Fatal("acceptLoop did not end on Stop")
	}
	if lines := buf.lines(`"level":"error"`); len(lines) != 0 {
		t.Fatalf("Stop logged %q", lines)
	}
}

// The skip count starts over after a wait and after a successful accept, so
// only a run past the cap waits.
func TestPeerAcceptSkipCountResets(t *testing.T) {
	connErrs := func(n int) []error {
		out := make([]error, n)
		for i := range out {
			out[i] = peerAcceptErr(syscall.ECONNRESET)
		}
		return out
	}
	for _, tc := range []struct {
		name   string
		script []error
		waits  int
	}{
		// Without the reset after a wait: 100 waits.
		{"200 in a row", connErrs(2 * maxPeerConnErrorSkips), 1},
		// Without the reset after a success: 1 wait.
		{"2, a success, then 100", append(append(connErrs(2), nil), connErrs(maxPeerConnErrorSkips)...), 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ln := newScriptedPeer(t, tc.script...)
			stop := make(chan struct{})
			defer close(stop)
			_, _, handled, slept, mu, _ := startLoop(t, ln, stop)
			conns := 1
			for _, e := range tc.script {
				if e == nil {
					conns++
				}
			}
			for i := 0; i < conns; i++ {
				c, err := net.Dial("tcp", ln.Addr().String())
				if err != nil {
					t.Fatal(err)
				}
				defer c.Close()
				select {
				case hc := <-handled:
					hc.Close()
				case <-time.After(5 * time.Second):
					t.Fatalf("connection %d not handled", i+1)
				}
			}
			mu.Lock()
			defer mu.Unlock()
			if len(*slept) != tc.waits {
				t.Fatalf("waited %d times, want %d", len(*slept), tc.waits)
			}
		})
	}
}
