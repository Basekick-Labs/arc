package api

import (
	"bytes"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/gofiber/fiber/v2"
	"github.com/rs/zerolog"
)

// scriptedListener returns the scripted accept errors, in order, then
// connections from a real listener.
type scriptedListener struct {
	net.Listener
	mu   sync.Mutex
	errs []error
}

func (l *scriptedListener) Accept() (net.Conn, error) {
	l.mu.Lock()
	if len(l.errs) > 0 {
		err := l.errs[0]
		l.errs = l.errs[1:]
		l.mu.Unlock()
		return nil, err
	}
	l.mu.Unlock()
	return l.Listener.Accept()
}

func (l *scriptedListener) push(errs ...error) {
	l.mu.Lock()
	l.errs = append(l.errs, errs...)
	l.mu.Unlock()
}

// acceptErr is what a TCP listener returns when accept4 fails with errno.
func acceptErr(errno syscall.Errno) error {
	return &net.OpError{Op: "accept", Net: "tcp4", Err: os.NewSyscallError("accept4", errno)}
}

func newScripted(t *testing.T, errs ...error) *scriptedListener {
	t.Helper()
	inner, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = inner.Close() })
	return &scriptedListener{Listener: inner, errs: errs}
}

func TestRetryListenerRetriesExhaustionWithBackoff(t *testing.T) {
	errs := make([]error, 10)
	for i := range errs {
		errs[i] = acceptErr(syscall.EMFILE)
	}
	inner := newScripted(t, errs...)
	l := newRetryListener(inner, zerolog.Nop())
	var slept []time.Duration
	l.sleep = func(d time.Duration, _ <-chan struct{}) bool { slept = append(slept, d); return true }

	go func() {
		c, err := net.Dial("tcp4", inner.Addr().String())
		if err == nil {
			defer c.Close()
			time.Sleep(time.Second)
		}
	}()
	c, err := l.Accept()
	if err != nil {
		t.Fatalf("Accept returned %v, want a connection after the EMFILE errors", err)
	}
	defer c.Close()
	if _, ok := c.(*net.TCPConn); !ok {
		t.Errorf("Accept returned %T, want the inner *net.TCPConn", c)
	}

	ms := time.Millisecond
	want := []time.Duration{5 * ms, 10 * ms, 20 * ms, 40 * ms, 80 * ms, 160 * ms, 320 * ms, 640 * ms, time.Second, time.Second}
	if fmt.Sprint(slept) != fmt.Sprint(want) {
		t.Errorf("backoff = %v, want %v", slept, want)
	}
}

func TestRetryListenerResetsBackoffAfterAConnection(t *testing.T) {
	inner := newScripted(t, acceptErr(syscall.EMFILE), acceptErr(syscall.EMFILE))
	l := newRetryListener(inner, zerolog.Nop())
	var slept []time.Duration
	l.sleep = func(d time.Duration, _ <-chan struct{}) bool { slept = append(slept, d); return true }

	for round := 0; round < 2; round++ {
		go func() {
			if c, err := net.Dial("tcp4", inner.Addr().String()); err == nil {
				defer c.Close()
				time.Sleep(time.Second)
			}
		}()
		c, err := l.Accept()
		if err != nil {
			t.Fatalf("round %d: %v", round, err)
		}
		c.Close()
		inner.push(acceptErr(syscall.ENFILE))
	}
	ms := time.Millisecond
	want := []time.Duration{5 * ms, 10 * ms, 5 * ms}
	if fmt.Sprint(slept) != fmt.Sprint(want) {
		t.Errorf("backoff = %v, want %v (reset after a connection)", slept, want)
	}
}

func TestRetryListenerReturnsOtherErrors(t *testing.T) {
	for _, err := range []error{
		acceptErr(syscall.EINVAL),
		net.ErrClosed,
		errors.New("use of closed network connection"),
	} {
		inner := newScripted(t, err)
		l := newRetryListener(inner, zerolog.Nop())
		l.sleep = func(time.Duration, <-chan struct{}) bool {
			t.Errorf("slept on %v", err)
			return true
		}
		if _, got := l.Accept(); got != err {
			t.Errorf("Accept returned %v, want %v unchanged", got, err)
		}
	}
}

func TestRetryListenerExhaustionErrnos(t *testing.T) {
	for _, errno := range []syscall.Errno{syscall.EMFILE, syscall.ENFILE, syscall.ENOBUFS, syscall.ENOMEM} {
		if !isAcceptExhaustion(acceptErr(errno)) {
			t.Errorf("%v is not treated as exhaustion", errno)
		}
	}
	for _, errno := range []syscall.Errno{syscall.EINVAL, syscall.EBADF, syscall.ECONNRESET} {
		if isAcceptExhaustion(acceptErr(errno)) {
			t.Errorf("%v is treated as exhaustion", errno)
		}
	}
	for _, errno := range []syscall.Errno{syscall.ECONNRESET, syscall.EPROTO, syscall.ENETDOWN, syscall.EHOSTUNREACH} {
		if !isAcceptConnError(acceptErr(errno)) || isAcceptConnError(acceptErr(syscall.EMFILE)) {
			t.Errorf("%v is not a per-connection accept error", errno)
		}
	}
}

// A per-connection accept error (a peer that reset before accept) is skipped
// at once: no backoff, no warning, and the next connection is accepted.
func TestRetryListenerSkipsPerConnectionErrors(t *testing.T) {
	inner := newScripted(t, acceptErr(syscall.ECONNRESET), acceptErr(syscall.EPROTO))
	var buf bytes.Buffer
	l := newRetryListener(inner, zerolog.New(&buf))
	l.sleep = func(time.Duration, <-chan struct{}) bool {
		t.Error("slept on a per-connection error")
		return true
	}
	go func() {
		if c, err := net.Dial("tcp4", inner.Addr().String()); err == nil {
			defer c.Close()
			time.Sleep(time.Second)
		}
	}()
	c, err := l.Accept()
	if err != nil {
		t.Fatalf("Accept returned %v, want the next connection", err)
	}
	c.Close()
	if buf.Len() != 0 {
		t.Errorf("warned on a per-connection error: %s", buf.String())
	}
}

// Close while an accept waits out exhaustion ends it with net.ErrClosed, the
// error fasthttp treats as a clean stop.
func TestRetryListenerCloseEndsAWaitingAccept(t *testing.T) {
	inner := newScripted(t, acceptErr(syscall.EMFILE), acceptErr(syscall.EMFILE),
		acceptErr(syscall.EMFILE), acceptErr(syscall.EMFILE), acceptErr(syscall.EMFILE),
		acceptErr(syscall.EMFILE), acceptErr(syscall.EMFILE), acceptErr(syscall.EMFILE),
		acceptErr(syscall.EMFILE), acceptErr(syscall.EMFILE))
	l := newRetryListener(inner, zerolog.Nop())
	waiting := make(chan struct{}, 16)
	real := l.sleep
	l.sleep = func(d time.Duration, done <-chan struct{}) bool {
		waiting <- struct{}{}
		return real(time.Hour, done)
	}
	res := make(chan error, 1)
	go func() { _, err := l.Accept(); res <- err }()
	<-waiting
	if err := l.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	select {
	case err := <-res:
		if !errors.Is(err, net.ErrClosed) {
			t.Errorf("Accept returned %v, want net.ErrClosed", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Accept still waiting 5 s after Close")
	}
	if err := l.Close(); err == nil {
		t.Log("second Close returned nil")
	}
}

func TestRetryListenerWarnsAtMostOnceAMinute(t *testing.T) {
	inner := newScripted(t)
	var buf bytes.Buffer
	l := newRetryListener(inner, zerolog.New(&buf))
	clock := time.Unix(1_800_000_000, 0)
	l.now = func() time.Time { return clock }

	err := acceptErr(syscall.EMFILE)
	l.logExhaustion(err)
	for i := 0; i < 5; i++ {
		clock = clock.Add(10 * time.Second)
		l.logExhaustion(err)
	}
	if n := strings.Count(buf.String(), "\n"); n != 1 {
		t.Fatalf("%d warnings within a minute, want 1:\n%s", n, buf.String())
	}
	clock = clock.Add(10 * time.Second) // 60 s after the first
	l.logExhaustion(err)
	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("%d warnings after a minute, want 2:\n%s", len(lines), buf.String())
	}
	if !strings.Contains(lines[0], `"failed_accepts":1`) {
		t.Errorf("first warning does not count its own failure: %s", lines[0])
	}
	if !strings.Contains(lines[1], `"failed_accepts":6`) {
		t.Errorf("second warning lacks the suppressed count: %s", lines[1])
	}
	if !strings.Contains(lines[0], "server.max_connections") {
		t.Errorf("warning does not name server.max_connections: %s", lines[0])
	}
}

// The fix end to end: a Fiber app serving on the retrying listener keeps
// serving through accept errors that used to stop fasthttp's accept loop.
func TestFiberKeepsServingThroughAcceptExhaustion(t *testing.T) {
	inner := newScripted(t)
	l := newRetryListener(inner, zerolog.Nop())
	l.sleep = func(d time.Duration, done <-chan struct{}) bool { return sleepOrDone(time.Millisecond, done) }

	app := fiber.New(fiber.Config{DisableStartupMessage: true})
	app.Get("/ping", func(c *fiber.Ctx) error { return c.SendString("pong") })
	served := make(chan error, 1)
	go func() { served <- app.Listener(l) }()
	t.Cleanup(func() { _ = app.Shutdown() })

	get := func() error {
		c, err := net.DialTimeout("tcp4", inner.Addr().String(), 2*time.Second)
		if err != nil {
			return err
		}
		defer c.Close()
		_ = c.SetDeadline(time.Now().Add(5 * time.Second))
		if _, err := c.Write([]byte("GET /ping HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")); err != nil {
			return err
		}
		buf := make([]byte, 512)
		n, _ := c.Read(buf)
		if !strings.Contains(string(buf[:n]), "pong") {
			return fmt.Errorf("response %q", buf[:n])
		}
		return nil
	}

	if err := get(); err != nil {
		t.Fatalf("before the errors: %v", err)
	}
	// fasthttp is already blocked in Accept, so the first request after the
	// push is accepted before the errors; the ones after it come through the
	// errors, which without the retry would have ended Serve.
	inner.push(acceptErr(syscall.EMFILE), acceptErr(syscall.ENFILE), acceptErr(syscall.EMFILE))
	for i := 0; i < 3; i++ {
		if err := get(); err != nil {
			t.Fatalf("request %d after accept4 failed with EMFILE/ENFILE: %v", i+1, err)
		}
	}
	select {
	case err := <-served:
		t.Fatalf("Listener returned %v: the accept errors stopped the server", err)
	default:
	}
}
