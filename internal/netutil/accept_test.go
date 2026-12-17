package netutil

import (
	"net"
	"os"
	"syscall"
	"testing"
	"time"
)

func acceptErr(errno syscall.Errno) error {
	return &net.OpError{Op: "accept", Net: "tcp4", Err: os.NewSyscallError("accept4", errno)}
}

func TestAcceptErrorClasses(t *testing.T) {
	for _, errno := range []syscall.Errno{syscall.EMFILE, syscall.ENFILE, syscall.ENOBUFS, syscall.ENOMEM} {
		if !IsAcceptExhaustion(acceptErr(errno)) {
			t.Errorf("%v is not treated as exhaustion", errno)
		}
	}
	for _, errno := range []syscall.Errno{syscall.EINVAL, syscall.EBADF, syscall.ECONNRESET} {
		if IsAcceptExhaustion(acceptErr(errno)) {
			t.Errorf("%v is treated as exhaustion", errno)
		}
	}
	for _, errno := range []syscall.Errno{syscall.ECONNRESET, syscall.EPROTO, syscall.ENETDOWN, syscall.EHOSTUNREACH} {
		if !IsAcceptConnError(acceptErr(errno)) {
			t.Errorf("%v is not a per-connection accept error", errno)
		}
	}
	if IsAcceptConnError(acceptErr(syscall.EMFILE)) || IsAcceptConnError(net.ErrClosed) {
		t.Error("EMFILE or ErrClosed is treated as a per-connection error")
	}
}

func TestNextAcceptDelay(t *testing.T) {
	var got []time.Duration
	d := time.Duration(0)
	for i := 0; i < 10; i++ {
		d = NextAcceptDelay(d)
		got = append(got, d)
	}
	want := []time.Duration{5, 10, 20, 40, 80, 160, 320, 640, 1000, 1000}
	for i := range want {
		if got[i] != want[i]*time.Millisecond {
			t.Fatalf("delays %v, want %v ms", got, want)
		}
	}
}

func TestSleepOrDoneWakesOnDone(t *testing.T) {
	done := make(chan struct{})
	close(done)
	start := time.Now()
	if SleepOrDone(time.Hour, done) {
		t.Fatal("reported a full sleep with done closed")
	}
	if time.Since(start) > time.Second {
		t.Fatal("did not wake on done")
	}
	if !SleepOrDone(time.Millisecond, make(chan struct{})) {
		t.Fatal("a completed sleep reported false")
	}
}

func TestLogLimiter(t *testing.T) {
	l := LogLimiter{Every: time.Minute}
	t0 := time.Unix(1000, 0)
	if n, ok := l.Note(t0); !ok || n != 1 {
		t.Fatalf("first event: n=%d ok=%v, want 1 true", n, ok)
	}
	for i := 1; i <= 5; i++ {
		if _, ok := l.Note(t0.Add(time.Duration(i) * time.Second)); ok {
			t.Fatalf("event %d inside the interval logged", i)
		}
	}
	if n, ok := l.Note(t0.Add(time.Minute)); !ok || n != 6 {
		t.Fatalf("after the interval: n=%d ok=%v, want 6 true", n, ok)
	}
}
