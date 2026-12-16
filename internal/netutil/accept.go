// Package netutil holds network helpers shared by Arc's listeners.
package netutil

import (
	"errors"
	"sync"
	"syscall"
	"time"
)

// Backoff for an accept that failed because the process or the system is out
// of a resource: the schedule net/http's Server.Serve uses.
const (
	AcceptRetryMinDelay = 5 * time.Millisecond
	AcceptRetryMaxDelay = time.Second
)

// NextAcceptDelay returns the wait after prev: AcceptRetryMinDelay first
// (prev 0), then doubling, capped at AcceptRetryMaxDelay.
func NextAcceptDelay(prev time.Duration) time.Duration {
	if prev <= 0 {
		return AcceptRetryMinDelay
	}
	if prev >= AcceptRetryMaxDelay/2 {
		return AcceptRetryMaxDelay
	}
	return prev * 2
}

// SleepOrDone sleeps for d and reports true, or reports false as soon as done
// is closed.
func SleepOrDone(d time.Duration, done <-chan struct{}) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-done:
		return false
	}
}

// IsAcceptConnError reports whether an accept error belongs to the one
// connection being accepted, not to the listener: a peer that reset or a
// network error the kernel reports at accept. Linux's accept(2) says to treat
// these like EAGAIN; net/http retries ECONNRESET too. Go's runtime already
// retries EINTR, EAGAIN and ECONNABORTED itself.
func IsAcceptConnError(err error) bool {
	for _, errno := range []syscall.Errno{
		syscall.ECONNRESET, syscall.EPROTO, syscall.ENOPROTOOPT, syscall.EHOSTDOWN,
		syscall.EHOSTUNREACH, syscall.EOPNOTSUPP, syscall.ENETUNREACH, syscall.ENETDOWN,
	} {
		if errors.Is(err, errno) {
			return true
		}
	}
	return false
}

// IsAcceptExhaustion reports whether an accept error means the process or the
// system is out of a resource that closing connections gives back.
func IsAcceptExhaustion(err error) bool {
	return errors.Is(err, syscall.EMFILE) ||
		errors.Is(err, syscall.ENFILE) ||
		errors.Is(err, syscall.ENOBUFS) ||
		errors.Is(err, syscall.ENOMEM)
}

// LogLimiter lets a repeated event be logged at most once per interval, with
// the number of events since the last log. The first event logs at once. It
// is safe for concurrent use; the zero value needs Every set.
type LogLimiter struct {
	Every time.Duration

	mu   sync.Mutex
	last time.Time
	n    int
}

// Note records one event at now. It reports ok when this one is to be logged,
// with n the events since the previous log, this one included.
func (l *LogLimiter) Note(now time.Time) (n int, ok bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.n++
	if !l.last.IsZero() && now.Sub(l.last) < l.Every {
		return 0, false
	}
	n, l.n, l.last = l.n, 0, now
	return n, true
}
