package api

import (
	"context"
	"errors"
	"net"
	"sync"
	"syscall"
	"time"

	"github.com/rs/zerolog"
)

// Backoff for an accept that failed because the process or the system is out
// of a resource: the schedule net/http's Server.Serve uses.
const (
	acceptRetryMinDelay = 5 * time.Millisecond
	acceptRetryMaxDelay = time.Second
	acceptRetryLogEvery = time.Minute
)

// retryListener keeps a server listening when the process runs out of file
// descriptors (#2089). fasthttp's accept loop treats every accept error other
// than a timeout as permanent and stops serving, and Arc then exited through
// "Failed to start server". Out of descriptors is load, not failure: this
// listener sleeps and retries instead, the way net/http does, so the server
// starts accepting again as soon as connections close. Any other error is
// returned unchanged, so a closed listener still ends Serve.
//
// Accepted connections are returned as the inner listener made them, so a
// *net.TCPConn keeps its keep-alive methods for fasthttp.
type retryListener struct {
	net.Listener
	logger zerolog.Logger

	done      chan struct{}
	closeOnce sync.Once

	// Test seams.
	sleep func(d time.Duration, done <-chan struct{}) bool
	now   func() time.Time

	mu         sync.Mutex
	lastLog    time.Time
	suppressed int
}

func newRetryListener(ln net.Listener, logger zerolog.Logger) *retryListener {
	return &retryListener{
		Listener: ln,
		logger:   logger,
		done:     make(chan struct{}),
		sleep:    sleepOrDone,
		now:      time.Now,
	}
}

// sleepOrDone sleeps for d and reports true, or reports false as soon as done
// is closed.
func sleepOrDone(d time.Duration, done <-chan struct{}) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-done:
		return false
	}
}

// isAcceptExhaustion reports whether an accept error means the process or the
// system is out of a resource that closing connections gives back.
func isAcceptExhaustion(err error) bool {
	return errors.Is(err, syscall.EMFILE) ||
		errors.Is(err, syscall.ENFILE) ||
		errors.Is(err, syscall.ENOBUFS) ||
		errors.Is(err, syscall.ENOMEM)
}

// Accept returns the next connection, waiting out resource exhaustion.
func (l *retryListener) Accept() (net.Conn, error) {
	var delay time.Duration
	for {
		c, err := l.Listener.Accept()
		if err == nil {
			return c, nil
		}
		if !isAcceptExhaustion(err) {
			return nil, err
		}
		if delay == 0 {
			delay = acceptRetryMinDelay
		} else {
			delay *= 2
		}
		if delay > acceptRetryMaxDelay {
			delay = acceptRetryMaxDelay
		}
		l.logExhaustion(err)
		if !l.sleep(delay, l.done) {
			return nil, net.ErrClosed
		}
	}
}

// logExhaustion warns at most once a minute, with the count of failed
// accepts since the last warning.
func (l *retryListener) logExhaustion(err error) {
	l.mu.Lock()
	now := l.now()
	if !l.lastLog.IsZero() && now.Sub(l.lastLog) < acceptRetryLogEvery {
		l.suppressed++
		l.mu.Unlock()
		return
	}
	suppressed := l.suppressed
	l.lastLog = now
	l.suppressed = 0
	l.mu.Unlock()

	l.logger.Warn().
		Err(err).
		Str("addr", l.Addr().String()).
		Int("failed_accepts_since_last_warning", suppressed).
		Msg("Cannot accept connections: out of file descriptors or buffers. Retrying. " +
			"Raise the process's open-file limit, or set server.max_connections below it")
}

// Close stops any accept that is waiting out exhaustion, then closes the
// inner listener.
func (l *retryListener) Close() error {
	l.closeOnce.Do(func() { close(l.done) })
	return l.Listener.Close()
}

// warnRejectedConnections warns, at most once per interval, when the HTTP
// server refused connections over its concurrency limit
// (server.max_connections): plain HTTP is answered 503, TLS is closed. Fiber
// silences fasthttp's own logger, so without this a cap being hit would leave
// no trace (#2089). It returns when ctx ends.
func (s *Server) warnRejectedConnections(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	var last uint32
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		n := s.app.Server().GetRejectedConnectionsCount()
		if n == last {
			continue
		}
		s.logger.Warn().
			Uint32("refused_connections", n-last).
			Int("max_connections", s.app.Config().Concurrency).
			Msg("Refused HTTP connections over server.max_connections " +
				"(plain HTTP answered 503, TLS closed)")
		last = n
	}
}
