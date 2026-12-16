package api

import (
	"context"
	"net"
	"sync"
	"time"

	"github.com/basekick-labs/arc/internal/netutil"
	"github.com/rs/zerolog"
)

// How often a listener that keeps failing to accept warns.
const acceptRetryLogEvery = time.Minute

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

	warn netutil.LogLimiter // the exhaustion warning, with failed accepts since the last
}

func newRetryListener(ln net.Listener, logger zerolog.Logger) *retryListener {
	return &retryListener{
		Listener: ln,
		logger:   logger,
		done:     make(chan struct{}),
		sleep:    netutil.SleepOrDone,
		now:      time.Now,
		warn:     netutil.LogLimiter{Every: acceptRetryLogEvery},
	}
}

// Accept returns the next connection, waiting out resource exhaustion.
func (l *retryListener) Accept() (net.Conn, error) {
	var delay time.Duration
	for {
		c, err := l.Listener.Accept()
		if err == nil {
			return c, nil
		}
		if netutil.IsAcceptConnError(err) {
			// That connection is gone; the next one is not affected.
			continue
		}
		if !netutil.IsAcceptExhaustion(err) {
			return nil, err
		}
		delay = netutil.NextAcceptDelay(delay)
		l.logExhaustion(err)
		if !l.sleep(delay, l.done) {
			return nil, net.ErrClosed
		}
	}
}

// logExhaustion warns at most once a minute, with the number of failed
// accepts since the previous warning, this one included.
func (l *retryListener) logExhaustion(err error) {
	failed, ok := l.warn.Note(l.now())
	if !ok {
		return
	}

	l.logger.Warn().
		Err(err).
		Str("addr", l.Addr().String()).
		Int("failed_accepts", failed).
		Msg("Cannot accept connections: out of file descriptors or buffers. Retrying. " +
			"Raise the process's open-file limit, or lower server.max_connections; " +
			"Flight SQL, Raft and peer-fetch connections and Arc's own files are not capped by it")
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
// no trace (#2089). The first warning comes up to one interval after the
// refusals start. It returns when ctx ends.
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
