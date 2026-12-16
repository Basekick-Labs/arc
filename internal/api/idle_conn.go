package api

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/gofiber/fiber/v2"
	"github.com/valyala/fasthttp"
)

// Connections that close without sending a request (#2094).
//
// A connection that never sends a request is closed by fasthttp after
// server.read_timeout, or ends with a reset (a TCP health check, a port
// scan), and fasthttp hands either to the server's ErrorHandler. Fiber maps
// them to a 408 or a 502, and customErrorHandler logged an Error for each:
// 362 lines in one #2089 connection-flood run. No request was made, so it is
// not a server error. These are logged at Debug and counted, and
// warnIdleConnections reports the count once a minute.
//
// "Never sent a request" is fasthttp's StateActive never firing: it fires on
// a connection's first request byte (under TLS, the first decrypted byte,
// after the handshake), and connTracker records it as used. The error itself
// cannot tell it apart: a timeout on an idle connection and on a request
// whose body stalled are the same *net.OpError with the request header reset
// (probed on fasthttp v1.76.0). A request that was under way keeps its Error
// line.
//
// Only a timeout and a reset (ECONNRESET) count. Any other error on such a
// connection keeps its Error line: in particular a failed TLS handshake (a
// client refusing Arc's certificate sends an alert, which crypto/tls also
// reports as a net.Error), which is a configuration problem, not an idle
// client.

// idleConnKey marks, on the request context, a connection that closed
// without sending a request; customErrorHandler logs it at Debug.
type idleConnKey struct{}

// idleConnErrorHandler wraps fasthttp's ErrorHandler (Fiber's): a timeout or
// a reset on a connection that never sent a request is counted and marked,
// and then answered exactly as before.
func (s *Server) idleConnErrorHandler(next func(*fasthttp.RequestCtx, error)) func(*fasthttp.RequestCtx, error) {
	return func(ctx *fasthttp.RequestCtx, err error) {
		var ne net.Error
		timedOut := errors.As(err, &ne) && ne.Timeout()
		reset := !timedOut && errors.Is(err, syscall.ECONNRESET)
		if (timedOut || reset) && s.conns.neverUsed(ctx.Conn()) {
			if timedOut {
				s.idleTimeouts.Add(1)
			} else {
				s.idleResets.Add(1)
			}
			ctx.SetUserValue(idleConnKey{}, true)
		}
		next(ctx, err)
	}
}

// isIdleConnError reports whether customErrorHandler is answering a
// connection that closed without sending a request.
func isIdleConnError(c *fiber.Ctx) bool {
	v, _ := c.Context().UserValue(idleConnKey{}).(bool)
	return v
}

// warnIdleConnections warns, at most once per interval, how many
// connections closed without sending a request since the last warning. It
// returns when ctx ends.
func (s *Server) warnIdleConnections(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	var lastTimeouts, lastResets uint64
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		timeouts, resets := s.idleTimeouts.Load(), s.idleResets.Load()
		if timeouts == lastTimeouts && resets == lastResets {
			continue
		}
		s.logger.Warn().
			Uint64("timed_out", timeouts-lastTimeouts).
			Uint64("reset", resets-lastResets).
			Msg("HTTP connections closed without sending a request: timed out after server.read_timeout, or reset by the client " +
				"(idle client pools, TCP health checks, or a connection flood). Raise server.read_timeout if a client " +
				"legitimately opens a connection long before it sends")
		lastTimeouts, lastResets = timeouts, resets
	}
}

// neverUsed reports whether c is tracked and has never sent a request byte. An
// untracked connection (hijacked, or no tracker) counts as used, so its
// errors keep their Error line.
func (t *connTracker) neverUsed(c net.Conn) bool {
	if t == nil || c == nil {
		return false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	tc := t.conns[c]
	return tc != nil && !tc.used
}

// idleCounters are the counts warnIdleConnections reports.
type idleCounters struct {
	idleTimeouts atomic.Uint64
	idleResets   atomic.Uint64
}
