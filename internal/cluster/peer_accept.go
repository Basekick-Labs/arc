package cluster

import (
	"errors"
	"net"
	"time"

	"github.com/basekick-labs/arc/internal/netutil"
	"github.com/rs/zerolog"
)

// peerAcceptLogEvery is how often a peer listener that keeps failing to
// accept logs, per kind of failure.
const peerAcceptLogEvery = time.Minute

// maxPeerConnErrorSkips is how many per-connection accept errors in a row are
// skipped without waiting; the next one backs off, and the count starts over
// after that wait or a successful accept. Each consumes one pending
// connection, so a run this long more likely means a listener-level error
// that only looks per-connection (EOPNOTSUPP); a genuine flood of them still
// drains at about maxPeerConnErrorSkips per wait.
const maxPeerConnErrorSkips = 100

// peerAcceptLoop accepts connections on the cluster peer listener (#2090).
//
// It used to log every failed accept at Error and retry at once: out of file
// descriptors, it spun at full CPU and flooded the log until descriptors came
// back. Now, as the HTTP listener does since #2089 (internal/api
// accept_retry.go): a per-connection error skips that connection; any other
// error waits 5 ms, doubling to 1 s, and is logged at most once a minute per
// kind with the number of failed accepts. Unlike the HTTP listener it waits
// out every error it does not recognise instead of returning, since nothing
// would restart peer accepts and the node would stay up without them. A wait
// wakes on stop, so Stop is not held up by a backoff.
type peerAcceptLoop struct {
	ln     net.Listener
	stop   <-chan struct{}
	handle func(net.Conn)
	logger zerolog.Logger

	// Test seams.
	sleep func(d time.Duration, done <-chan struct{}) bool
	now   func() time.Time

	exhausted netutil.LogLimiter // out of descriptors or buffers
	failing   netutil.LogLimiter // any other error
}

func newPeerAcceptLoop(ln net.Listener, stop <-chan struct{}, handle func(net.Conn), logger zerolog.Logger) *peerAcceptLoop {
	return &peerAcceptLoop{
		ln:        ln,
		stop:      stop,
		handle:    handle,
		logger:    logger,
		sleep:     netutil.SleepOrDone,
		now:       time.Now,
		exhausted: netutil.LogLimiter{Every: peerAcceptLogEvery},
		failing:   netutil.LogLimiter{Every: peerAcceptLogEvery},
	}
}

func (p *peerAcceptLoop) run() {
	var delay time.Duration
	skips := 0
	for {
		conn, err := p.ln.Accept()
		if err == nil {
			delay, skips = 0, 0
			go p.handle(conn)
			continue
		}
		select {
		case <-p.stop:
			return
		default:
		}
		if errors.Is(err, net.ErrClosed) {
			// Only Stop closes the listener, after closing stop; this is
			// hardening so a listener closed any other way cannot spin.
			p.logger.Error().Err(err).
				Str("addr", p.ln.Addr().String()).
				Msg("Cluster peer listener closed while the node is running: no further peer connections will be accepted")
			return
		}
		if netutil.IsAcceptConnError(err) && skips < maxPeerConnErrorSkips {
			// That connection is gone; the next one is not affected.
			skips++
			p.logger.Debug().Err(err).Msg("Skipped a peer connection that failed during accept")
			continue
		}
		skips = 0
		delay = netutil.NextAcceptDelay(delay)
		p.logFailure(err, delay)
		if !p.sleep(delay, p.stop) {
			return
		}
	}
}

// logFailure logs a failed accept at most once a minute per kind, with the
// number of failed accepts since the previous line, this one included.
func (p *peerAcceptLoop) logFailure(err error, delay time.Duration) {
	if netutil.IsAcceptExhaustion(err) {
		n, ok := p.exhausted.Note(p.now())
		if !ok {
			return
		}
		p.logger.Warn().Err(err).
			Str("addr", p.ln.Addr().String()).
			Int("failed_accepts", n).
			Msg("Cannot accept cluster peer connections: out of file descriptors or buffers. Retrying. " +
				"Raise the process's open-file limit")
		return
	}
	n, ok := p.failing.Note(p.now())
	if !ok {
		return
	}
	p.logger.Error().Err(err).
		Str("addr", p.ln.Addr().String()).
		Int("failed_accepts", n).
		Dur("retry_in", delay).
		Msg("Failed to accept peer connection. Retrying")
}
