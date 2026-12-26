// UNTAGGED on purpose: both engine call sites (router.go) sit behind the
// `arcx_engine` tag, which Arc's CI never compiles, so the counting and logging of
// an engine decline live here where an untagged test reaches them.

package arcxrouter

import (
	"github.com/rs/zerolog"

	"github.com/basekick-labs/arc/internal/arcxengine"
)

// declineRecorder is the part of Metrics an engine decline needs.
type declineRecorder interface {
	ArcxDecline(shape, mode, class string)
}

// countEngineDecline reports whether err is an engine decline and, when it is,
// counts it once under its class (metrics.IncArcxDecline also moves the mode's
// `declined` bucket). Decided on the error's TYPE alone, never its text (gotcha #4):
// an old engine's empty reason is still a decline, counted as `unknown`.
func countEngineDecline(m declineRecorder, shape, mode string, err error) (class string, declined bool) {
	u, ok := err.(arcxengine.ErrUnsupported)
	if !ok {
		return "", false
	}
	class = u.Class()
	m.ArcxDecline(shape, mode, class)
	return class, true
}

// withDecline adds a decline to a log line: the class as its own field, the
// engine's reason ONLY through Err, so the global error sanitizer (first line,
// quoted spans masked) applies. The reason can name query identifiers; a Str field
// would bypass that.
func withDecline(ev *zerolog.Event, class string, err error) *zerolog.Event {
	return ev.Str("decline_class", class).Err(err)
}
