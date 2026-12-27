// cf-1: the engine's refusal class. A file arcx proved bad (or one whose decode
// would need memory far beyond its size) is refused with ARCX_CORRUPT, and Arc
// answers the query with an error instead of handing the file to DuckDB.
//
// UNTAGGED on purpose, like decline_class.go: Arc's CI never compiles the
// `arcx_engine` tag, so the status mapping and the stream-carrier parser live here,
// where the default build compiles and tests them, and both builds share the type.

package arcxengine

import (
	"errors"
	"strings"
	"syscall"
)

// The ArcxStatus values of arcx.h. arcxengine.go pins them to the header at compile
// time, so a renumbered header fails the tagged build instead of misrouting.
const (
	StatusOK          = 0
	StatusUnsupported = 1
	StatusError       = 2
	StatusCorrupt     = 3
)

// The refusal kinds (arcx.h, CorruptKind): closed and append-only on the engine
// side, and non-exhaustive here. A token this Arc does not know reads as
// KindUnknown, and is still a refusal: the engine's status, not the kind, decides
// that the file is not handed to DuckDB.
const (
	KindFooter  = "footer"
	KindPage    = "page"
	KindLimit   = "limit"
	KindUnknown = "unknown"
)

func corruptKind(token string) string {
	switch token {
	case KindFooter, KindPage, KindLimit:
		return token
	}
	return KindUnknown
}

// ErrCorrupt is an engine refusal. Msg is the engine's client-safe text (fixed
// wording, nothing read from the file); Detail names the path, row group, column
// and numbers, and belongs in the operator's log only. Mid-stream the engine sends
// no detail, only the file's base name, which is what Detail then holds.
//
// Error() is the client message on its FIRST line and the detail after a newline,
// so a log line carries the detail, while every sanitiser Arc writes a response or a
// registry entry through (SanitizeErrText) keeps the first line only. A sink that
// builds client text itself must use ClientMessage, never Error: the response helper
// (ClientErrText) keeps five lines. The detail holds text read from the file (a
// column name): never search it for anything that changes control flow (the router
// checks a refusal before its removed-file check for that reason).
type ErrCorrupt struct {
	Kind   string
	Msg    string
	Detail string
}

// ClientMessage is the one line a client is shown.
func (e *ErrCorrupt) ClientMessage() string {
	return "arcx: corrupt or over-limit Parquet file (" + e.Kind + "): " + e.Msg
}

func (e *ErrCorrupt) Error() string {
	if e.Detail == "" {
		return e.ClientMessage()
	}
	return e.ClientMessage() + "\n" + e.Detail
}

// ArcxRefusal lets the api package recognise the error through errors.As with an
// interface of its own (the stock build never imports the router), as
// FileVanishedError's VanishedPath does.
func (e *ErrCorrupt) ArcxRefusal() (kind, client, detail string) {
	return e.Kind, e.ClientMessage(), e.Detail
}

// AsCorrupt finds a refusal through any %w wrapping.
func AsCorrupt(err error) (*ErrCorrupt, bool) {
	var c *ErrCorrupt
	if errors.As(err, &c) {
		return c, true
	}
	return nil, false
}

// noMsg stands in for an empty refusal text (a NULL out_err). The engine always
// writes one; the status alone still decides.
const noMsg = "the engine refused a file without saying why"

// statusError maps a non-OK engine status and its out_err text to the error the
// router sees. ONLY the status decides the class: an ARCX_ERROR whose text looks
// like "page: …" or "arcx-corrupt:…" stays a plain error and falls back, and a
// status this Arc does not know (an engine newer than it) is a plain error too
// (arcx.h: "An unknown status from a newer engine must be treated as ARCX_ERROR").
func statusError(status int, text string) error {
	switch status {
	case StatusUnsupported:
		return ErrUnsupported{msg: text}
	case StatusCorrupt:
		return parseRefusal(text)
	default:
		// The form every caller has always seen.
		return errors.New("arcx: " + text)
	}
}

// parseRefusal splits an ARCX_CORRUPT out_err, "<kind>: <msg>\n<detail>", at the
// first newline: the first line is the client's, the rest the log's.
func parseRefusal(text string) *ErrCorrupt {
	first, detail, _ := strings.Cut(text, "\n")
	token, msg, ok := strings.Cut(first, ": ")
	if !ok {
		token, msg = "", first
	}
	if msg = strings.TrimSpace(msg); msg == "" {
		msg = noMsg
	}
	return &ErrCorrupt{Kind: corruptKind(token), Msg: msg, Detail: strings.TrimSpace(detail)}
}

// The mid-stream carrier (arcx.h): get_next returns EIO, and arrow-go renders the
// error as "<EIO's text>: <get_last_error>", whose text arrow-rs writes as
// "Io error: arcx-corrupt:<kind>: <msg> (file <base name>)". arrow-rs has spelled
// the variant "IO error" in other releases; both are accepted.
const carrierToken = "arcx-corrupt:"

var arrowIOPrefixes = [...]string{"Io error: ", "IO error: "}

// streamRefusal reports whether a stream error is the engine's refusal carrier.
// Both halves are required, and the text is anchored at its start: the error IS
// syscall.EIO (no other arcx stream error uses it), and its text begins with EIO's
// own text, arrow's IO prefix and the reserved token. So it must read the reader's
// Err() itself, before any wrapper adds a prefix; a plain stream error that merely
// mentions "arcx-corrupt:" (a file named so) is not a refusal.
func streamRefusal(err error) (*ErrCorrupt, bool) {
	if err == nil || !errors.Is(err, syscall.EIO) {
		return nil, false
	}
	rest, ok := strings.CutPrefix(err.Error(), syscall.EIO.Error()+": ")
	if !ok {
		return nil, false
	}
	found := false
	for _, p := range arrowIOPrefixes {
		if r, ok := strings.CutPrefix(rest, p); ok {
			rest, found = r, true
			break
		}
	}
	if !found {
		return nil, false
	}
	if rest, ok = strings.CutPrefix(rest, carrierToken); !ok {
		return nil, false
	}
	token, msg, ok := strings.Cut(rest, ": ")
	if !ok {
		return nil, false
	}
	var base string
	// The FIRST " (file ": the engine's message is fixed text without one, and the
	// base name can itself contain " (file " (a file named "a (file b).parquet").
	if i := strings.Index(msg, " (file "); i >= 0 && strings.HasSuffix(msg, ")") {
		base = msg[i+len(" (file ") : len(msg)-1]
		msg = msg[:i]
	}
	if msg = strings.TrimSpace(msg); msg == "" {
		msg = noMsg
	}
	return &ErrCorrupt{Kind: corruptKind(token), Msg: msg, Detail: base}, true
}
