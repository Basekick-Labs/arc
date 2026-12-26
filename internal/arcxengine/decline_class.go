// UNTAGGED on purpose: Arc's CI never compiles the `arcx_engine` tag, so a parser
// living behind it would ship untested. Both builds' ErrUnsupported.Class() call it.

package arcxengine

import "strings"

// The engine's decline classes (arcx.h, ur-1): the closed, APPEND-ONLY set an
// engine writes as the "<class>: " prefix of a decline reason. A class names the
// remedy, not the site, so it is safe to count and to log.
const (
	ClassOracle     = "oracle"
	ClassBudget     = "budget"
	ClassCap        = "cap"
	ClassSchema     = "schema"
	ClassFooter     = "footer"
	ClassType       = "type"
	ClassExpression = "expression"
	ClassShape      = "shape"
	ClassGrammar    = "grammar"
)

// Arc's own labels, never an engine token. An engine from before ur-1 leaves the
// reason NULL (unknown); an engine newer than this Arc may add a class this list
// lacks, or a reason may arrive without a prefix at all (unrecognized). Kept
// apart so "old engine" and "engine ahead of Arc" stay distinguishable.
const (
	ClassUnknown      = "unknown"
	ClassUnrecognized = "unrecognized"
)

var declineClasses = [...]string{
	ClassOracle,
	ClassBudget,
	ClassCap,
	ClassSchema,
	ClassFooter,
	ClassType,
	ClassExpression,
	ClassShape,
	ClassGrammar,
}

// DeclineClasses returns a copy of the engine's closed class set, in order.
func DeclineClasses() []string {
	out := make([]string, len(declineClasses))
	copy(out, declineClasses[:])
	return out
}

// declineClass maps a decline reason to its class. Only an exact, case-sensitive
// "<token>: " prefix counts: the reason crossed a trust boundary (its message can
// echo query identifiers), so anything else, including Arc's own labels spelled
// as a prefix, is unrecognized rather than guessed at. No token contains ": ", so
// the prefix match is the text before the first ": ".
func declineClass(msg string) string {
	if msg == "" {
		return ClassUnknown
	}
	for _, c := range declineClasses {
		if len(msg) > len(c)+1 && msg[len(c)] == ':' && msg[len(c)+1] == ' ' && strings.HasPrefix(msg, c) {
			return c
		}
	}
	return ClassUnrecognized
}
