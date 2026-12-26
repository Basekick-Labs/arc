// arcx decline-class counters: WHY the engine declined a query it was handed, per
// router mode. Untagged, like the other arcx counters: plain atomics with no arcx
// linkage, so a stock build reads all-zero rather than absent.
//
// WHY (2026-12-25, ur-1). The engine now names a class with every decline (arcx.h).
// arcx_shadow.declined / arcx_serve.declined said how often arcx fell back, never
// why, so nobody could tell a schema-drift wall from a grammar gap without reading
// logs. A NEW family rather than a label on those two: they are flat counters whose
// buckets sum to engine calls, and a second dimension there would break that.
//
// INVARIANT: for each mode, the sum of its row (invalid cell included) equals that
// mode's `declined` bucket AT REST. IncArcxDecline is the only producer of either and
// bumps both, but as two atomics, cell first: a snapshot taken under load may show
// the row ahead by the declines in flight. Alert on drift that persists, never on
// exact equality. Both label sets are CLOSED and APPEND-ONLY: the index is the slot.

package metrics

import "sync/atomic"

// Router modes that run the engine. Off never does.
const (
	DeclineModeShadow = "shadow"
	DeclineModeServe  = "serve"
)

// Decline classes: the engine's closed set (arcx.h, ur-1), then Arc's own labels.
// A class the engine adds later is APPENDED after the existing cells (after
// `unrecognized`), never inserted: the index is the slot. The arcxrouter package
// cross-checks these, as a set, against arcxengine's parser (the counting call sites
// sit behind the arcx_engine tag, which Arc's CI never compiles).
const (
	DeclineClassOracle       = "oracle"
	DeclineClassBudget       = "budget"
	DeclineClassCap          = "cap"
	DeclineClassSchema       = "schema"
	DeclineClassFooter       = "footer"
	DeclineClassType         = "type"
	DeclineClassExpression   = "expression"
	DeclineClassShape        = "shape"
	DeclineClassGrammar      = "grammar"
	DeclineClassUnknown      = "unknown"      // an engine before ur-1: no reason
	DeclineClassUnrecognized = "unrecognized" // a class newer than this Arc, or no prefix
)

var arcxDeclineModes = [...]string{
	DeclineModeShadow,
	DeclineModeServe,
}

var arcxDeclineClasses = [...]string{
	DeclineClassOracle,
	DeclineClassBudget,
	DeclineClassCap,
	DeclineClassSchema,
	DeclineClassFooter,
	DeclineClassType,
	DeclineClassExpression,
	DeclineClassShape,
	DeclineClassGrammar,
	DeclineClassUnknown,
	DeclineClassUnrecognized,
}

// declineInvalidClass is the per-mode cell for a class outside the set. arcxengine
// never produces one; the cell keeps the row summing to `declined` if it ever did.
const declineInvalidClass = "invalid"

var (
	// The last column of each row is the invalid-class cell.
	arcxDeclineCounts      [len(arcxDeclineModes)][len(arcxDeclineClasses) + 1]atomic.Int64
	arcxDeclineInvalidMode atomic.Int64
)

// IncArcxDecline records one engine decline in mode under class, AND that mode's
// `declined` outcome (arcx_shadow or arcx_serve). Route every engine decline here
// and never through IncArcx{Shadow,Serve}Outcome(declined), or the row and the
// bucket drift apart. An unknown mode counts only in the top-level invalid cell:
// it names neither family, so neither `declined` moves.
func (m *Metrics) IncArcxDecline(mode, class string) {
	mi := -1
	for i := range arcxDeclineModes {
		if arcxDeclineModes[i] == mode {
			mi = i
			break
		}
	}
	if mi < 0 {
		arcxDeclineInvalidMode.Add(1)
		return
	}
	ci := len(arcxDeclineClasses)
	for i := range arcxDeclineClasses {
		if arcxDeclineClasses[i] == class {
			ci = i
			break
		}
	}
	arcxDeclineCounts[mi][ci].Add(1)
	if mode == DeclineModeShadow {
		m.IncArcxShadowOutcome(ShadowDeclined)
	} else {
		m.IncArcxServeOutcome(ServeDeclined)
	}
}

// ArcxDeclineModes and ArcxDeclineClasses return copies of the closed label sets
// (the per-mode `invalid` cell is not a label).
func ArcxDeclineModes() []string {
	out := make([]string, len(arcxDeclineModes))
	copy(out, arcxDeclineModes[:])
	return out
}

func ArcxDeclineClasses() []string {
	out := make([]string, len(arcxDeclineClasses))
	copy(out, arcxDeclineClasses[:])
	return out
}

// arcxDeclineSnapshot returns every cell, zeros included: mode → class → count
// (each row with its `invalid` cell), plus a top-level `invalid` for unknown modes.
func (m *Metrics) arcxDeclineSnapshot() map[string]interface{} {
	out := make(map[string]interface{}, len(arcxDeclineModes)+1)
	for mi, mode := range arcxDeclineModes {
		row := make(map[string]int64, len(arcxDeclineClasses)+1)
		for ci, class := range arcxDeclineClasses {
			row[class] = arcxDeclineCounts[mi][ci].Load()
		}
		row[declineInvalidClass] = arcxDeclineCounts[mi][len(arcxDeclineClasses)].Load()
		out[mode] = row
	}
	out["invalid"] = arcxDeclineInvalidMode.Load()
	return out
}
