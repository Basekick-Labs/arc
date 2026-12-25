// arcx plan-outcome counters: why the arcx router did, or did not, plan a query.
// Untagged, like the shadow and serve counters: plain atomics with no arcx linkage,
// so a stock build reads all-zero rather than absent.
//
// WHY (2026-12-25). tier-guard, entries-parity and read-expansion refuse to plan a
// query whenever the engine's files could differ from DuckDB's read; until now each
// refusal was a debug log line only. On a tiered deployment most queries are refused,
// and that coverage drop was invisible. Counted once per request at the serve entry
// points (Run, RunArrow), in shadow and serve mode alike.
//
// "declined" stays the ENGINE's word (arcx_shadow / arcx_serve count an engine decline
// AFTER planning). These cells are planning outcomes; `planned` is the denominator.
//
// Both label sets are CLOSED and enforced here: an unknown shape or outcome increments
// `invalid` with no string attached. Both are APPEND-ONLY: the index is the slot.

package metrics

import "sync/atomic"

// arcxPlanShapes are the router's decision shapes plus `star` (a `SELECT *` scan).
var arcxPlanShapes = [...]string{
	"count_star",
	"date_trunc_count",
	"min_col",
	"max_col",
	"count_col",
	"scan",
	"scan_agg",
	"scan_agg_grouped",
	"star",
}

// arcxPlanOutcomes: `planned`, then one cell per refusal (the router's
// refusal reasons; see the arcxrouter package for which check yields each).
var arcxPlanOutcomes = [...]string{
	"planned",
	"not_local",
	"no_storage_path",
	"read_unparsed",
	"open_compaction_sql",
	"open_compaction_snapshot",
	"outside_local",
	"no_local_data",
	"not_canonical",
	"outside_root",
	"not_one_read",
	"star_no_anchor",
	"glob_in_root",
	"unknown_pattern",
	"vanished",
	"empty_measurement",
	"unreadable",
	"symlink",
	"dropped_name",
	"non_regular",
	"oddity",
	"duplicate",
	"list_error",
	"canceled",
	"no_files",
	"engine_sql",
}

// PlanPlanned is the denominator cell. The refusal labels are constants in the
// arcxrouter package, where they are produced; an untagged test there cross-checks
// them, and the router's shapes, against these closed sets (the counting call sites
// sit behind the arcx_engine tag, which Arc's CI never compiles).
const PlanPlanned = "planned"

var (
	arcxPlanCounts  [len(arcxPlanShapes)][len(arcxPlanOutcomes)]atomic.Int64
	arcxPlanInvalid atomic.Int64
)

// IncArcxPlanOutcome records one request's planning outcome. Both labels must be
// members of the closed sets; anything else counts as invalid WITHOUT recording it.
func (m *Metrics) IncArcxPlanOutcome(shape, outcome string) {
	si, oi := -1, -1
	for i := range arcxPlanShapes {
		if arcxPlanShapes[i] == shape {
			si = i
			break
		}
	}
	for i := range arcxPlanOutcomes {
		if arcxPlanOutcomes[i] == outcome {
			oi = i
			break
		}
	}
	if si < 0 || oi < 0 {
		arcxPlanInvalid.Add(1)
		return
	}
	arcxPlanCounts[si][oi].Add(1)
}

// ArcxPlanShapes and ArcxPlanOutcomes return copies of the closed label sets.
func ArcxPlanShapes() []string {
	out := make([]string, len(arcxPlanShapes))
	copy(out, arcxPlanShapes[:])
	return out
}

func ArcxPlanOutcomes() []string {
	out := make([]string, len(arcxPlanOutcomes))
	copy(out, arcxPlanOutcomes[:])
	return out
}

// arcxPlanSnapshot returns every cell, zeros included: shape → outcome → count, plus
// a top-level `invalid`.
func (m *Metrics) arcxPlanSnapshot() map[string]interface{} {
	out := make(map[string]interface{}, len(arcxPlanShapes)+1)
	for si, shape := range arcxPlanShapes {
		row := make(map[string]int64, len(arcxPlanOutcomes))
		for oi, outcome := range arcxPlanOutcomes {
			row[outcome] = arcxPlanCounts[si][oi].Load()
		}
		out[shape] = row
	}
	out["invalid"] = arcxPlanInvalid.Load()
	return out
}
