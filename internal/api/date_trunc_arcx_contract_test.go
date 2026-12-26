package api

import (
	"strings"
	"testing"
)

// The arcx engine types a date_trunc bucket by what this rewrite does (arcx ts-gate,
// docs/2026-12-25-ts-gate.md, R3): a unit rewriteDateTrunc turns into make_timestamptz
// epoch math comes back TIMESTAMP WITH TIME ZONE even over a naive TIMESTAMP column,
// while a unit it leaves alone keeps DuckDB's native date_trunc type (TIMESTAMP over a
// naive column). arcx serves second, minute, hour and day as rewritten and month and
// year as native, so changing this unit set, or the bare-column guard, changes the type
// Arc's DuckDB path returns. Change it together with arcx's footer and grouped bucket
// typing, never alone.
// Also with the router's arcRenamesDateTrunc / arcEpochRewriteUnits (internal/arcxrouter, bn-1a),
// which also decide the name the router relabels an unaliased bucket to (bn-1b).
func TestRewriteDateTruncUnitSetIsTheArcxContract(t *testing.T) {
	rewritten := []string{"second", "minute", "hour", "day", "week"}
	native := []string{"month", "year", "quarter"}
	for _, u := range rewritten {
		for _, spelled := range []string{u, strings.ToUpper(u)} {
			in := "SELECT date_trunc('" + spelled + "', time) AS b, count(*) FROM cpu GROUP BY 1"
			out := rewriteDateTrunc(in)
			if !strings.Contains(out, "make_timestamptz(") || strings.Contains(out, "date_trunc(") {
				t.Errorf("unit %q must be rewritten to make_timestamptz (arcx emits TIMESTAMPTZ for it): got %q", spelled, out)
			}
		}
	}
	for _, u := range native {
		in := "SELECT date_trunc('" + u + "', time) AS b, count(*) FROM cpu GROUP BY 1"
		if out := rewriteDateTrunc(in); out != in {
			t.Errorf("unit %q must stay native (arcx emits the column's own type for it): got %q", u, out)
		}
	}
	// A quoted column is not masker-clean, so it stays native. arcx declines a quoted
	// identifier at its lexer, so it never serves this spelling as rewritten.
	quoted := `SELECT date_trunc('hour', "time") AS b, count(*) FROM cpu GROUP BY 1`
	if out := rewriteDateTrunc(quoted); out != quoted {
		t.Errorf("a quoted column must stay native: got %q", out)
	}
}
