// arcX gl-1: the shadow check for a grouped LIMIT / OFFSET without ORDER BY.
//
// SQL leaves the rows of an unordered LIMIT to the engine, and DuckDB's pick changes
// from run to run, so no exact-match comparison exists. What SQL does promise is
// checkable, at any scale:
//   - the row COUNT equals DuckDB's (counted from the user query's own result);
//   - every returned group is a real group with the right aggregates, and no group
//     repeats — checked by re-aggregating ONLY the returned keys.
//
// The key-targeted query binds every key value as a parameter: its SQL text depends
// only on validated column positions and on which keys are NULL, never on a value, so
// no data reaches the SQL text. The form is an OR of ANDs over the engine SQL wrapped in
// a derived table, the one form the adversarial found both correct and pushed below the
// aggregate on DuckDB 1.5.6 and 2.0 (`IN (VALUES …)` drops NULL keys; a JOIN on
// `IS NOT DISTINCT FROM` builds every group). Plan:
// arcX docs/2026-12-25-grouped-limit-unordered.md.

package arcxrouter

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
)

// memberVerifyMaxKeys caps the keys one membership check binds: LIMIT may be up to
// 2³¹−1, and an OFFSET without LIMIT returns every group past it. Past the cap the
// check is a skip_cap, never a verdict.
const memberVerifyMaxKeys = 1000

// memberQuery builds the key-targeted verification query over `base` — the engine SQL
// with no LIMIT / OFFSET, reading with union_by_name — for the groups in `rec`.
// keyCols are the key columns' select positions; bucketCols the subset that are a time
// bucket (compared as epoch µs). ok=false when a key value has a type the check cannot
// bind (the caller skips).
func memberQuery(base string, nItems int, keyCols []int, bucketCols map[int]bool, rec arrow.Record) (string, []any, bool) {
	if nItems < 1 || rec.NumRows() < 1 || len(keyCols) == 0 {
		return "", nil, false
	}
	var b strings.Builder
	b.WriteString("SELECT * FROM (")
	b.WriteString(base)
	b.WriteString(") AS arcx_member(")
	for i := 0; i < nItems; i++ {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString("c")
		b.WriteString(strconv.Itoa(i + 1))
	}
	b.WriteString(") WHERE ")
	args := make([]any, 0, int(rec.NumRows())*len(keyCols))
	for r := 0; r < int(rec.NumRows()); r++ {
		if r > 0 {
			b.WriteString(" OR ")
		}
		b.WriteByte('(')
		for j, kc := range keyCols {
			if kc < 0 || kc >= int(rec.NumCols()) || kc >= nItems {
				return "", nil, false
			}
			if j > 0 {
				b.WriteString(" AND ")
			}
			col := "c" + strconv.Itoa(kc+1)
			v, isNull, ok := keyArg(rec.Column(kc), r, bucketCols[kc])
			if !ok {
				return "", nil, false
			}
			switch {
			case isNull:
				b.WriteString(col + " IS NULL")
			case bucketCols[kc]:
				b.WriteString("epoch_us(" + col + ") = ?")
				args = append(args, v)
			default:
				b.WriteString(col + " = ?")
				args = append(args, v)
			}
		}
		b.WriteByte(')')
	}
	return b.String(), args, true
}

// keyArg is the bound value of one key cell: integers as int64 (DuckDB compares a
// SMALLINT / INTEGER / BIGINT column with an int64 parameter correctly — probed through
// the duckdb-go driver), strings and Booleans as themselves, a bucket timestamp as its
// epoch µs. Any other type (a float key — which the engine does not group on) is not
// bound: ok=false.
func keyArg(col arrow.Array, i int, bucket bool) (v any, isNull, ok bool) {
	if col.IsNull(i) {
		return nil, true, true
	}
	switch a := col.(type) {
	case *array.Int64:
		return a.Value(i), false, true
	case *array.Int32:
		return int64(a.Value(i)), false, true
	case *array.Int16:
		return int64(a.Value(i)), false, true
	case *array.Uint16:
		return int64(a.Value(i)), false, true
	case *array.Uint32:
		return int64(a.Value(i)), false, true
	case *array.String:
		return a.Value(i), false, true
	case *array.Boolean:
		return a.Value(i), false, true
	case *array.Timestamp:
		if !bucket {
			return nil, false, false
		}
		unit := a.DataType().(*arrow.TimestampType).Unit
		if unit != arrow.Microsecond {
			return nil, false, false
		}
		return int64(a.Value(i)), false, true
	default:
		return nil, false, false
	}
}

// memberDiff is the membership verdict once the counts and the targeted oracle are
// in: "" (verified), a mismatch, or a skip. arcxRows/duckRows are the two row counts;
// targeted is the comparator's result for arcx's rows against the key-targeted
// oracle (compareGrouped), which fails on a group DuckDB lacks, a wrong cell, or a
// repeated key (one oracle row, two arcx rows).
func memberDiff(arcxRows, duckRows int, targeted string) string {
	if arcxRows != duckRows {
		return fmt.Sprintf("unordered LIMIT: arcx returned %d groups, DuckDB %d", arcxRows, duckRows)
	}
	if targeted != "" && !strings.HasPrefix(targeted, skipPrefix) &&
		!strings.HasPrefix(targeted, "argdiff:") && !strings.HasPrefix(targeted, "oraclediff:") {
		return "unordered LIMIT membership: " + targeted
	}
	return targeted
}
