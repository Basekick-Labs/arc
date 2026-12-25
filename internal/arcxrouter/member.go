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
	"github.com/apache/arrow-go/v18/arrow/memory"
)

// memberVerifyMaxKeys caps the keys one key-targeted query binds. Its cost is rows
// scanned × keys (DuckDB pushes the OR into the scan), so the cap keeps it far from the
// verification timeout on large data. Past it, verifyMembership still checks the full
// count and every key's uniqueness, verifies a stride sample of this many rows, and
// reports a skip_cap — never a match on partial evidence.
const memberVerifyMaxKeys = 100

// strideRows picks k row indices spread evenly over n rows (k < n): under gm-3 key
// passes the first rows all come from pass 0, so a prefix would never sample the later
// passes, where a pass-specific bug would show.
func strideRows(n, k int) []int {
	out := make([]int, k)
	for i := range out {
		out[i] = i * n / k
	}
	return out
}

// takeRows copies the given rows of rec into a new record (rows are few: ≤ the cap).
func takeRows(rec arrow.Record, rows []int) (arrow.Record, error) {
	cols := make([]arrow.Array, rec.NumCols())
	release := func() {
		for _, c := range cols {
			if c != nil {
				c.Release()
			}
		}
	}
	for c := range cols {
		parts := make([]arrow.Array, len(rows))
		for j, r := range rows {
			parts[j] = array.NewSlice(rec.Column(c), int64(r), int64(r+1))
		}
		cat, err := array.Concatenate(parts, memory.DefaultAllocator)
		for _, p := range parts {
			p.Release()
		}
		if err != nil {
			release()
			return nil, err
		}
		cols[c] = cat
	}
	out := array.NewRecord(rec.Schema(), cols, int64(len(rows)))
	release()
	return out, nil
}

// memberKey is one bound key cell of a membership query: a value, or NULL.
type memberKey struct {
	v    any
	null bool
}

// pickRows chooses which of n rows a membership query binds: all of them up to
// memberVerifyMaxKeys, else a stride sample (sampled=true).
func pickRows(n int) (rows []int, sampled bool) {
	if n <= memberVerifyMaxKeys {
		rows = make([]int, n)
		for i := range rows {
			rows[i] = i
		}
		return rows, false
	}
	return strideRows(n, memberVerifyMaxKeys), true
}

// recordKeys reads the key tuples of the given rows of an arcx record. ok=false when a
// key value has a type the check cannot bind (the caller skips).
func recordKeys(rec arrow.Record, keyCols []int, bucketCols map[int]bool, rows []int) ([][]memberKey, bool) {
	for _, kc := range keyCols {
		if kc < 0 || kc >= int(rec.NumCols()) {
			return nil, false
		}
	}
	out := make([][]memberKey, len(rows))
	for i, r := range rows {
		if r < 0 || r >= int(rec.NumRows()) {
			return nil, false
		}
		out[i] = make([]memberKey, len(keyCols))
		for j, kc := range keyCols {
			v, isNull, ok := keyArg(rec.Column(kc), r, bucketCols[kc])
			if !ok {
				return nil, false
			}
			out[i][j] = memberKey{v: v, null: isNull}
		}
	}
	return out, true
}

// memberQuery builds the key-targeted verification query over `base` — the engine SQL
// with no LIMIT / OFFSET, reading with union_by_name — for the given key tuples (one
// per row, in keyCols order). keyCols are the key columns' select positions;
// bucketCols the subset that are a time bucket (compared as epoch µs). The SQL text
// depends only on the positions and on which keys are NULL: every value is a bound
// parameter.
func memberQuery(base string, nItems int, keyCols []int, bucketCols map[int]bool, keys [][]memberKey) (string, []any, bool) {
	if nItems < 1 || len(keys) == 0 || len(keyCols) == 0 {
		return "", nil, false
	}
	names := make([]string, len(keyCols))
	for j, kc := range keyCols {
		if kc < 0 || kc >= nItems {
			return "", nil, false
		}
		names[j] = "c" + strconv.Itoa(kc+1)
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
	args := make([]any, 0, len(keys)*len(keyCols))
	for r, tuple := range keys {
		if len(tuple) != len(keyCols) {
			return "", nil, false
		}
		if r > 0 {
			b.WriteString(" OR ")
		}
		b.WriteByte('(')
		for j, k := range tuple {
			if j > 0 {
				b.WriteString(" AND ")
			}
			switch {
			case k.null:
				b.WriteString(names[j] + " IS NULL")
			case bucketCols[keyCols[j]]:
				b.WriteString("epoch_us(" + names[j] + ") = ?")
				args = append(args, k.v)
			default:
				b.WriteString(names[j] + " = ?")
				args = append(args, k.v)
			}
		}
		b.WriteByte(')')
	}
	return b.String(), args, true
}

// keyArg is the bound value of one key cell: integers as int64 (DuckDB compares a
// SMALLINT / INTEGER / BIGINT column with an int64 parameter correctly — probed through
// the duckdb-go driver), strings as themselves, a bucket timestamp as its epoch µs. Any
// other type (a float key — which the engine does not group on) is not bound: ok=false.
// The Uint32 and Boolean arms are defensive: the comparator's key decoder rejects those
// key types first today, so such a run is a host skip before it gets here.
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
// in: "" (verified), a mismatch, or a WARN-class / skip result passed through
// unchanged (argdiff, oraclediff, skip:). arcxRows/duckRows are the two row counts;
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
