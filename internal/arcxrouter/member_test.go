// arcX gl-1 companion: the membership check's query builder and verdict, and the
// recognizer admitting a grouped LIMIT / OFFSET without ORDER BY. Untagged, so Arc CI
// runs it.

package arcxrouter

import (
	"reflect"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

// memberRec builds a (UserID BIGINT, SearchPhrase VARCHAR, n BIGINT) record; a nil
// pointer is a NULL key.
func memberRec(t *testing.T, users []*int64, phrases []*string) arrow.Record {
	t.Helper()
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "UserID", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "SearchPhrase", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "n", Type: arrow.PrimitiveTypes.Int64},
	}, nil)
	b := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer b.Release()
	for i := range users {
		if users[i] == nil {
			b.Field(0).(*array.Int64Builder).AppendNull()
		} else {
			b.Field(0).(*array.Int64Builder).Append(*users[i])
		}
		if phrases[i] == nil {
			b.Field(1).(*array.StringBuilder).AppendNull()
		} else {
			b.Field(1).(*array.StringBuilder).Append(*phrases[i])
		}
		b.Field(2).(*array.Int64Builder).Append(int64(i))
	}
	return b.NewRecord()
}

func i64(v int64) *int64   { return &v }
func str(v string) *string { return &v }

// mq builds the membership query for every row of rec (record → key tuples → SQL).
func mq(base string, nItems int, keyCols []int, buckets map[int]bool, rec arrow.Record) (string, []any, bool) {
	rows, _ := pickRows(int(rec.NumRows()))
	keys, ok := recordKeys(rec, keyCols, buckets, rows)
	if !ok {
		return "", nil, false
	}
	return memberQuery(base, nItems, keyCols, buckets, keys)
}

const memberBase = "SELECT UserID, SearchPhrase, count(*) FROM read_parquet(['/p.parquet'], union_by_name=true) GROUP BY 1, 2"

// The SQL text depends only on positions and on which keys are NULL — never on a
// value — so no data ever reaches the SQL text (tech-lead ask: nobody regresses to
// rendering values). Two different value sets with the same NULL pattern give
// byte-identical SQL; only the bound arguments differ.
func TestMemberQueryTextIndependentOfValues(t *testing.T) {
	a := memberRec(t, []*int64{i64(1), nil, i64(3)}, []*string{str("x"), str("y"), nil})
	defer a.Release()
	b := memberRec(t, []*int64{i64(-9223372036854775807), nil, i64(42)},
		[]*string{str("'; DROP TABLE t; --"), str("é"), nil})
	defer b.Release()
	qa, argsA, okA := mq(memberBase, 3, []int{0, 1}, nil, a)
	qb, argsB, okB := mq(memberBase, 3, []int{0, 1}, nil, b)
	if !okA || !okB {
		t.Fatal("both must build")
	}
	if qa != qb {
		t.Fatalf("SQL text depends on values:\n%s\n%s", qa, qb)
	}
	want := "SELECT * FROM (" + memberBase + ") AS arcx_member(c1, c2, c3) WHERE " +
		"(c1 = ? AND c2 = ?) OR (c1 IS NULL AND c2 = ?) OR (c1 = ? AND c2 IS NULL)"
	if qa != want {
		t.Fatalf("query\n got %s\nwant %s", qa, want)
	}
	if !reflect.DeepEqual(argsA, []any{int64(1), "x", "y", int64(3)}) {
		t.Fatalf("args A = %#v", argsA)
	}
	if !reflect.DeepEqual(argsB, []any{int64(-9223372036854775807), "'; DROP TABLE t; --", "é", int64(42)}) {
		t.Fatalf("args B = %#v", argsB)
	}
	for _, v := range []string{"DROP", "é", "42"} {
		if strings.Contains(qb, v) {
			t.Fatalf("a value (%q) reached the SQL text: %s", v, qb)
		}
	}
	// A different NULL pattern is a different text (that is the only thing it encodes).
	c := memberRec(t, []*int64{i64(1), i64(2), i64(3)}, []*string{str("x"), str("y"), nil})
	defer c.Release()
	if qc, _, _ := mq(memberBase, 3, []int{0, 1}, nil, c); qc == qa {
		t.Fatal("a different NULL pattern must change the text")
	}
}

func TestMemberQueryTypesAndBuckets(t *testing.T) {
	mk := func(dt arrow.DataType, app func(array.Builder)) arrow.Record {
		schema := arrow.NewSchema([]arrow.Field{
			{Name: "k", Type: dt, Nullable: true},
			{Name: "n", Type: arrow.PrimitiveTypes.Int64},
		}, nil)
		b := array.NewRecordBuilder(memory.DefaultAllocator, schema)
		defer b.Release()
		app(b.Field(0))
		b.Field(1).(*array.Int64Builder).Append(1)
		return b.NewRecord()
	}
	base := "SELECT k, count(*) FROM read_parquet(['/p.parquet'], union_by_name=true) GROUP BY 1"
	for name, c := range map[string]struct {
		dt   arrow.DataType
		app  func(array.Builder)
		want any
	}{
		"int16":  {arrow.PrimitiveTypes.Int16, func(b array.Builder) { b.(*array.Int16Builder).Append(-7) }, int64(-7)},
		"int32":  {arrow.PrimitiveTypes.Int32, func(b array.Builder) { b.(*array.Int32Builder).Append(1 << 30) }, int64(1 << 30)},
		"uint16": {arrow.PrimitiveTypes.Uint16, func(b array.Builder) { b.(*array.Uint16Builder).Append(65535) }, int64(65535)},
		"uint32": {arrow.PrimitiveTypes.Uint32, func(b array.Builder) { b.(*array.Uint32Builder).Append(4294967295) }, int64(4294967295)},
		"bool":   {arrow.FixedWidthTypes.Boolean, func(b array.Builder) { b.(*array.BooleanBuilder).Append(true) }, true},
	} {
		r := mk(c.dt, c.app)
		q, args, ok := mq(base, 2, []int{0}, nil, r)
		r.Release()
		if !ok || !strings.HasSuffix(q, "WHERE (c1 = ?)") || !reflect.DeepEqual(args, []any{c.want}) {
			t.Fatalf("%s: (%q, %#v, %t)", name, q, args, ok)
		}
	}
	// A time-bucket key compares as epoch µs.
	ts := &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}
	r := mk(ts, func(b array.Builder) { b.(*array.TimestampBuilder).Append(arrow.Timestamp(1_700_000_000_000_000)) })
	q, args, ok := mq(base, 2, []int{0}, map[int]bool{0: true}, r)
	r.Release()
	if !ok || !strings.HasSuffix(q, "WHERE (epoch_us(c1) = ?)") || !reflect.DeepEqual(args, []any{int64(1_700_000_000_000_000)}) {
		t.Fatalf("bucket: (%q, %#v, %t)", q, args, ok)
	}
	// A float key, or a timestamp that is not the bucket, is not bound: the caller skips.
	r = mk(arrow.PrimitiveTypes.Float64, func(b array.Builder) { b.(*array.Float64Builder).Append(1.5) })
	if _, _, ok := mq(base, 2, []int{0}, nil, r); ok {
		t.Fatal("a float key must not bind")
	}
	r.Release()
	r = mk(ts, func(b array.Builder) { b.(*array.TimestampBuilder).Append(1) })
	if _, _, ok := mq(base, 2, []int{0}, nil, r); ok {
		t.Fatal("a non-bucket timestamp key must not bind")
	}
	r.Release()
}

func TestMemberDiff(t *testing.T) {
	if got := memberDiff(10, 10, ""); got != "" {
		t.Fatalf("verified: %q", got)
	}
	if got := memberDiff(10, 9, ""); !strings.Contains(got, "arcx returned 10 groups, DuckDB 9") {
		t.Fatalf("count: %q", got)
	}
	if got := memberDiff(3, 3, "grouped row 1 differs"); !strings.HasPrefix(got, "unordered LIMIT membership: ") {
		t.Fatalf("targeted mismatch: %q", got)
	}
	for _, pass := range []string{skipPrefix + "x", "argdiff: y", "oraclediff: z"} {
		if got := memberDiff(3, 3, pass); got != pass {
			t.Fatalf("%q must pass through, got %q", pass, got)
		}
	}
}

// ClickBench Q18 and the other unordered windows route; the unstable-HAVING rule still
// refuses any cut.
func TestUnorderedLimitRecognized(t *testing.T) {
	for _, c := range []struct {
		sql      string
		limit    int
		hasLimit bool
		offset   int64
	}{
		{"SELECT UserID, SearchPhrase, COUNT(*) FROM hits GROUP BY UserID, SearchPhrase LIMIT 10", 10, true, 0},
		{"SELECT host, count(*) FROM cpu GROUP BY host OFFSET 3", 0, false, 3},
		{"SELECT host, count(*) FROM cpu WHERE x > 1 GROUP BY host LIMIT 5 OFFSET 2", 5, true, 2},
		{"SELECT host, count(*) FROM cpu GROUP BY host HAVING count(*) > 2 LIMIT 0", 0, true, 0},
	} {
		m, ok := eligibleShape(c.sql)
		if !ok || m.shape != ShapeScanAggGrouped || len(m.orderKeys) != 0 ||
			m.limit != c.limit || m.hasLimit != c.hasLimit || m.offset != c.offset {
			t.Fatalf("%s: ok=%t shape=%q keys=%v limit=%d/%t offset=%d", c.sql, ok, m.shape, m.orderKeys, m.limit, m.hasLimit, m.offset)
		}
	}
	for _, sql := range []string{
		"SELECT host FROM cpu GROUP BY host HAVING arg_max(x, time) * 2 > 1 LIMIT 3",
		"SELECT host FROM cpu GROUP BY host HAVING arg_max(x, time) * 2 > 1 OFFSET 1",
	} {
		if m, ok := eligibleShape(sql); ok && m.shape == ShapeScanAggGrouped {
			t.Fatalf("must not match: %s", sql)
		}
	}
}
