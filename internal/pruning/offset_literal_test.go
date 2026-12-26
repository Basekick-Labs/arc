package pruning

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/basekick-labs/arc/internal/storage"
)

// rt-1b: a literal with a UTC offset bounds by both instants DuckDB may read
// it as. A TIMESTAMPTZ column applies the offset, a naive TIMESTAMP column
// drops it, and an explicit cast reverses that, so a start takes the earlier
// instant and an end the later one.

func mustUS(t *testing.T, s string) time.Time {
	t.Helper()
	v, err := time.Parse("2006-01-02 15:04:05.999999", s)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

// The engine's subset: Z, ±HH, ±HHMM, ±HH:MM after HH:MM:SS[.f{1,6}], T or a
// space between date and clock.
func TestLiteralSpanSubset(t *testing.T) {
	for _, c := range []struct{ lit, lo, hi string }{
		{"2024-01-01T10:00:00Z", "2024-01-01 10:00:00", "2024-01-01 10:00:00"},
		{"2024-01-01 10:00:00Z", "2024-01-01 10:00:00", "2024-01-01 10:00:00"},
		{"2024-01-01T10:00:00+01:00", "2024-01-01 09:00:00", "2024-01-01 10:00:00"},
		{"2024-01-01 10:00:00+01:00", "2024-01-01 09:00:00", "2024-01-01 10:00:00"},
		{"2024-01-01T10:00:00+01", "2024-01-01 09:00:00", "2024-01-01 10:00:00"},
		{"2024-01-01T10:00:00+0130", "2024-01-01 08:30:00", "2024-01-01 10:00:00"},
		{"2024-01-01T10:00:00-03:00", "2024-01-01 10:00:00", "2024-01-01 13:00:00"},
		{"2024-01-01T05:30:00+05:30", "2024-01-01 00:00:00", "2024-01-01 05:30:00"},
		{"2024-01-01T00:30:00+01:00", "2023-12-31 23:30:00", "2024-01-01 00:30:00"},
		{"2023-12-31T23:30:00-01:00", "2023-12-31 23:30:00", "2024-01-01 00:30:00"},
		{"2024-01-01T10:00:00.5+01:00", "2024-01-01 09:00:00.5", "2024-01-01 10:00:00.5"},
		{"2024-01-01T10:00:00.123456-00:00", "2024-01-01 10:00:00.123456", "2024-01-01 10:00:00.123456"},
		{"2024-01-01T10:00:00+23:59", "2023-12-31 10:01:00", "2024-01-01 10:00:00"},
		{"2024-02-29T23:59:59.999999-01:00", "2024-02-29 23:59:59.999999", "2024-03-01 00:59:59.999999"},
	} {
		lo, hi, ok := literalSpan(c.lit)
		if !ok || !lo.Equal(mustUS(t, c.lo)) || !hi.Equal(mustUS(t, c.hi)) {
			t.Errorf("%s: span %v..%v ok=%v, want %s..%s", c.lit, lo, hi, ok, c.lo, c.hi)
		}
	}
}

// Outside the subset, an offset is not a bound and the query's range is not
// exact: DuckDB accepts several of these (+24:00, +01:00:30, a 7-digit
// fraction, HH:MM; 2.0 also a space before the offset on a naive column),
// but a reading the pruner cannot spell both ways must not narrow the read.
// So is a literal either instant of which falls outside years 0001-9999,
// whichever side it bounds.
func TestOffsetLiteralOutsideTheSubsetIsNotABound(t *testing.T) {
	now := time.Date(2026, 12, 26, 0, 0, 0, 0, time.UTC)
	for _, lit := range []string{
		"2024-01-01T10:00:00+24:00",
		"2024-01-01T10:00:00+01:60",
		"2024-01-01T10:00:00 +01:00",
		"2024-01-01T10:00:00.1234567+01:00",
		"2024-01-01T10:00:00+01:00:30",
		"2024-01-01T10:00+01:00",
		"2024-01-01t10:00:00+01:00",
		"2024-01-01T10:00:00+1",
		"2024-01-01T10:00:00+013000",
		"2024-01-01T24:00:00+01:00",
		"2024-02-30T10:00:00+01:00",
		"2024-01-01T10:00:00 UTC",
		"2024-01-01T10:00:00 Europe/Madrid",
	} {
		if _, _, ok := literalSpan(lit); ok {
			t.Errorf("%s: read as a bound", lit)
		}
		for _, w := range []string{"time >= '" + lit + "'", "time < '" + lit + "'", "'" + lit + "' <= time"} {
			q := "SELECT * FROM db.cpu WHERE " + w + " AND time < '2026-01-01T00:00:00Z'"
			b, ok := scanTimeBoundsAt(q, now)
			if !ok || b.exact || b.start != nil {
				t.Errorf("%s: bounds %+v ok=%v, want only the Z end and exact=false", q, b, ok)
			}
		}
	}
	// Year limits after widening, on both sides: the applied instant lies in
	// 1 BC or 10000 while the wall instant does not.
	for _, w := range []string{
		"time >= '0001-01-01T00:30:00+01:00'",
		"time < '0001-01-01T00:30:00+01:00'",
		"time >= '9999-12-31T23:30:00-01:00'",
		"time < '9999-12-31T23:30:00-01:00'",
		"time BETWEEN '0001-01-01T00:30:00+01:00' AND '0001-01-02T00:00:00Z'",
		"time BETWEEN '9999-12-31T00:00:00Z' AND '9999-12-31T23:30:00-01:00'",
	} {
		q := "SELECT * FROM db.cpu WHERE " + w
		if b, ok := scanTimeBoundsAt(q, now); ok {
			t.Errorf("%s: bounds %v..%v, want none", q, b.start, b.end)
		}
	}
}

// dgridCase is one query of the DuckDB-grounded grid: the range the pruner
// reads, and the earliest and latest row DuckDB keeps over a TIMESTAMPTZ and
// a naive TIMESTAMP column ("" when it keeps none).
type dgridCase struct {
	where              string
	start, end         string
	tzMin, tzMax       string
	naiveMin, naiveMax string
}

// dgridCases were produced by DuckDB v1.5.6 and v2.0.0 (the two oracle pins,
// identical output) over dgridSetup, with
//
//	SELECT min(c), max(c) FROM g WHERE <where with time replaced by c>
//
// for c = tz and c = nv; TestOffsetLiteralGridOracle re-derives them with the
// DuckDB Arc links. Every case mixes offsets with the shapes the scanner reads
// (negative offsets crossing midnight, the leap day's microsecond edges, a
// mixed Z/offset BETWEEN, the literal on the left, ::timestamp and TIMESTAMP
// casts, several starts).
var dgridCases = []dgridCase{
	{"time >= '2024-01-01T00:30:00-05:00' AND time < '2024-01-01T01:30:00-05:00'",
		"2024-01-01 00:30:00", "2024-01-01 06:30:00",
		"2024-01-01 05:30:00", "2024-01-01 06:29:59.999999", "2024-01-01 00:30:00", "2024-01-01 01:29:59.999999"},
	{"time >= '2024-01-01T00:30:00+05:00' AND time < '2024-01-01T01:30:00+05:00'",
		"2023-12-31 19:30:00", "2024-01-01 01:30:00",
		"2023-12-31 19:30:00", "2023-12-31 20:29:59.999999", "2024-01-01 00:30:00", "2024-01-01 01:29:59.999999"},
	{"time BETWEEN '2023-12-31T23:30:00Z' AND '2024-01-01T00:30:00-01:00'",
		"2023-12-31 23:30:00", "2024-01-01 01:30:00.000001",
		"2023-12-31 23:30:00", "2024-01-01 01:30:00", "2023-12-31 23:30:00", "2024-01-01 00:30:00"},
	{"time BETWEEN '2024-01-01T00:30:00+01:00' AND '2024-01-01T01:00:00Z'",
		"2023-12-31 23:30:00", "2024-01-01 01:00:00.000001",
		"2023-12-31 23:30:00", "2024-01-01 01:00:00", "2024-01-01 00:30:00", "2024-01-01 01:00:00"},
	{"time > '2024-02-29T23:59:59.999999-01:00' AND time <= '2024-03-01T00:00:00+0130'",
		"2024-02-29 23:59:59.999999", "2024-03-01 00:00:00.000001",
		"", "", "2024-03-01 00:00:00", "2024-03-01 00:00:00"},
	{"'2024-01-01T10:00:00+01' <= time AND '2024-01-01T12:00:00-0230' > time",
		"2024-01-01 09:00:00", "2024-01-01 14:30:00",
		"2024-01-01 09:00:00", "2024-01-01 14:29:59.999999", "2024-01-01 10:00:00", "2024-01-01 11:59:59.999999"},
	{"time >= '2024-01-01T10:00:00Z' AND time < '2024-01-01T10:30:00+01:00'",
		"2024-01-01 10:00:00", "2024-01-01 10:30:00",
		"", "", "2024-01-01 10:00:00", "2024-01-01 10:29:59.999999"},
	{"time >= '2024-01-01T10:00:00+01:00'::timestamp AND time < TIMESTAMP '2024-01-01T11:00:00-01:00'",
		"2024-01-01 09:00:00", "2024-01-01 12:00:00",
		"2024-01-01 10:00:00", "2024-01-01 10:59:59.999999", "2024-01-01 10:00:00", "2024-01-01 10:59:59.999999"},
	{"time >= '2024-01-01T10:00:00+01:00' AND time >= '2024-01-01T09:30:00Z' AND time < '2024-01-01T23:00:00-00:00'",
		"2024-01-01 09:30:00", "2024-01-01 23:00:00",
		"2024-01-01 09:30:00", "2024-01-01 22:59:59.999999", "2024-01-01 10:00:00", "2024-01-01 22:59:59.999999"},
}

// dgridSetup: every second of 36 hours from 2023-12-31 12:00 and from
// 2024-02-29 12:00, each also 1 µs before and after, as TIMESTAMPTZ (tz) and
// naive TIMESTAMP (nv).
const dgridSetup = `CREATE TABLE g AS SELECT (b + to_microseconds(d))::TIMESTAMPTZ tz, (b + to_microseconds(d))::TIMESTAMP nv
FROM (SELECT * FROM (VALUES (TIMESTAMP '2023-12-31 12:00:00'), (TIMESTAMP '2024-02-29 12:00:00')) b(b)),
     (SELECT s*1000000 + e AS d FROM range(0, 129600) r(s), (VALUES (-1), (0), (1)) e(e))`

// Every row DuckDB keeps, on either column type, lies inside the range the
// pruner reads for the same WHERE.
func TestOffsetLiteralGridRowsLieInsideTheRange(t *testing.T) {
	now := time.Date(2026, 12, 26, 0, 0, 0, 0, time.UTC)
	for _, c := range dgridCases {
		q := "SELECT count(*) FROM m WHERE " + c.where
		b, ok := scanTimeBoundsAt(q, now)
		if !ok || b.start == nil || b.end == nil || !b.exact {
			t.Fatalf("%s: bounds %+v ok=%v", c.where, b, ok)
		}
		if !b.start.Equal(mustUS(t, c.start)) || !b.end.Equal(mustUS(t, c.end)) {
			t.Errorf("%s: range %v..%v, want %s..%s", c.where, b.start, b.end, c.start, c.end)
		}
		for _, mm := range [][2]string{{c.tzMin, c.tzMax}, {c.naiveMin, c.naiveMax}} {
			if mm[0] == "" {
				continue // DuckDB keeps no row of this column type
			}
			lo, hi := mustUS(t, mm[0]), mustUS(t, mm[1])
			if lo.Before(*b.start) || !hi.Before(*b.end) {
				t.Errorf("%s: DuckDB keeps %s..%s, outside the range %v..%v", c.where, mm[0], mm[1], b.start, b.end)
			}
		}
	}
}

// offsetLit is an RFC3339 literal with a ±HH:MM offset, for the controls.
var offsetLit = regexp.MustCompile(`'(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})([+-]\d{2}:\d{2})'`)

// readingOnly rewrites every offset literal in where to the Z spelling of one
// reading: the rule a pruner that knew only that reading would apply.
func readingOnly(t *testing.T, where string, applied bool) string {
	t.Helper()
	return offsetLit.ReplaceAllStringFunc(where, func(s string) string {
		g := offsetLit.FindStringSubmatch(s)
		if !applied {
			return "'" + g[1] + "Z'"
		}
		v, err := time.Parse(time.RFC3339, g[1]+g[2])
		if err != nil {
			t.Fatal(err)
		}
		return "'" + v.UTC().Format("2006-01-02T15:04:05Z") + "'"
	})
}

// offsetTree writes one file into each hourly partition (Y/M/D/H) under a
// fresh db/cpu and returns the pruner over it and the measurement glob.
func offsetTree(t *testing.T, parts ...string) (*PartitionPruner, string, string) {
	t.Helper()
	root := t.TempDir()
	for _, part := range parts {
		dir := filepath.Join(append([]string{root, "db", "cpu"}, strings.Split(part, "/")...)...)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "a.parquet"), []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	backend, err := storage.NewLocalBackend(root, zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	p := NewPartitionPruner(zerolog.Nop())
	p.SetStorageBackend(backend)
	return p, filepath.Join(root, "db", "cpu", "**", "*.parquet"), root
}

// Each tree holds the partition DuckDB reads matching rows from under one
// reading (the applied hour for a TIMESTAMPTZ column, the wall hour for a
// naive one or under a ::timestamp cast) and two decoys outside both. The
// widened range reads the partition and leaves the decoys out; it never
// proves the range empty. The control runs the same tree with each literal
// rewritten to the reading the case does not hold rows in: that rule leaves
// the partition out.
func TestOffsetLiteralTreesKeepEveryReading(t *testing.T) {
	const early, late = "2025/12/30/12", "2026/01/03/12"
	cases := []struct {
		name, part, where string
		extra             []string // partitions the control needs to read instead
		dropBy            string   // "applied", "wall", or "" (neither reading alone drops it)
		lateIn            bool     // an open end reads the late decoy too
		// endOnly: an open start exceeds the path cap and reads the whole
		// measurement (ExtractTimeRangeAt); only the end is checked.
		endOnly string
	}{
		{name: "applied hour", part: "2026/01/01/05", dropBy: "wall",
			where: "time >= '2026-01-01T00:30:00-05:00' AND time < '2026-01-01T01:00:00-05:00'"},
		{name: "wall hour", part: "2026/01/01/00", dropBy: "applied",
			where: "time >= '2026-01-01T00:30:00-05:00' AND time < '2026-01-01T01:00:00-05:00'"},
		{name: "applied hour crosses the year", part: "2025/12/31/23", dropBy: "wall",
			where: "time >= '2026-01-01T00:30:00+01:00' AND time < '2026-01-01T00:45:00+01:00'"},
		{name: "wall hour, applied in the year before", part: "2026/01/01/00", dropBy: "applied",
			where: "time >= '2026-01-01T00:30:00+01:00' AND time < '2026-01-01T00:45:00+01:00'"},
		{name: "mixed Z/offset, applied end", part: "2025/12/31/23", dropBy: "",
			where: "time >= '2025-12-31T23:00:00Z' AND time < '2026-01-01T00:15:00+01:00'"},
		{name: "mixed Z/offset, wall end", part: "2026/01/01/00", dropBy: "applied",
			where: "time >= '2025-12-31T23:00:00Z' AND time < '2026-01-01T00:15:00+01:00'"},
		{name: "start only", part: "2026/01/01/03", dropBy: "wall", lateIn: true,
			where: "time >= '2026-01-01T04:30:00+05:00'"},
		{name: "end only", part: "2026/01/01/05", endOnly: "2026-01-01 06:00:00",
			where: "time < '2026-01-01T01:00:00-05:00'"},
		{name: "literal on the left", part: "2026/01/01/05", dropBy: "wall",
			where: "'2026-01-01T01:00:00-05:00' > time AND '2026-01-01T00:30:00-05:00' <= time"},
		{name: "BETWEEN, applied end", part: "2026/01/01/01", dropBy: "wall", extra: []string{"2026/01/01/00"},
			where: "time BETWEEN '2026-01-01T00:30:00Z' AND '2026-01-01T00:30:00-01:00'"},
		{name: "::timestamp cast reads the wall hour", part: "2026/01/01/10", dropBy: "applied",
			where: "time >= '2026-01-01T10:00:00+01:00'::timestamp AND time < '2026-01-01T10:30:00+01:00'::timestamp"},
	}
	run := func(t *testing.T, parts []string, where string) (string, bool, bool, string) {
		t.Helper()
		p, glob, root := offsetTree(t, parts...)
		ctx, _ := WithVolatileResult(context.Background())
		path, optimized, empty := p.OptimizeTablePathVerdict(ctx, glob, "SELECT v FROM db.cpu WHERE "+where)
		return strings.ReplaceAll(fmt.Sprint(path), root, "<root>"), optimized, empty, strings.ReplaceAll(glob, root, "<root>")
	}
	for _, c := range cases {
		parts := append([]string{early, late, c.part}, c.extra...)
		path, optimized, empty, glob := run(t, parts, c.where)
		if c.endOnly != "" {
			tr := ExtractTimeRangeAt("SELECT v FROM db.cpu WHERE "+c.where, time.Now())
			if empty || path != glob || tr == nil || !tr.StartAssumed || !tr.End.Equal(mustUS(t, c.endOnly)) {
				t.Errorf("%s: empty=%v path=%s range=%+v, want the whole measurement and an end at %s", c.name, empty, path, tr, c.endOnly)
			}
			continue
		}
		if empty || !optimized || !strings.Contains(path, c.part) {
			t.Errorf("%s: empty=%v optimized=%v path=%s: the partition %s is left out", c.name, empty, optimized, path, c.part)
		}
		if strings.Contains(path, early) || strings.Contains(path, late) != c.lateIn {
			t.Errorf("%s: path=%s: a decoy outside both readings is read (or an open side's is not)", c.name, path)
		}
		if c.dropBy == "" {
			continue
		}
		narrow := readingOnly(t, c.where, c.dropBy == "applied")
		if narrow == c.where {
			t.Fatalf("%s: the control rewrote nothing", c.name)
		}
		path, _, empty, glob = run(t, parts, narrow)
		if !empty && (path == glob || strings.Contains(path, c.part)) {
			t.Errorf("%s: control %q kept the partition (empty=%v path=%s): the case does not tell the rules apart", c.name, narrow, empty, path)
		}
	}
	// In neither reading: no partition is read, and the range is proven empty
	// (offset literals now reach the proof).
	path, optimized, empty, _ := run(t, []string{early, late}, "time >= '2026-01-01T00:30:00-05:00' AND time < '2026-01-01T01:00:00-05:00'")
	if !empty || optimized {
		t.Errorf("a range neither reading holds a partition in: empty=%v optimized=%v path=%s", empty, optimized, path)
	}
}
