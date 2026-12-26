package arcxrouter

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/basekick-labs/arc/internal/pruning"
	"github.com/rs/zerolog"
)

// rtNow is the pinned instant of the grammar tests: a month end, so a month
// interval clamps, with a microsecond fraction that must survive.
var rtNow = time.Date(2026, 3, 31, 10, 30, 0, 123456000, time.UTC)

func TestRelativeTimeGrammarAccepts(t *testing.T) {
	leap := time.Date(2024, 2, 29, 12, 0, 0, 0, time.UTC)
	for _, c := range []struct {
		now  time.Time
		pred string
		want []string
	}{
		{rtNow, "time > now() - INTERVAL '1 hour'", []string{"2026-03-31T09:30:00.123456Z"}},
		{rtNow, "time >= now() - INTERVAL 30 DAY", []string{"2026-03-01T10:30:00.123456Z"}},
		{rtNow, "time <= now()", []string{"2026-03-31T10:30:00.123456Z"}},
		{rtNow, "time = now()", []string{"2026-03-31T10:30:00.123456Z"}},
		{rtNow, "time < NOW ( )", []string{"2026-03-31T10:30:00.123456Z"}},
		{rtNow, "time >= now() - INTERVAL '2 days'", []string{"2026-03-29T10:30:00.123456Z"}},
		{rtNow, "TIME >= NoW() - interval '2 Days'", []string{"2026-03-29T10:30:00.123456Z"}},
		// All-caps plurals: the pruner read none of these before rt-1a.
		{rtNow, "time >= now() - INTERVAL 30 DAYS", []string{"2026-03-01T10:30:00.123456Z"}},
		{rtNow, "time >= now() - INTERVAL '2 HOURS'", []string{"2026-03-31T08:30:00.123456Z"}},
		{rtNow, "time >= now() - INTERVAL 90 SECONDS", []string{"2026-03-31T10:28:30.123456Z"}},
		{rtNow, "time >= now() - INTERVAL '5 MINUTES'", []string{"2026-03-31T10:25:00.123456Z"}},
		{rtNow, "time >= now() - INTERVAL 2 WEEKS", []string{"2026-03-17T10:30:00.123456Z"}},
		{rtNow, "time >= now() - INTERVAL '1 week'", []string{"2026-03-24T10:30:00.123456Z"}},
		// Month arithmetic clamps to the target month's last day, as DuckDB's.
		{rtNow, "time >= now() - INTERVAL '1 month'", []string{"2026-02-28T10:30:00.123456Z"}},
		{rtNow, "time < now() + INTERVAL 1 MONTH", []string{"2026-04-30T10:30:00.123456Z"}},
		{rtNow, "time >= now() - INTERVAL 13 MONTHS", []string{"2025-02-28T10:30:00.123456Z"}},
		{leap, "time >= now() - INTERVAL '12 months'", []string{"2023-02-28T12:00:00.000000Z"}},
		{leap, "time < now() + INTERVAL '1 day'", []string{"2024-03-01T12:00:00.000000Z"}},
		{leap, "time >= now() - INTERVAL 48 MONTHS", []string{"2020-02-29T12:00:00.000000Z"}},
		{rtNow, "time >= now() - INTERVAL '0 days'", []string{"2026-03-31T10:30:00.123456Z"}},
		{rtNow, "time >= now() - INTERVAL '30days'", []string{"2026-03-01T10:30:00.123456Z"}},
		{rtNow, "time >= now() - INTERVAL 30DAY", []string{"2026-03-01T10:30:00.123456Z"}},
		{rtNow, "time < now() + INTERVAL '1 hour'", []string{"2026-03-31T11:30:00.123456Z"}},
		{rtNow, "time BETWEEN now() - INTERVAL '1 day' AND now()", []string{"2026-03-30T10:30:00.123456Z", "2026-03-31T10:30:00.123456Z"}},
		{rtNow, "time BETWEEN '2026-01-01T00:00:00Z' AND now()", []string{"2026-03-31T10:30:00.123456Z"}},
		{rtNow, "host = 'a' AND time > now() - INTERVAL '1 hour' AND time < now()", []string{"2026-03-31T09:30:00.123456Z", "2026-03-31T10:30:00.123456Z"}},
	} {
		q := "SELECT time, v FROM cpu WHERE " + c.pred
		m, ok := eligibleShapeAt(q, c.now)
		if !ok {
			t.Errorf("should route: %s", q)
			continue
		}
		if strings.Join(m.nowLits, ",") != strings.Join(c.want, ",") {
			t.Errorf("%s: literals %q, want %q", q, m.nowLits, c.want)
		}
		for _, lit := range m.nowLits {
			if !engineTimestampLit.MatchString(lit) {
				t.Errorf("%s: %q is not the engine's timestamp literal", q, lit)
			}
		}
	}
}

func TestRelativeTimeGrammarRejects(t *testing.T) {
	for _, pred := range []string{
		// current_timestamp is not routed: DuckDB binds a column of that name
		// before the function. current_timestamp() is a DuckDB Catalog Error.
		"time > current_timestamp",
		"time >= current_timestamp - INTERVAL '2 days'",
		"TIME >= Current_Timestamp - interval '2 Days'",
		"time BETWEEN now() - INTERVAL '1 day' AND current_timestamp",
		"time > current_timestamp() - INTERVAL '1 hour'",
		"time > current_timestamp()",
		"time > now() - INTERVAL '1h'",
		"time > now() - INTERVAL '1 day 2 hours'",
		"time > now() - INTERVAL '1 day' - INTERVAL '1 hour'",
		"time > now() - INTERVAL '1 day' + INTERVAL '1 hour'",
		"time > now() - INTERVAL '1.5 hours'",
		"time > now() - INTERVAL 1.5 HOUR",
		"time > now() - INTERVAL '-2 hours'",
		"time > now() - INTERVAL -2 HOUR",
		"time > now() - INTERVAL '+2 hours'",
		"time > now() - INTERVAL '1 year'",
		"time > now() - INTERVAL 1 YEAR",
		"time > now() - INTERVAL '1' HOUR",
		"time > now() - INTERVAL '1000001 seconds'",
		"time > now() - INTERVAL '1 weeK'",    // Kelvin sign: Go folds it to k, DuckDB rejects it
		"time > now() - INTERVAL '1 ſeconds'", // long s
		// Outside years 0001-9999.
		"time > now() - INTERVAL '1000000 months'",
		"time < now() + INTERVAL 1000000 MONTHS",
		"time > now() * 2",
		"time > now() - 1",
		"time > now() -1",
		"time > now() - INTERVAL",
		"time > now() - INTERVAL 30",
		"time > now",
		"time > now(1)",
		"time != now()",
	} {
		q := "SELECT time, v FROM cpu WHERE " + pred
		if m, ok := eligibleShapeAt(q, rtNow); ok {
			t.Errorf("must decline: %s (literals %q)", q, m.nowLits)
		}
	}
	// No pinned instant: a now() bound declines.
	if _, ok := eligibleShapeAt("SELECT time, v FROM cpu WHERE time > now() - INTERVAL '1 hour'", time.Time{}); ok {
		t.Error("a zero instant must decline a now() bound")
	}
	// Not a time-column comparison: declines, as before rt-1a.
	for _, q := range []string{
		"SELECT time, v FROM cpu WHERE v > now()",
		"SELECT time, v FROM cpu WHERE now() > time",
		"SELECT time, v FROM cpu WHERE x + time > now()",
		"SELECT now(), v FROM cpu",
		"SELECT time, v FROM cpu WHERE time NOT BETWEEN now() - INTERVAL '1 day' AND now()",
	} {
		if m, ok := eligibleShapeAt(q, rtNow); ok {
			t.Errorf("must decline: %s (shape %s)", q, m.shape)
		}
	}
	// A query without now() is untouched.
	if m, ok := eligibleShapeAt("SELECT time, v FROM cpu WHERE time > '2026-01-01T00:00:00Z'", rtNow); !ok || m.nowLits != nil {
		t.Errorf("literal bound: ok=%v literals=%q", ok, m.nowLits)
	}
}

// rtDuckDB is what DuckDB returns for TIMESTAMPTZ '<pin>+00' <expr> under
// TimeZone UTC, formatted %Y-%m-%dT%H:%M:%S.%fZ: computed once from both
// oracles (.oracle/duckdb-v1.5.6 and duckdb-v2.0.0, identical) and pinned here.
var rtDuckDB = []struct{ pin, expr, want string }{
	{"2026-03-31 10:30:00.123456", ``, "2026-03-31T10:30:00.123456Z"},
	{"2026-03-31 10:30:00.123456", `- INTERVAL '1 hour'`, "2026-03-31T09:30:00.123456Z"},
	{"2026-03-31 10:30:00.123456", `- INTERVAL 30 DAY`, "2026-03-01T10:30:00.123456Z"},
	{"2026-03-31 10:30:00.123456", `- INTERVAL '2 days'`, "2026-03-29T10:30:00.123456Z"},
	{"2026-03-31 10:30:00.123456", `- INTERVAL '1 month'`, "2026-02-28T10:30:00.123456Z"},
	{"2026-03-31 10:30:00.123456", `+ INTERVAL '1 month'`, "2026-04-30T10:30:00.123456Z"},
	{"2026-03-31 10:30:00.123456", `- INTERVAL 12 MONTHS`, "2025-03-31T10:30:00.123456Z"},
	{"2026-03-31 10:30:00.123456", `+ INTERVAL '1 week'`, "2026-04-07T10:30:00.123456Z"},
	{"2026-03-31 10:30:00.123456", `- INTERVAL 2 WEEKS`, "2026-03-17T10:30:00.123456Z"},
	{"2026-03-31 10:30:00.123456", `- INTERVAL '90 MINUTES'`, "2026-03-31T09:00:00.123456Z"},
	{"2026-03-31 10:30:00.123456", `+ INTERVAL 3600 SECONDS`, "2026-03-31T11:30:00.123456Z"},
	{"2026-03-31 10:30:00.123456", `- INTERVAL '0 days'`, "2026-03-31T10:30:00.123456Z"},
	{"2026-03-31 10:30:00.123456", `+ INTERVAL 1 HOURS`, "2026-03-31T11:30:00.123456Z"},
	{"2026-03-31 10:30:00.123456", `- INTERVAL '30days'`, "2026-03-01T10:30:00.123456Z"},
	{"2026-03-31 10:30:00.123456", `- INTERVAL 13 MONTHS`, "2025-02-28T10:30:00.123456Z"},
	{"2026-03-31 10:30:00.123456", `+ INTERVAL '1000000 seconds'`, "2026-04-12T00:16:40.123456Z"},
	{"2024-02-29 23:59:59.999999", ``, "2024-02-29T23:59:59.999999Z"},
	{"2024-02-29 23:59:59.999999", `- INTERVAL '1 hour'`, "2024-02-29T22:59:59.999999Z"},
	{"2024-02-29 23:59:59.999999", `- INTERVAL 30 DAY`, "2024-01-30T23:59:59.999999Z"},
	{"2024-02-29 23:59:59.999999", `- INTERVAL '2 days'`, "2024-02-27T23:59:59.999999Z"},
	{"2024-02-29 23:59:59.999999", `- INTERVAL '1 month'`, "2024-01-29T23:59:59.999999Z"},
	{"2024-02-29 23:59:59.999999", `+ INTERVAL '1 month'`, "2024-03-29T23:59:59.999999Z"},
	{"2024-02-29 23:59:59.999999", `- INTERVAL 12 MONTHS`, "2023-02-28T23:59:59.999999Z"},
	{"2024-02-29 23:59:59.999999", `+ INTERVAL '1 week'`, "2024-03-07T23:59:59.999999Z"},
	{"2024-02-29 23:59:59.999999", `- INTERVAL 2 WEEKS`, "2024-02-15T23:59:59.999999Z"},
	{"2024-02-29 23:59:59.999999", `- INTERVAL '90 MINUTES'`, "2024-02-29T22:29:59.999999Z"},
	{"2024-02-29 23:59:59.999999", `+ INTERVAL 3600 SECONDS`, "2024-03-01T00:59:59.999999Z"},
	{"2024-02-29 23:59:59.999999", `- INTERVAL '0 days'`, "2024-02-29T23:59:59.999999Z"},
	{"2024-02-29 23:59:59.999999", `+ INTERVAL 1 HOURS`, "2024-03-01T00:59:59.999999Z"},
	{"2024-02-29 23:59:59.999999", `- INTERVAL '30days'`, "2024-01-30T23:59:59.999999Z"},
	{"2024-02-29 23:59:59.999999", `- INTERVAL 13 MONTHS`, "2023-01-29T23:59:59.999999Z"},
	{"2024-02-29 23:59:59.999999", `+ INTERVAL '1000000 seconds'`, "2024-03-12T13:46:39.999999Z"},
	{"2026-12-31 23:00:00.000001", ``, "2026-12-31T23:00:00.000001Z"},
	{"2026-12-31 23:00:00.000001", `- INTERVAL '1 hour'`, "2026-12-31T22:00:00.000001Z"},
	{"2026-12-31 23:00:00.000001", `- INTERVAL 30 DAY`, "2026-12-01T23:00:00.000001Z"},
	{"2026-12-31 23:00:00.000001", `- INTERVAL '2 days'`, "2026-12-29T23:00:00.000001Z"},
	{"2026-12-31 23:00:00.000001", `- INTERVAL '1 month'`, "2026-11-30T23:00:00.000001Z"},
	{"2026-12-31 23:00:00.000001", `+ INTERVAL '1 month'`, "2027-01-31T23:00:00.000001Z"},
	{"2026-12-31 23:00:00.000001", `- INTERVAL 12 MONTHS`, "2025-12-31T23:00:00.000001Z"},
	{"2026-12-31 23:00:00.000001", `+ INTERVAL '1 week'`, "2027-01-07T23:00:00.000001Z"},
	{"2026-12-31 23:00:00.000001", `- INTERVAL 2 WEEKS`, "2026-12-17T23:00:00.000001Z"},
	{"2026-12-31 23:00:00.000001", `- INTERVAL '90 MINUTES'`, "2026-12-31T21:30:00.000001Z"},
	{"2026-12-31 23:00:00.000001", `+ INTERVAL 3600 SECONDS`, "2027-01-01T00:00:00.000001Z"},
	{"2026-12-31 23:00:00.000001", `- INTERVAL '0 days'`, "2026-12-31T23:00:00.000001Z"},
	{"2026-12-31 23:00:00.000001", `+ INTERVAL 1 HOURS`, "2027-01-01T00:00:00.000001Z"},
	{"2026-12-31 23:00:00.000001", `- INTERVAL '30days'`, "2026-12-01T23:00:00.000001Z"},
	{"2026-12-31 23:00:00.000001", `- INTERVAL 13 MONTHS`, "2025-11-30T23:00:00.000001Z"},
	{"2026-12-31 23:00:00.000001", `+ INTERVAL '1000000 seconds'`, "2027-01-12T12:46:40.000001Z"},
	{"2025-01-31 00:00:00", ``, "2025-01-31T00:00:00.000000Z"},
	{"2025-01-31 00:00:00", `- INTERVAL '1 hour'`, "2025-01-30T23:00:00.000000Z"},
	{"2025-01-31 00:00:00", `- INTERVAL 30 DAY`, "2025-01-01T00:00:00.000000Z"},
	{"2025-01-31 00:00:00", `- INTERVAL '2 days'`, "2025-01-29T00:00:00.000000Z"},
	{"2025-01-31 00:00:00", `- INTERVAL '1 month'`, "2024-12-31T00:00:00.000000Z"},
	{"2025-01-31 00:00:00", `+ INTERVAL '1 month'`, "2025-02-28T00:00:00.000000Z"},
	{"2025-01-31 00:00:00", `- INTERVAL 12 MONTHS`, "2024-01-31T00:00:00.000000Z"},
	{"2025-01-31 00:00:00", `+ INTERVAL '1 week'`, "2025-02-07T00:00:00.000000Z"},
	{"2025-01-31 00:00:00", `- INTERVAL 2 WEEKS`, "2025-01-17T00:00:00.000000Z"},
	{"2025-01-31 00:00:00", `- INTERVAL '90 MINUTES'`, "2025-01-30T22:30:00.000000Z"},
	{"2025-01-31 00:00:00", `+ INTERVAL 3600 SECONDS`, "2025-01-31T01:00:00.000000Z"},
	{"2025-01-31 00:00:00", `- INTERVAL '0 days'`, "2025-01-31T00:00:00.000000Z"},
	{"2025-01-31 00:00:00", `+ INTERVAL 1 HOURS`, "2025-01-31T01:00:00.000000Z"},
	{"2025-01-31 00:00:00", `- INTERVAL '30days'`, "2025-01-01T00:00:00.000000Z"},
	{"2025-01-31 00:00:00", `- INTERVAL 13 MONTHS`, "2023-12-31T00:00:00.000000Z"},
	{"2025-01-31 00:00:00", `+ INTERVAL '1000000 seconds'`, "2025-02-11T13:46:40.000000Z"},
}

// The router's evaluation equals DuckDB's, operand by operand.
func TestRelativeTimeLiteralEqualsDuckDB(t *testing.T) {
	for _, c := range rtDuckDB {
		pin, err := time.Parse("2006-01-02 15:04:05.999999", c.pin)
		if err != nil {
			t.Fatal(err)
		}
		for _, fn := range []string{"now()", "NOW ( )"} {
			q := "SELECT time FROM cpu WHERE time >= " + fn + " " + c.expr
			m, ok := eligibleShapeAt(q, pin)
			if !ok || len(m.nowLits) != 1 {
				t.Errorf("%s at %s: ok=%v literals=%q", q, c.pin, ok, m.nowLits)
				continue
			}
			if m.nowLits[0] != c.want {
				t.Errorf("%s at %s: router %s, DuckDB %s", q, c.pin, m.nowLits[0], c.want)
			}
		}
	}
}

func TestPinOracleNow(t *testing.T) {
	now := time.Date(2026, 3, 31, 10, 30, 0, 123456000, time.UTC)
	const p = "TIMESTAMPTZ '2026-03-31 10:30:00.123456+00'"
	for _, c := range []struct {
		in, want string
		n        int
	}{
		{"SELECT * FROM t WHERE time > now() - INTERVAL '1 hour'", "SELECT * FROM t WHERE time > " + p + " - INTERVAL '1 hour'", 1},
		{"SELECT * FROM t WHERE time > NOW ( ) AND time < now()", "SELECT * FROM t WHERE time > " + p + " AND time < " + p, 2},
		// Never current_timestamp: it may be a column (DuckDB binds one first).
		{"SELECT * FROM t WHERE time > now() AND x < Current_Timestamp", "SELECT * FROM t WHERE time > " + p + " AND x < Current_Timestamp", 1},
		{"SELECT 'now()', \"now()\", now_col, my_now(), x.now(), a$now() FROM t", "SELECT 'now()', \"now()\", now_col, my_now(), x.now(), a$now() FROM t", 0},
		{"SELECT * FROM t WHERE s = 'it''s now()' AND time > now()", "SELECT * FROM t WHERE s = 'it''s now()' AND time > " + p, 1},
		{"SELECT * FROM t -- now()\nWHERE time > now() /* now() */", "SELECT * FROM t -- now()\nWHERE time > " + p + " /* now() */", 1},
		{"SELECT * FROM t WHERE time > current_timestamp()", "SELECT * FROM t WHERE time > current_timestamp()", 0},
		{"SELECT * FROM t WHERE time > current_timestamp ()", "SELECT * FROM t WHERE time > current_timestamp ()", 0},
		{"SELECT * FROM read_parquet('/d/now()/x.parquet') WHERE time > now()", "SELECT * FROM read_parquet('/d/now()/x.parquet') WHERE time > " + p, 1},
		{"SELECT nowx(), now FROM t", "SELECT nowx(), now FROM t", 0},
	} {
		got, n := pinOracleNow(c.in, now)
		if got != c.want || n != c.n {
			t.Errorf("pinOracleNow(%q)\n got %q (%d)\nwant %q (%d)", c.in, got, n, c.want, c.n)
		}
	}
	// The pin carries no fraction it does not have.
	if got, _ := pinOracleNow("SELECT now()", time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)); got != "SELECT TIMESTAMPTZ '2026-01-02 03:04:05+00'" {
		t.Errorf("whole second: %q", got)
	}
}

// The oracle compares only when it pinned exactly the operands the router read.
func TestPinnedOracleSQLCountGate(t *testing.T) {
	now := rtNow
	conv := "SELECT time FROM read_parquet('/x') WHERE time > now() - INTERVAL '1 hour'"
	if got, ok := pinnedOracleSQL(conv, now, 0); !ok || got != conv {
		t.Errorf("no operands: the oracle is ConvertedSQL itself, got %q ok=%v", got, ok)
	}
	if got, ok := pinnedOracleSQL(conv, now, 1); !ok || strings.Contains(strings.ToLower(got), "now()") {
		t.Errorf("one operand, one pin: %q ok=%v", got, ok)
	}
	if _, ok := pinnedOracleSQL(conv, now, 2); ok {
		t.Error("the router read two operands, the oracle pinned one: no compare")
	}
	if _, ok := pinnedOracleSQL(conv+" AND v < extract(epoch FROM now())", now, 1); ok {
		t.Error("the oracle pinned an operand the router did not read: no compare")
	}
}

// One instant through a request: the pruner's file list and the router's
// literal both come from the ctx's pin, across an hour boundary. The pin is
// 10:59:59.999999; a reader that took a clock at 11:00:00.000001 instead
// would start the range at 10:00:00.000001 and leave hour 09 out of the list,
// while the predicate (from the pin) still asks for 09:59:59.999999 — a lost
// lower bound neither engine would notice.
func TestRelativeTimeOneInstantAcrossHourBoundary(t *testing.T) {
	base := t.TempDir()
	for _, h := range []string{"08", "09", "10"} {
		dir := filepath.Join(base, "db", "cpu", "2026", "03", "31", h)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "f.parquet"), []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	pin := time.Date(2026, 3, 31, 10, 59, 59, 999999000, time.UTC)
	after := time.Date(2026, 3, 31, 11, 0, 0, 1000, time.UTC)
	p := pruning.NewPartitionPruner(zerolog.Nop())
	// The pruner's own clock has crossed the hour: only the pin may set the range.
	p.SetClock(func() time.Time { return after })
	ctx := pruning.WithQueryNow(context.Background(), pin)
	const q = "SELECT time, v FROM cpu WHERE time > now() - INTERVAL '1 hour'"
	glob := filepath.Join(base, "db", "cpu") + "/**/*.parquet"
	paths, optimized := p.OptimizeTablePath(ctx, glob, q)
	if !optimized {
		t.Fatalf("not pruned: %v", paths)
	}
	list := strings.Join(pathsOf(paths), " ")
	if !strings.Contains(list, "/2026/03/31/09/") || strings.Contains(list, "/2026/03/31/08/") {
		t.Fatalf("the list must start at the pin's hour 09, and only there: %s", list)
	}
	routerNow, ok := pruning.QueryNow(ctx)
	if !ok {
		t.Fatal("the ctx carries no pin")
	}
	m, ok := eligibleShapeAt(q, routerNow)
	if !ok || len(m.nowLits) != 1 || m.nowLits[0] != "2026-03-31T09:59:59.999999Z" {
		t.Fatalf("router literal: ok=%v %q", ok, m.nowLits)
	}
	// The predicate's lower bound lies inside the oldest listed hour.
	lo, _ := time.Parse(nowLitLayout, m.nowLits[0])
	if lo.Truncate(time.Hour) != time.Date(2026, 3, 31, 9, 0, 0, 0, time.UTC) {
		t.Fatalf("bound %s is not in hour 09", lo)
	}
}

// pathsOf flattens OptimizeTablePath's result (a glob or a path list).
func pathsOf(v interface{}) []string {
	switch x := v.(type) {
	case string:
		return []string{x}
	case []string:
		return x
	}
	return nil
}

// A pin carried in a non-UTC zone gives the same literal as the same instant in
// UTC, including across a day and a month step (DST in the zone included).
func TestSubstituteNowIsZoneIndependent(t *testing.T) {
	loc, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Skip("no tzdata")
	}
	utc := time.Date(2026, 3, 9, 3, 30, 0, 0, time.UTC) // 23:30 Mar 8 EDT (just past the DST change)
	for _, q := range []string{
		"SELECT time FROM cpu WHERE time > now() - INTERVAL '1 hour'",
		"SELECT time FROM cpu WHERE time > now() - INTERVAL '1 day'",
		"SELECT time FROM cpu WHERE time > now() - INTERVAL '1 month'",
	} {
		toks, ok := tokenize(q)
		if !ok {
			t.Fatalf("lex: %s", q)
		}
		_, a, okA := substituteNow(toks, utc)
		_, b, okB := substituteNow(toks, utc.In(loc))
		if !okA || !okB || len(a) != 1 || len(b) != 1 || a[0] != b[0] {
			t.Errorf("%s: UTC pin %v, zoned pin %v", q, a, b)
		}
	}
}
