//go:build cgo && arcx_engine

package api

import (
	"context"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/basekick-labs/arc/internal/arcxrouter"
	"github.com/basekick-labs/arc/internal/fieldschema"
	"github.com/rs/zerolog"
)

// bn-1a: serve mode must not change a column's name. Every bucket form the router
// routes is served by the engine with exactly the column names Arc's DuckDB path
// gives the same query, its date_trunc/time_bucket rewrite included: since bn-1b,
// an unaliased bucket Arc's rewrite renames is served relabelled to that name.
func TestArcxBucketColumnNamesMatchArcsDuckDBPath(t *testing.T) {
	e := newFieldSchemaEnv(t, fieldschema.Options{}, true)
	day := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	for h := 0; h < 3; h++ {
		e.write("mydb", "cpu", day.Add(time.Duration(h)*time.Hour), map[string]interface{}{
			"host": []string{"a", "b"}, "usage_idle": []float64{float64(h), 1}, "v": []float64{2, float64(h)},
		})
	}
	ctx := context.Background()
	const w = `(time) >= '2024-01-01T00:00:00Z' AND (time) < '2024-01-01T03:00:00Z'`
	const tw = `time >= '2024-01-01T00:00:00Z' AND time < '2024-01-01T03:00:00Z'`
	served := []string{
		// Aliased: the alias names the column on both paths.
		`SELECT date_trunc('hour', time) AS time, count(*) FROM cpu GROUP BY 1 ORDER BY 1`,
		`SELECT date_trunc('hour', time) AS "time", avg("v") AS "mean" FROM "cpu" WHERE ` + w + ` GROUP BY 1 ORDER BY 1`,
		`SELECT date_trunc('minute', time) AS "time", "host", avg("usage_idle") AS "mean" FROM "cpu" WHERE ` + w + ` GROUP BY 1, 2 ORDER BY 1`,
		`SELECT date_trunc('hour', time) AS "Time", avg(v) FROM cpu GROUP BY 1 ORDER BY 1`,
		`SELECT date_trunc('hour', time) AS "TIME", count(*) AS "count" FROM "cpu" GROUP BY 1 ORDER BY 1`,
		`SELECT date_trunc('day', time) AS bucket, host, sum(v) FROM cpu GROUP BY 1, 2 ORDER BY 1, 2`,
		`SELECT date_trunc('second', time) AS time, max(v) FROM cpu WHERE ` + tw + ` GROUP BY 1 ORDER BY 1`,
		`SELECT count(*), date_trunc('hour', Time) AS b FROM cpu GROUP BY 2 ORDER BY 2`,
		// Grafana's builder ($__timeGroup), its default panel and an hourly sum.
		`SELECT to_timestamp((epoch_ns(time) // 1000000000 // 60) * 60) AS "time", "host", avg("usage_idle") AS "mean" FROM "cpu" WHERE ` + w + ` GROUP BY 1, 2 ORDER BY 1`,
		`SELECT to_timestamp((epoch_ns(time) // 1000000000 // 3600) * 3600) AS "time", sum("v") AS "sum" FROM "cpu" WHERE ` + w + ` GROUP BY 1 ORDER BY 1 DESC`,
		`SELECT to_timestamp((epoch_ns(time) // 1000000000 // 60) * 60) AS t, avg(v) FROM cpu GROUP BY 1 ORDER BY 1`,
		// Unaliased, but the rewrite leaves the call alone: a month or year unit.
		`SELECT date_trunc('month', time), count(*) FROM cpu GROUP BY 1`,
		`SELECT date_trunc('Year', time), count(*) FROM cpu WHERE ` + tw + ` GROUP BY 1 ORDER BY 1`,
		`SELECT date_trunc('month', "time"), count(*) FROM cpu GROUP BY 1`,
	}
	// A double-quoted column at second to day is named alike on both paths, but over
	// a naive column it is typed differently (bn-1b (a), quotedFixedUnitBucket): it
	// stays on DuckDB.
	typeDeclined := []string{
		`SELECT date_trunc('hour', "time"), count(*) FROM cpu GROUP BY 1 ORDER BY 1`,
		`SELECT date_trunc('Minute', "time"), count(*) FROM cpu WHERE ` + tw + ` GROUP BY 1`,
		`SELECT date_trunc('hour', "time"), avg(v) FROM cpu GROUP BY 1 ORDER BY 1`,
		`SELECT date_trunc('hour', "Time"), avg(v) FROM cpu GROUP BY 1 ORDER BY 1`,
		`SELECT date_trunc('hour', "TIME"), host, avg(v) FROM cpu GROUP BY 1, 2 ORDER BY 1, 2`,
		`SELECT date_trunc('hour', "time") AS "time", avg("v") AS "mean" FROM "cpu" WHERE ` + w + ` GROUP BY 1 ORDER BY 1`,
	}
	// relabelled: each with the name the engine gives its bucket column; Arc's DuckDB
	// path names it otherwise (make_timestamptz(…), or after the spelling). bn-1a
	// declined these; bn-1b serves them under Arc's name.
	relabelled := []struct{ q, arcx string }{
		{`SELECT date_trunc('hour', time), count(*) FROM cpu WHERE ` + w + ` GROUP BY 1 ORDER BY 1`, `date_trunc('hour', "time")`},
		{`SELECT date_trunc('day', time), count(*) FROM cpu GROUP BY 1`, `date_trunc('day', "time")`},
		{`SELECT date_trunc('minute', time), count(*) FROM cpu WHERE ` + tw + ` GROUP BY 1`, `date_trunc('minute', "time")`},
		{`SELECT date_trunc('HOUR', time), count(*) FROM "cpu" GROUP BY 1`, `date_trunc('HOUR', "time")`},
		{`SELECT date_trunc('month', TIME), count(*) FROM cpu GROUP BY 1`, `date_trunc('month', "time")`},
		{`SELECT date_trunc('year', Time), count(*) FROM cpu GROUP BY 1`, `date_trunc('year', "time")`},
		{`SELECT date_trunc('month', "TIME"), count(*) FROM cpu GROUP BY 1`, `date_trunc('month', "time")`},
		{`SELECT date_trunc('hour', time), avg(v) FROM cpu GROUP BY 1`, `date_trunc('hour', "time")`},
		{`SELECT date_trunc('hour', time), host, avg(v) FROM cpu GROUP BY 1, 2`, `date_trunc('hour', "time")`},
		{`SELECT date_trunc('Hour', TIME), avg(v) FROM cpu GROUP BY 1`, `date_trunc('Hour', "TIME")`},
		{`SELECT date_trunc('second', time), max(v) FROM cpu WHERE ` + tw + ` GROUP BY 1`, `date_trunc('second', "time")`},
		{`SELECT date_trunc('hour', time), avg("v") AS "mean" FROM "cpu" WHERE ` + w + ` GROUP BY 1 ORDER BY 1`, `date_trunc('hour', "time")`},
		{`SELECT count(*), date_trunc('hour', Time) FROM cpu GROUP BY 2 ORDER BY 2`, `date_trunc('hour', "Time")`},
		{`SELECT host, date_trunc('day', TIME), sum(v) FROM cpu GROUP BY 1, 2 ORDER BY 1, 2`, `date_trunc('day', "TIME")`},
		{`SELECT date_trunc('Year', "TIME"), count(*) FROM cpu GROUP BY 1`, `date_trunc('Year', "time")`},
	}
	// The served side's names are the engine's: never read them from a handler that
	// may itself be serving through arcx.
	handlerIsDuckDB := arcxrouter.ParseMode(os.Getenv("ARC_ROUTER")) != arcxrouter.ModeServe

	duckNames := func(q, tr string) []string {
		t.Helper()
		rows, err := e.duck.QueryContext(ctx, tr)
		if err != nil {
			t.Fatalf("%s: DuckDB: %v\n%s", q, err, tr)
		}
		defer rows.Close()
		cols, err := rows.Columns()
		if err != nil {
			t.Fatal(err)
		}
		if handlerIsDuckDB {
			out, status := e.queryDB(q, "mydb")
			if status != 200 || !out.Success {
				t.Fatalf("%s: Arc answered %d: %s", q, status, out.Error)
			}
			if !reflect.DeepEqual(out.Columns, cols) {
				t.Fatalf("%s: Arc's response names %q, its rewritten SQL %q", q, out.Columns, cols)
			}
		}
		return cols
	}
	depsFor := func(tr string) arcxrouter.Deps {
		return arcxrouter.Deps{
			Storage: e.backend, Pruner: e.h.pruner, DB: e.duck, Logger: zerolog.Nop(),
			Mode: arcxrouter.ModeServe, ConvertedSQL: tr, IsAnchorFor: e.reg.IsLocalAnchorFor,
			AllowedDirs: e.duck.AllowedDirectories(),
		}
	}

	// serve checks q's names served by arcx against Arc's DuckDB path, in the
	// reader's schema and in every batch, and returns DuckDB's names and the Decision.
	serve := func(q string) ([]string, arcxrouter.Decision) {
		tr := e.h.convertSQLToStoragePathsWithHeaderDB(ctx, q, "mydb")
		want := duckNames(q, tr)
		deps := depsFor(tr)
		d := arcxrouter.Decide(q, "mydb", deps)
		if !d.Eligible {
			t.Errorf("%s: not routed", q)
			return want, d
		}
		reader, _, ok := arcxrouter.RunArrow(ctx, d, deps, arcxrouter.ModeServe)
		if !ok || reader == nil {
			t.Errorf("%s: not served", q)
			return want, d
		}
		var got []string
		for _, f := range reader.Schema().Fields() {
			got = append(got, f.Name)
		}
		rows := 0
		for reader.Next() {
			b := reader.RecordBatch()
			rows += int(b.NumRows())
			if !b.Schema().Equal(reader.Schema()) {
				t.Errorf("%s: a batch's schema is not the reader's", q)
			}
		}
		reader.Release()
		if rows == 0 {
			t.Errorf("%s: served no rows; the fixture is vacuous", q)
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s:\n arcx   %q\n DuckDB %q", q, got, want)
		}
		return want, d
	}
	for _, q := range served {
		serve(q)
	}
	for _, q := range typeDeclined {
		tr := e.h.convertSQLToStoragePathsWithHeaderDB(ctx, q, "mydb")
		if d := arcxrouter.Decide(q, "mydb", depsFor(tr)); d.Eligible {
			t.Errorf("%s: routed as %s", q, d.Shape)
		}
	}
	for _, c := range relabelled {
		names, d := serve(c.q)
		if d.Relabel.From != c.arcx {
			t.Errorf("%s: the router expects the engine to name the bucket %q, the engine names it %q", c.q, d.Relabel.From, c.arcx)
		}
		if len(names) == 0 || slices.Contains(names, c.arcx) {
			t.Errorf("%s: DuckDB names the bucket %q as the engine does; the relabel is not needed", c.q, names)
		}
		if strings.Contains(strings.ToLower(c.q), "'month'") || strings.Contains(strings.ToLower(c.q), "'year'") {
			continue // the rewrite keeps these; the spelling differs
		}
		if !slices.ContainsFunc(names, func(n string) bool { return strings.HasPrefix(n, "make_timestamptz(") }) {
			t.Errorf("%s: DuckDB names the bucket %q, not after Arc's rewrite", c.q, names)
		}
	}
}
