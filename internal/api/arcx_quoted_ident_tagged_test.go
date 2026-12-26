//go:build cgo && arcx_engine

package api

import (
	"context"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/basekick-labs/arc/internal/arcxrouter"
	"github.com/basekick-labs/arc/internal/fieldschema"
	sqlutil "github.com/basekick-labs/arc/internal/sql"
	"github.com/basekick-labs/arc/internal/storage"
	"github.com/rs/zerolog"
)

// qi-1 through Arc's real rewriter: for grafana-arc-datasource's visual-builder
// forms (every name double-quoted, the measurement included, a hyphenated one too),
// the router resolves the measurement RBAC checks and the rewrite reads, plans on
// the read the rewrite builds (tier-guard), and the engine's file list equals the
// files DuckDB's read opens.
func TestArcxQuotedIdentifiersThroughTheRewriter(t *testing.T) {
	e := newFieldSchemaEnv(t, fieldschema.Options{}, true)
	day := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, meas := range []string{"cpu", "rocket-01", "a--b"} {
		for h := 0; h < 3; h++ {
			e.write("mydb", meas, day.Add(time.Duration(h)*time.Hour), map[string]interface{}{
				"host": []string{"a", "b"}, "region": []string{"eu", "us"}, "usage_idle": []float64{float64(h), 1}, "v": []float64{2, float64(h)},
			})
		}
	}
	ctx := context.Background()
	local := e.backend.(*storage.LocalBackend)
	const w = `(time) >= '2024-01-01T00:00:00Z' AND (time) < '2024-01-01T02:00:00Z'`
	const b = `to_timestamp((epoch_ns(time) // 1000000000 // 60) * 60) AS "time"`
	for _, c := range []struct{ q, meas string }{
		{`SELECT ` + b + `, "host", avg("usage_idle") AS "mean" FROM "cpu" WHERE ` + w + ` GROUP BY 1, 2 ORDER BY 1`, "cpu"},
		{`SELECT time, "host", "usage_idle" FROM "cpu" WHERE ` + w + ` ORDER BY time ASC`, "cpu"},
		{`SELECT count(*) AS "count" FROM "cpu" WHERE ` + w, "cpu"},
		{`SELECT "host", avg("v") AS "mean" FROM "cpu" WHERE ` + w + ` GROUP BY 1`, "cpu"},
		{`SELECT avg("v") AS "mean" FROM "cpu" WHERE ` + w + ` AND "host" = 'a' AND "region" = 'eu'`, "cpu"},
		{`SELECT count(*) FROM "cpu"`, "cpu"},
		{`SELECT ` + b + `, "host", avg("usage_idle") AS "mean" FROM "rocket-01" WHERE ` + w + ` GROUP BY 1, 2 ORDER BY 1`, "rocket-01"},
		{`SELECT count(*) FROM "rocket-01"`, "rocket-01"},
		{`SELECT time, "host" FROM "a--b" WHERE ` + w + ` ORDER BY time`, "a--b"},
		// A parenthesized quoted time column prunes like (time) (rt-1g's collapse reads it).
		{`SELECT time, "v" FROM "cpu" WHERE ("time") >= '2024-01-01T00:00:00Z' AND ("time") < '2024-01-01T02:00:00Z' ORDER BY time`, "cpu"},
	} {
		tr := e.h.convertSQLToStoragePathsWithHeaderDB(ctx, c.q, "mydb")
		if strings.Contains(c.q, "WHERE") && strings.Contains(tr, "**") {
			t.Errorf("%s: the time range must prune the read: %s", c.q, tr)
		}
		isAnchor := func(p string) bool { return e.reg.IsLocalAnchorFor(p, "mydb", c.meas) }
		deps := arcxrouter.Deps{
			Storage: e.backend, Pruner: e.h.pruner, DB: e.duck, Logger: zerolog.Nop(),
			Mode: arcxrouter.ModeShadow, ConvertedSQL: tr, IsAnchorFor: e.reg.IsLocalAnchorFor,
			AllowedDirs: e.duck.AllowedDirectories(),
		}
		d := arcxrouter.Decide(c.q, "mydb", deps)
		if !d.Eligible || d.Ctx.Database != "mydb" || d.Ctx.Measurement != c.meas {
			t.Fatalf("%s: eligible=%v scope=(%s, %s), want (mydb, %s)", c.q, d.Eligible, d.Ctx.Database, d.Ctx.Measurement, c.meas)
		}
		// RBAC resolves the quoted name as checkQueryPermissionsForDefaultDB does,
		// against the header: the same scope the router plans.
		norm, masks := sqlutil.MaskStringLiterals(c.q, true)
		norm, _ = sqlutil.MaskFromKeywordsInFunctionBodies(norm)
		refs := extractTableReferences(norm, sqlutil.IdentifierNames(masks))
		for i := range refs {
			if refs[i].Database == "default" {
				refs[i].Database = "mydb"
			}
		}
		if want := []TableReference{{Database: "mydb", Measurement: c.meas}}; !reflect.DeepEqual(refs, want) {
			t.Errorf("%s: RBAC checks %v, the router reads %v", c.q, refs, want)
		}
		hotGlob, err := storage.GetStoragePath(e.backend, "mydb", c.meas)
		if err != nil {
			t.Fatal(err)
		}
		if r := arcxrouter.TierGuardReason(tr, filepath.ToSlash(strings.TrimSuffix(hotGlob, "**/*.parquet")), isAnchor); r != "" {
			t.Errorf("%s: tier-guard refuses the rewrite's read (%s)\n%s", c.q, r, tr)
		}
		got, reason, err := arcxrouter.EngineFiles(ctx, local, "mydb", c.meas, tr, isAnchor)
		if err != nil || reason != "" {
			t.Fatalf("%s: not planned (%s, %v)\n%s", c.q, reason, err, tr)
		}
		if want := duckReadFiles(t, e, tr, isAnchor, local.GetBasePath()); !reflect.DeepEqual(got, want) {
			t.Errorf("%s:\n engine %v\n duckdb %v", c.q, got, want)
		}
		// And Arc itself answers the builder's SQL (the DuckDB path, shadowed by arcx).
		if out, status := e.queryDB(c.q, "mydb"); status != 200 || !out.Success {
			t.Errorf("%s: Arc answered %d: %s", c.q, status, out.Error)
		}
	}
}
