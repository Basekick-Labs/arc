//go:build cgo && arcx_engine

package api

import (
	"context"
	"database/sql"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/basekick-labs/arc/internal/arcxrouter"
	"github.com/basekick-labs/arc/internal/fieldschema"
	"github.com/basekick-labs/arc/internal/pruning"
	"github.com/rs/zerolog"
)

// routerTestCorpus is every SELECT the router's own tests spell out: each string
// literal in internal/arcxrouter/*_test.go, and each `+` chain of literals and named
// string constants (the Grafana expansions gfB, gfQW, gfWhere, …), folded. A query a
// router test adds is swept here without anyone listing it twice.
func routerTestCorpus(t *testing.T) []string {
	t.Helper()
	files, err := filepath.Glob(filepath.Join("..", "arcxrouter", "*_test.go"))
	if err != nil || len(files) == 0 {
		t.Fatalf("no router tests to harvest (%v)", err)
	}
	fset := token.NewFileSet()
	var parsed []*ast.File
	for _, f := range files {
		af, err := parser.ParseFile(fset, f, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		parsed = append(parsed, af)
	}
	// A constant name declared twice (two functions' local `w`) is ambiguous: a chain
	// naming it is not folded.
	consts := map[string]ast.Expr{}
	ambiguous := map[string]bool{}
	for _, af := range parsed {
		ast.Inspect(af, func(n ast.Node) bool {
			gd, ok := n.(*ast.GenDecl)
			if !ok || gd.Tok != token.CONST {
				return true
			}
			for _, spec := range gd.Specs {
				vs := spec.(*ast.ValueSpec)
				for i, name := range vs.Names {
					if i >= len(vs.Values) {
						continue
					}
					if _, dup := consts[name.Name]; dup {
						ambiguous[name.Name] = true
					}
					consts[name.Name] = vs.Values[i]
				}
			}
			return true
		})
	}
	var eval func(e ast.Expr, depth int) (string, bool)
	eval = func(e ast.Expr, depth int) (string, bool) {
		if depth > 16 {
			return "", false
		}
		switch x := e.(type) {
		case *ast.BasicLit:
			if x.Kind != token.STRING {
				return "", false
			}
			s, err := strconv.Unquote(x.Value)
			return s, err == nil
		case *ast.Ident:
			c, ok := consts[x.Name]
			if !ok || ambiguous[x.Name] {
				return "", false
			}
			return eval(c, depth+1)
		case *ast.ParenExpr:
			return eval(x.X, depth+1)
		case *ast.BinaryExpr:
			if x.Op != token.ADD {
				return "", false
			}
			l, lok := eval(x.X, depth+1)
			r, rok := eval(x.Y, depth+1)
			return l + r, lok && rok
		}
		return "", false
	}
	seen := map[string]bool{}
	for _, af := range parsed {
		ast.Inspect(af, func(n ast.Node) bool {
			switch n.(type) {
			case *ast.BasicLit, *ast.BinaryExpr:
			default:
				return true
			}
			s, ok := eval(n.(ast.Expr), 0)
			if !ok {
				return true // an unfoldable chain may still hold foldable parts
			}
			if strings.HasPrefix(strings.ToUpper(strings.TrimSpace(s)), "SELECT") {
				seen[s] = true
			}
			return false
		})
	}
	out := make([]string, 0, len(seen))
	for s := range seen {
		out = append(out, s)
	}
	sort.Strings(out)
	return out
}

// sweepMeasurements are the measurement names the router tests query.
var sweepMeasurements = []string{"cpu", "m", "t", "hits", "logs", "readings", "sensors", "mem", "sat", "rocket-01", "a--b", "drift", "otel_logs"}

// sweepColumns is a wide row covering the columns the router tests name, each typed
// as those tests use it; g is the row's index within its hour.
const sweepColumns = `g::INT AS CounterID, g::INT AS SearchEngineID, (g*1.0)::DOUBLE AS m, g::BIGINT AS count,
 MAP {'k': 'v', 'host': 'a', 'timezone': 'UTC', 'neutral': 'n'} AS tags, g::BIGINT AS UserID, 'UTC' AS timezone, 'hh' AS h, g::INT AS ClientIP, 'ty' AS type, 'uu' || g AS u,
 (g*1.0)::DOUBLE AS f, (g*1.0)::DOUBLE AS d, 'info' AS level, TIMESTAMPTZ '2024-01-01 03:00:00+00' AS EventTime,
 'UTC' AS device_timezone, (g*1.0)::DOUBLE AS t, g::INT AS ResolutionWidth, (g*1.0)::DOUBLE AS r, 'nn' AS note, 'ne' AS neutral,
 'ca' AS collated_at, 'z' AS zone, g::BIGINT AS WatchID, (g*1.0)::DOUBLE AS w, 'ti' AS Title, g::INT AS ClientTimeZone,
 'tg' AS tag, (g*1.0)::DOUBLE AS q, (g*1.0)::DOUBLE AS p, g::INT AS MobilePhone, 'mp' AS MobilePhoneModel,
 (g*1.0)::DOUBLE AS UsageIdle, (g*1.0)::DOUBLE AS usage_user, g::INT AS TraficSourceID, g::INT AS Status, (g*1.0)::DOUBLE AS price,
 (g*1.0)::DOUBLE AS e, 'ev' AS event, g::BIGINT AS bytes, 'fh' AS from_host, '/p' AS path, 'http://r.com/x' AS Referer,
 g::INT AS AdvEngineID, g::INT AS RegionID, DATE '2024-01-01' AS EventDate, g::INT AS IsRefresh, g::INT AS WindowClientWidth,
 CASE WHEN g%2=0 THEN 'a' ELSE 'b' END AS host, CASE WHEN g%3=0 THEN 'us' ELSE 'eu' END AS region, 'x' AS k, 'p' AS s,
 'hello' AS msg, 'n1' AS name, 'http://a' AS url, '' AS searchphrase, g::BIGINT AS code, g::BIGINT AS n, g::BIGINT AS i,
 g::BIGINT AS id, g::BIGINT AS norad_id, (g*1.0)::DOUBLE AS usage_idle, (2.0+g)::DOUBLE AS v, (1.5*g)::DOUBLE AS x,
 (3.0+g)::DOUBLE AS value, (0.5*g)::DOUBLE AS y, 1.0::DOUBLE AS a, 3.0::DOUBLE AS b, 5.0::DOUBLE AS c, 1.0::DOUBLE AS usage,
 (1.0+g)::DOUBLE AS cpu_user, 3.0::DOUBLE AS cpu_idle, g%2=0 AS ok, 'm' AS message, g::INT AS core,
 (g*1.0)::DOUBLE AS HOLE, g::BIGINT AS null_order, g::BIGINT AS default_ordering, g::BIGINT AS default_collation,
 g::BIGINT AS time_zoned, g::BIGINT AS time_neutral, g::BIGINT AS null_ordered, g::BIGINT AS null_neutral,
 g::BIGINT AS neutral_ordering, g::BIGINT AS neutral_at, g::BIGINT AS MyCol, g::BIGINT AS device_neutral,
 g::BIGINT AS default_order, g::BIGINT AS ClientNeutral, g::BIGINT AS Big, g::BIGINT AS a_1`

// writeSweepFixture writes three hourly files per measurement, in Arc's layout,
// with DuckDB itself (not through Arc's sandboxed handle).
func writeSweepFixture(t *testing.T, dataDir string) {
	t.Helper()
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, meas := range sweepMeasurements {
		for h := 0; h < 3; h++ {
			dir := filepath.Join(dataDir, "mydb", meas, "2024", "01", "01", fmt.Sprintf("%02d", h))
			if err := os.MkdirAll(dir, 0o755); err != nil {
				t.Fatal(err)
			}
			q := fmt.Sprintf(`COPY (SELECT TIMESTAMPTZ '2024-01-01 %02d:00:00+00' + INTERVAL (g*10) MINUTE AS time,
 TIMESTAMPTZ '2024-01-01 %02d:00:00+00' + INTERVAL (g*10) MINUTE AS ts, %s FROM range(6) r(g)) TO '%s' (FORMAT parquet)`,
				h, h, sweepColumns, filepath.Join(dir, "f.parquet"))
			if _, err := db.Exec(q); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// bn-1a deep review: every query the router's tests route, served by arcx over a
// wide fixture, comes back with exactly the column names Arc's DuckDB path gives it:
// Arc's real transform (every rewrite, the date_trunc one included), DuckDB, and the
// handler's response. A future rewrite in Arc that renames any routed item (an
// aggregate, a function, a bucket) fails here, not in production: shadow no longer
// excuses a name difference.
func TestArcxServedColumnNamesMatchArcsDuckDBPathCorpusWide(t *testing.T) {
	e := newFieldSchemaEnv(t, fieldschema.Options{}, true)
	writeSweepFixture(t, e.dataDir)
	e.h.InvalidateCaches()
	pin := time.Date(2024, 1, 1, 2, 30, 0, 0, time.UTC)
	ctx := pruning.WithQueryNow(context.Background(), pin)
	handlerIsDuckDB := arcxrouter.ParseMode(os.Getenv("ARC_ROUTER")) != arcxrouter.ModeServe

	corpus := routerTestCorpus(t)
	counts := map[string]int{}
	servedShapes := map[string]int{}
	forms := map[string]int{}
	for _, q := range corpus {
		tr := e.h.convertSQLToStoragePathsWithHeaderDB(ctx, q, "mydb")
		deps := arcxrouter.Deps{
			Storage: e.backend, Pruner: e.h.pruner, DB: e.duck, Logger: zerolog.Nop(), Metrics: arcxMetrics{logger: zerolog.Nop()}, Now: pin,
			Mode: arcxrouter.ModeServe, ConvertedSQL: tr, IsAnchorFor: e.reg.IsLocalAnchorFor,
			AllowedDirs: e.duck.AllowedDirectories(),
		}
		d := arcxrouter.Decide(q, "mydb", deps)
		if !d.Eligible {
			counts["not routed"]++
			continue
		}
		// Only what both engines answer over this fixture is compared: a query naming
		// a column it lacks errors on DuckDB, and an engine decline serves DuckDB.
		rows, err := e.duck.QueryContext(ctx, tr)
		if err != nil {
			counts["DuckDB error"]++
			continue
		}
		want, err := rows.Columns()
		rows.Close()
		if err != nil {
			t.Fatal(err)
		}
		qctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		reader, _, ok := arcxrouter.RunArrow(qctx, d, deps, arcxrouter.ModeServe)
		if !ok || reader == nil {
			cancel()
			counts["engine declined"]++
			continue
		}
		var got []string
		for _, f := range reader.Schema().Fields() {
			got = append(got, f.Name)
		}
		for reader.Next() {
		}
		reader.Release()
		cancel()
		counts["served"]++
		servedShapes[d.Shape]++
		for name, has := range bucketForms {
			if has(q, d.Shape) {
				forms[name]++
			}
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s:\n arcx   %q\n DuckDB %q", q, got, want)
		}
		if handlerIsDuckDB {
			out, status := e.queryDB(q, "mydb")
			if status == 200 && out.Success && !reflect.DeepEqual(out.Columns, want) {
				t.Errorf("%s: Arc's response names %q, its rewritten SQL %q", q, out.Columns, want)
			}
		}
	}
	t.Logf("corpus %d queries: %v; served by shape %v; bucket forms %v", len(corpus), counts, servedShapes, forms)

	// The sweep is only as good as what it serves: every shape and every bucket form.
	for _, s := range []string{
		arcxrouter.ShapeCountStar, arcxrouter.ShapeDateTruncCent, arcxrouter.ShapeMinCol, arcxrouter.ShapeMaxCol,
		arcxrouter.ShapeCountCol, arcxrouter.ShapeScan, arcxrouter.ShapeScanAgg, arcxrouter.ShapeScanAggGrouped,
	} {
		if servedShapes[s] == 0 {
			t.Errorf("no served %s query: the sweep does not cover it", s)
		}
	}
	for name := range bucketForms {
		if forms[name] == 0 {
			t.Errorf("no served %q bucket: the sweep does not cover it", name)
		}
	}
	if counts["served"] < 550 {
		t.Errorf("only %d corpus queries served; the fixture no longer exercises the router's tests", counts["served"])
	}
}

// bucketForms: each way a time bucket reaches arcx.
var bucketForms = map[string]func(q, shape string) bool{
	"epoch-math $__timeGroup": func(q, _ string) bool { return strings.Contains(q, "to_timestamp((epoch_ns(") },
	"aliased date_trunc": func(q, shape string) bool {
		return shape == arcxrouter.ShapeScanAggGrouped && hasDateTrunc(q, true)
	},
	"unaliased date_trunc, footer": func(q, shape string) bool {
		return shape == arcxrouter.ShapeDateTruncCent
	},
	// bn-1b: an unaliased bucket Arc's rewrite renames, served relabelled.
	"unaliased date_trunc, footer, relabelled": func(q, shape string) bool {
		_, name, ok := arcxrouter.ExpectedBucketColumnName(q)
		return shape == arcxrouter.ShapeDateTruncCent && ok && strings.HasPrefix(name, "make_timestamptz(")
	},
	"unaliased date_trunc, grouped, relabelled": func(q, shape string) bool {
		_, name, ok := arcxrouter.ExpectedBucketColumnName(q)
		return shape == arcxrouter.ShapeScanAggGrouped && ok && strings.HasPrefix(name, "make_timestamptz(")
	},
	"unaliased date_trunc, footer, spelling relabelled": func(q, shape string) bool {
		_, name, ok := arcxrouter.ExpectedBucketColumnName(q)
		return shape == arcxrouter.ShapeDateTruncCent && ok && strings.HasPrefix(name, "date_trunc(") && !strings.HasSuffix(name, `, "time")`)
	},
}

// hasDateTrunc: q selects a date_trunc item, aliased or not.
func hasDateTrunc(q string, aliased bool) bool {
	lq := strings.ToLower(q)
	for i := strings.Index(lq, "date_trunc("); i >= 0; {
		end := strings.IndexByte(lq[i:], ')')
		if end < 0 {
			return false
		}
		rest := strings.TrimSpace(lq[i+end+1:])
		if strings.HasPrefix(rest, "as ") == aliased {
			return true
		}
		next := strings.Index(lq[i+1:], "date_trunc(")
		if next < 0 {
			return false
		}
		i += 1 + next
	}
	return false
}
