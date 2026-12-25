package arcxrouter

import (
	"go/ast"
	"go/parser"
	gotoken "go/token"
	"testing"
)

// The real engine remains maintainer-only. This source contract verifies that its
// planner (planEngine, behind buildEngineSQL and the serve paths) builds the engine's
// list the way the public tests exercise: tierGuard over ConvertedSQL, then
// expandRead over DuckDB's own read, after the open-compaction snapshot.
func TestBuildEngineSQL_UsesTestedFileSelection(t *testing.T) {
	file, err := parser.ParseFile(gotoken.NewFileSet(), "router.go", nil, parser.AllErrors)
	if err != nil {
		t.Fatal(err)
	}
	calls := map[string]*ast.CallExpr{}
	order := map[string]gotoken.Pos{}
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Name.Name != "planEngineOutcome" {
			continue
		}
		ast.Inspect(fn.Body, func(node ast.Node) bool {
			call, ok := node.(*ast.CallExpr)
			if !ok {
				return true
			}
			switch f := call.Fun.(type) {
			case *ast.Ident:
				if f.Name == "tierGuard" || f.Name == "expandRead" {
					calls[f.Name], order[f.Name] = call, call.Pos()
				}
			case *ast.SelectorExpr:
				if x, ok := f.X.(*ast.Ident); ok && x.Name == "h" && f.Sel.Name == "Exclude" {
					calls["h.Exclude"], order["h.Exclude"] = call, call.Pos()
				}
			}
			return true
		})
	}
	for _, name := range []string{"tierGuard", "expandRead", "h.Exclude"} {
		if calls[name] == nil {
			t.Fatalf("planEngineOutcome does not call %s", name)
		}
	}
	if arg, ok := calls["tierGuard"].Args[0].(*ast.SelectorExpr); !ok || arg.Sel.Name != "ConvertedSQL" {
		t.Fatal("tierGuard must read h.ConvertedSQL")
	}
	if !(order["tierGuard"] < order["h.Exclude"] && order["h.Exclude"] < order["expandRead"]) {
		t.Fatal("planEngine must snapshot exclusions after tierGuard and before expandRead")
	}
}

// Each request's planning outcome is counted exactly once, at the two serve entry
// points; the shadow verification re-plan (buildEngineSQL) must not count.
func TestPlanOutcomeCountedOnceAtTheEntryPoints(t *testing.T) {
	file, err := parser.ParseFile(gotoken.NewFileSet(), "router.go", nil, parser.AllErrors)
	if err != nil {
		t.Fatal(err)
	}
	counts := map[string]int{}
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok {
			continue
		}
		ast.Inspect(fn.Body, func(node ast.Node) bool {
			call, ok := node.(*ast.CallExpr)
			if !ok {
				return true
			}
			if sel, ok := call.Fun.(*ast.SelectorExpr); ok && sel.Sel.Name == "countPlan" {
				counts[fn.Name.Name]++
			}
			return true
		})
	}
	if counts["Run"] != 1 || counts["RunArrow"] != 1 || len(counts) != 2 {
		t.Fatalf("countPlan calls by function: %v, want Run and RunArrow once each", counts)
	}
}
