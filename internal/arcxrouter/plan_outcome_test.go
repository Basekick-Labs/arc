package arcxrouter

import (
	"go/ast"
	"go/parser"
	gotoken "go/token"
	"strconv"
	"strings"
	"testing"

	"github.com/basekick-labs/arc/internal/metrics"
)

// Every planning label the router produces is a cell of the closed arcx_plan set: a
// typo would count as `invalid` silently (the call sites sit behind the arcx_engine
// tag, which Arc's CI never compiles), and every cell has a producer.
func TestPlanOutcomeLabelsMatchTheMetricsSet(t *testing.T) {
	file, err := parser.ParseFile(gotoken.NewFileSet(), "plan_outcome.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	ours := map[string]bool{}
	for _, decl := range file.Decls {
		gen, ok := decl.(*ast.GenDecl)
		if !ok || gen.Tok != gotoken.CONST {
			continue
		}
		for _, spec := range gen.Specs {
			vs := spec.(*ast.ValueSpec)
			for i, name := range vs.Names {
				if !strings.HasPrefix(name.Name, "plan") {
					continue
				}
				lit, ok := vs.Values[i].(*ast.BasicLit)
				if !ok {
					t.Fatalf("%s is not a string literal", name.Name)
				}
				v, _ := strconv.Unquote(lit.Value)
				ours[v] = true
			}
		}
	}
	theirs := map[string]bool{}
	for _, o := range metrics.ArcxPlanOutcomes() {
		theirs[o] = true
		if !ours[o] {
			t.Errorf("arcx_plan cell %q has no router constant", o)
		}
	}
	for o := range ours {
		if !theirs[o] {
			t.Errorf("router label %q is not an arcx_plan cell (it would count as invalid)", o)
		}
	}
	// Every Shape* constant the router declares (read from source, so a new shape
	// fails here) plus `star` is an arcx_plan row.
	shapes := map[string]bool{}
	for _, s := range metrics.ArcxPlanShapes() {
		shapes[s] = true
	}
	ef, err := parser.ParseFile(gotoken.NewFileSet(), "eligibility.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	found := 0
	for _, decl := range ef.Decls {
		gen, ok := decl.(*ast.GenDecl)
		if !ok || gen.Tok != gotoken.CONST {
			continue
		}
		for _, spec := range gen.Specs {
			vs := spec.(*ast.ValueSpec)
			for i, name := range vs.Names {
				if !strings.HasPrefix(name.Name, "Shape") || i >= len(vs.Values) {
					continue
				}
				lit, ok := vs.Values[i].(*ast.BasicLit)
				if !ok {
					continue
				}
				v, _ := strconv.Unquote(lit.Value)
				found++
				if !shapes[v] {
					t.Errorf("router shape %q (%s) is not an arcx_plan row", v, name.Name)
				}
			}
		}
	}
	if found == 0 || !shapes["star"] {
		t.Fatalf("found %d router shapes; star row present: %v", found, shapes["star"])
	}
}
