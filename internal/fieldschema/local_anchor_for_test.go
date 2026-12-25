package fieldschema

import (
	"path/filepath"
	"testing"
)

func TestIsLocalAnchorFor(t *testing.T) {
	dir := t.TempDir()
	r := &Registry{opts: Options{LocalDir: dir}}
	p := filepath.ToSlash(localAnchorFile(dir, "db", "cpu"))
	if !r.IsLocalAnchorFor(p, "db", "cpu") {
		t.Fatal("the measurement's own anchor path")
	}
	for _, c := range []struct{ p, db, m string }{
		{p, "db", "mem"},
		{p, "other", "cpu"},
		{filepath.ToSlash(filepath.Join(dir, "schema")) + "/../schema/" + filepath.Base(p), "db", "cpu"},
		{p + "x", "db", "cpu"},
	} {
		if r.IsLocalAnchorFor(c.p, c.db, c.m) {
			t.Errorf("%q for %s/%s must not match", c.p, c.db, c.m)
		}
	}
	var nilReg *Registry
	if nilReg.IsLocalAnchorFor(p, "db", "cpu") {
		t.Error("nil registry")
	}
	if (&Registry{}).IsLocalAnchorFor(p, "db", "cpu") {
		t.Error("no LocalDir")
	}
}
