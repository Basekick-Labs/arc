//go:build cgo && arcx_engine

package arcxengine

import "testing"

// Mixed build, old engine: a pre-ur-1 engine leaves *out_err NULL on a decline.
// takeErr reads that as "", which counts as unknown, never as unrecognized.
func TestOldEngineNullReasonIsUnknown(t *testing.T) {
	if got := (ErrUnsupported{msg: takeErr(nil)}).Class(); got != ClassUnknown {
		t.Fatalf("NULL reason class %q, want %q", got, ClassUnknown)
	}
}

// The linked engine's decline crosses the FFI with a class from the closed set, on
// both entries. unknown here means a pre-ur-1 libarcx.a was linked.
func TestLinkedEngineDeclineCarriesAClass(t *testing.T) {
	const sql = "SELECT 1 FROM read_parquet(['/nonexistent/a.parquet']) JOIN x USING (y)"
	_, err1 := Query(sql, Context{})
	_, err2 := QueryStream(sql, Context{})
	for _, err := range []error{err1, err2} {
		u, ok := err.(ErrUnsupported)
		if !ok {
			t.Fatalf("expected a decline, got %v", err)
		}
		known := false
		for _, c := range DeclineClasses() {
			known = known || u.Class() == c
		}
		if !known {
			t.Fatalf("decline %q has class %q", u.Error(), u.Class())
		}
	}
}
