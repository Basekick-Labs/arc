//go:build !cgo || !arcx_engine

package arcxrouter

import (
	"testing"

	"github.com/basekick-labs/arc/internal/arcxengine"
	"github.com/basekick-labs/arc/internal/metrics"
)

// The stub engine's decline goes down the same counting path as a real one. Its
// reason has no class prefix, so it reads as unrecognized: proof the count carries
// the parsed class, next to the empty-reason `unknown` above.
func TestCountEngineDeclineStubEngine(t *testing.T) {
	_, err := arcxengine.QueryStream("SELECT 1", arcxengine.Context{})
	r := &declineRec{}
	class, declined := countEngineDecline(r, "scan", metrics.DeclineModeShadow, err)
	if !declined || class != metrics.DeclineClassUnrecognized {
		t.Fatalf("stub decline: %q %v (%v)", class, declined, err)
	}
	if len(r.got) != 1 || r.got[0] != "scan/shadow/unrecognized" {
		t.Fatalf("recorded %v", r.got)
	}
}
