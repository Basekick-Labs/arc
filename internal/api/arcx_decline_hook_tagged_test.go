//go:build cgo && arcx_engine

package api

import (
	"testing"

	"github.com/rs/zerolog"

	"github.com/basekick-labs/arc/internal/arcxengine"
	"github.com/basekick-labs/arc/internal/metrics"
)

// The hook's ArcxDecline moves arcx_decline[mode][class] and the mode's `declined`
// together, through the real metrics singleton. The class is an old engine's (an
// empty reason): a mixed build counts `unknown`.
func TestArcxDeclineHookCountsUnknownAndDeclined(t *testing.T) {
	read := func(mode string) (cell, declined int64) {
		snap := metrics.Get().Snapshot()
		cell = snap["arcx_decline"].(map[string]interface{})[mode].(map[string]int64)[metrics.DeclineClassUnknown]
		if mode == metrics.DeclineModeShadow {
			return cell, snap["arcx_shadow"].(map[string]int64)[metrics.ShadowDeclined]
		}
		return cell, snap["arcx_serve"].(map[string]int64)[metrics.ServeDeclined]
	}
	m := arcxMetrics{logger: zerolog.Nop()}
	class := arcxengine.ErrUnsupported{}.Class()
	if class != metrics.DeclineClassUnknown {
		t.Fatalf("empty decline class %q", class)
	}
	for _, mode := range metrics.ArcxDeclineModes() {
		cell0, dec0 := read(mode)
		m.ArcxDecline("scan", mode, class)
		cell1, dec1 := read(mode)
		if cell1 != cell0+1 || dec1 != dec0+1 {
			t.Fatalf("%s: unknown %d→%d, declined %d→%d; want both +1", mode, cell0, cell1, dec0, dec1)
		}
	}
}

// A decline passed to ArcxServeOutcome is refused: counted there, it would move
// arcx_serve.declined without its arcx_decline cell, and the row would trail the
// bucket for good. The other outcomes still count.
func TestArcxServeOutcomeRefusesDeclined(t *testing.T) {
	serve := func() map[string]int64 { return metrics.Get().Snapshot()["arcx_serve"].(map[string]int64) }
	m := arcxMetrics{logger: zerolog.Nop()}
	before := serve()
	m.ArcxServeOutcome("scan", metrics.ServeDeclined)
	m.ArcxServeOutcome("scan", metrics.ServeServed)
	after := serve()
	if after[metrics.ServeDeclined] != before[metrics.ServeDeclined] {
		t.Fatalf("declined moved %d → %d through ArcxServeOutcome", before[metrics.ServeDeclined], after[metrics.ServeDeclined])
	}
	if after["invalid"] != before["invalid"] {
		t.Fatal("a refused decline must not count as invalid either")
	}
	if after[metrics.ServeServed] != before[metrics.ServeServed]+1 {
		t.Fatal("served stopped counting")
	}
}
