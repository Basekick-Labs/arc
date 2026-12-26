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
