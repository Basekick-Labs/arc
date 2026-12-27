package metrics

import "testing"

// Untagged on purpose, like the shadow test: the serve counters' call sites live
// behind the `arcx_engine` build tag, which Arc's CI never compiles. This pins
// every exported constant to its own slot and an unknown label to `invalid`.
func TestArcxServeOutcomeLabelsAreClosedAndComplete(t *testing.T) {
	m := &Metrics{}
	labels := []string{ServeServed, ServeDeclined, ServeError, ServeFileRemoved, ServeNoStreamer, ServeCanceled, ServeCorrupt, ServeLimit, ServeStreamRefused}
	for _, label := range labels {
		before := m.arcxServeSnapshot()
		m.IncArcxServeOutcome(label)
		after := m.arcxServeSnapshot()
		for name, v := range after {
			want := before[name]
			if name == label {
				want++
			}
			if v != want {
				t.Fatalf("IncArcxServeOutcome(%q): %s went %d → %d, want %d", label, name, before[name], v, want)
			}
		}
	}
	consts := map[string]bool{}
	for _, l := range labels {
		consts[l] = true
	}
	for _, name := range ArcxServeOutcomes() {
		if !consts[name] {
			t.Fatalf("outcome %q has no exported constant", name)
		}
	}
}

func TestArcxServeUnknownOutcomeIsInvalid(t *testing.T) {
	m := &Metrics{}
	before := m.arcxServeSnapshot()["invalid"]
	m.IncArcxServeOutcome("serve") // a plausible typo
	if got := m.arcxServeSnapshot()["invalid"]; got != before+1 {
		t.Fatalf("unknown label did not land in invalid (got %d, want %d)", got, before+1)
	}
}

// The serve table is exposed next to the shadow one in the JSON snapshot.
func TestArcxServeInSnapshot(t *testing.T) {
	snap := Get().Snapshot()
	serve, ok := snap["arcx_serve"].(map[string]int64)
	if !ok {
		t.Fatalf("snapshot has no arcx_serve map: %T", snap["arcx_serve"])
	}
	for _, name := range append(ArcxServeOutcomes(), "invalid") {
		if _, ok := serve[name]; !ok {
			t.Fatalf("arcx_serve snapshot lacks %q", name)
		}
	}
}
