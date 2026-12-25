package metrics

import "testing"

func TestArcxPlanOutcomeClosedLabels(t *testing.T) {
	m := &Metrics{}
	before := m.arcxPlanSnapshot()
	row := before["scan"].(map[string]int64)
	planned, outside := row["planned"], row["outside_local"]
	inv := before["invalid"].(int64)

	m.IncArcxPlanOutcome("scan", PlanPlanned)
	m.IncArcxPlanOutcome("scan", "outside_local")
	m.IncArcxPlanOutcome("scan", "not-a-reason")
	m.IncArcxPlanOutcome("no-such-shape", "planned")

	after := m.arcxPlanSnapshot()
	row = after["scan"].(map[string]int64)
	if row["planned"] != planned+1 || row["outside_local"] != outside+1 {
		t.Fatalf("scan row %v", row)
	}
	if got := after["invalid"].(int64); got != inv+2 {
		t.Fatalf("invalid %d, want %d", got, inv+2)
	}
	// Every cell present, zeros included.
	for _, shape := range ArcxPlanShapes() {
		r, ok := after[shape].(map[string]int64)
		if !ok || len(r) != len(ArcxPlanOutcomes()) {
			t.Fatalf("shape %s: %v", shape, after[shape])
		}
	}
}
