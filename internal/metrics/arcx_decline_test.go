package metrics

import (
	"strings"
	"testing"
)

// The label sets are append-only: a reorder relabels history.
func TestArcxDeclineLabelSets(t *testing.T) {
	if got := strings.Join(ArcxDeclineModes(), ","); got != "shadow,serve" {
		t.Fatalf("modes %s", got)
	}
	want := "oracle,budget,cap,schema,footer,type,expression,shape,grammar,unknown,unrecognized"
	if got := strings.Join(ArcxDeclineClasses(), ","); got != want {
		t.Fatalf("classes %s, want %s", got, want)
	}
	for _, c := range ArcxDeclineClasses() {
		if c == declineInvalidClass {
			t.Fatal("invalid is the overflow cell, not a label")
		}
	}
}

func declineRow(t *testing.T, snap map[string]interface{}, mode string) map[string]int64 {
	t.Helper()
	row, ok := snap[mode].(map[string]int64)
	if !ok {
		t.Fatalf("arcx_decline has no %s row: %T", mode, snap[mode])
	}
	return row
}

func rowSum(row map[string]int64) int64 {
	var n int64
	for _, v := range row {
		n += v
	}
	return n
}

// declinedOf reads a mode's `declined` bucket from its own family.
func declinedOf(m *Metrics, mode string) int64 {
	if mode == DeclineModeShadow {
		return m.arcxShadowSnapshot()[ShadowDeclined]
	}
	return m.arcxServeSnapshot()[ServeDeclined]
}

// INVARIANT: for each mode, the sum over classes (invalid included) moves exactly
// with that mode's `declined`, and only that mode's. Counted as deltas: the
// counters are process-wide and other tests bump `declined` directly.
func TestArcxDeclineSumsToDeclined(t *testing.T) {
	m := &Metrics{}
	classes := append(ArcxDeclineClasses(), "invalid", "not-a-class", "")
	for _, mode := range ArcxDeclineModes() {
		other := DeclineModeServe
		if mode == DeclineModeServe {
			other = DeclineModeShadow
		}
		before := m.arcxDeclineSnapshot()
		sumBefore, otherBefore := rowSum(declineRow(t, before, mode)), rowSum(declineRow(t, before, other))
		decBefore, otherDecBefore := declinedOf(m, mode), declinedOf(m, other)

		for _, c := range classes {
			m.IncArcxDecline(mode, c)
		}

		after := m.arcxDeclineSnapshot()
		row := declineRow(t, after, mode)
		n := int64(len(classes))
		if got := rowSum(row) - sumBefore; got != n {
			t.Fatalf("%s row moved %d, want %d", mode, got, n)
		}
		if got := declinedOf(m, mode) - decBefore; got != n {
			t.Fatalf("%s declined moved %d, want %d (the row moved %d)", mode, got, n, n)
		}
		if rowSum(declineRow(t, after, other)) != otherBefore || declinedOf(m, other) != otherDecBefore {
			t.Fatalf("a %s decline moved the %s counters", mode, other)
		}
	}
}

func TestArcxDeclineCellsAndInvalid(t *testing.T) {
	m := &Metrics{}
	before := m.arcxDeclineSnapshot()
	cap0 := declineRow(t, before, "serve")["cap"]
	inv0 := declineRow(t, before, "serve")["invalid"]
	top0 := before["invalid"].(int64)
	shadowDec0, serveDec0 := declinedOf(m, DeclineModeShadow), declinedOf(m, DeclineModeServe)

	m.IncArcxDecline(DeclineModeServe, DeclineClassCap)
	m.IncArcxDecline(DeclineModeServe, "CAP") // closed and case-sensitive
	m.IncArcxDecline("off", DeclineClassCap)  // off never runs the engine
	m.IncArcxDecline("", "")

	after := m.arcxDeclineSnapshot()
	serve := declineRow(t, after, "serve")
	if serve["cap"] != cap0+1 || serve["invalid"] != inv0+1 {
		t.Fatalf("serve row %v", serve)
	}
	if got := after["invalid"].(int64); got != top0+2 {
		t.Fatalf("top-level invalid %d, want %d", got, top0+2)
	}
	// A bad mode names neither family, so neither `declined` moves.
	if declinedOf(m, DeclineModeShadow) != shadowDec0 || declinedOf(m, DeclineModeServe) != serveDec0+2 {
		t.Fatal("an unknown mode moved a declined bucket")
	}
	// Every cell present, zeros included.
	for _, mode := range ArcxDeclineModes() {
		row := declineRow(t, after, mode)
		if len(row) != len(ArcxDeclineClasses())+1 {
			t.Fatalf("%s row has %d cells: %v", mode, len(row), row)
		}
		for _, c := range append(ArcxDeclineClasses(), "invalid") {
			if _, ok := row[c]; !ok {
				t.Fatalf("%s row lacks %q", mode, c)
			}
		}
	}
}

func TestArcxDeclineInSnapshot(t *testing.T) {
	snap := Get().Snapshot()
	d, ok := snap["arcx_decline"].(map[string]interface{})
	if !ok {
		t.Fatalf("snapshot has no arcx_decline map: %T", snap["arcx_decline"])
	}
	for _, mode := range ArcxDeclineModes() {
		declineRow(t, d, mode)
	}
	if _, ok := d["invalid"].(int64); !ok {
		t.Fatalf("arcx_decline lacks a top-level invalid: %v", d)
	}
}
