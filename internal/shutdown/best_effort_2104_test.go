package shutdown

import (
	"testing"
	"time"

	"github.com/rs/zerolog"
)

type bestEffortComp struct{ mockShutdownable }

func (*bestEffortComp) ShutdownBestEffort() {}

// #2104: a best-effort component reached after the deadline is skipped
// without failing the shutdown, so a step no data depends on (the final
// telemetry beacon) cannot turn a clean stop into exit status 1.
func TestBestEffortComponentSkippedAfterDeadlineIsNotAnError_2104(t *testing.T) {
	c := New(100*time.Millisecond, zerolog.Nop())
	last := &mockShutdownable{closeDelay: 200 * time.Millisecond} // overruns the deadline
	c.Register("last-required", last, PriorityDatabase)
	beacon := &bestEffortComp{}
	c.Register("beacon", beacon, PriorityDatabase+10)

	if err := c.Shutdown(); err != nil {
		t.Fatalf("skipping only a best-effort component must not fail the shutdown: %v", err)
	}
	if !last.closeCalled {
		t.Error("the required component must have run")
	}
	if beacon.closeCalled {
		t.Error("the best-effort component must be skipped once the deadline has passed")
	}
}

// Best effort does not excuse the components after it: a required
// component skipped after the deadline still fails the shutdown.
func TestBestEffortDoesNotMaskARequiredSkip_2104(t *testing.T) {
	c := New(100*time.Millisecond, zerolog.Nop())
	c.Register("slow", &mockShutdownable{closeDelay: 200 * time.Millisecond}, PriorityHTTPServer)
	c.Register("beacon", &bestEffortComp{}, PriorityBuffer)
	required := &mockShutdownable{}
	c.Register("db", required, PriorityDatabase)

	if err := c.Shutdown(); err == nil {
		t.Fatal("a skipped required component must still fail the shutdown")
	}
	if required.closeCalled {
		t.Error("the required component should have been skipped")
	}
}

// Within the deadline a best-effort component runs like any other.
func TestBestEffortComponentRunsWithinDeadline_2104(t *testing.T) {
	c := New(time.Second, zerolog.Nop())
	beacon := &bestEffortComp{}
	c.Register("beacon", beacon, PriorityDatabase+10)
	if err := c.Shutdown(); err != nil {
		t.Fatal(err)
	}
	if !beacon.closeCalled {
		t.Error("best-effort component must run while the deadline holds")
	}
}
