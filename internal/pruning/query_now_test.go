package pruning

import (
	"context"
	"testing"
	"time"

	"github.com/rs/zerolog"
)

func TestIntervalAtGrammar(t *testing.T) {
	now := time.Date(2026, 3, 31, 10, 30, 0, 0, time.UTC)
	if got, err := QuotedIntervalAt(now, false, " 2  Hours "); err != nil || !got.Equal(now.Add(-2*time.Hour)) {
		t.Errorf("quoted: %v %v", got, err)
	}
	if got, err := IntervalAt(now, true, "007", "DAY"); err != nil || !got.Equal(now.AddDate(0, 0, 7)) {
		t.Errorf("unquoted: %v %v", got, err)
	}
	for _, c := range []struct{ amount, unit string }{
		{"-2", "hour"}, {"+2", "hour"}, {"1.5", "hour"}, {"", "hour"}, {"2", "year"},
		{"1000001", "second"}, {"2", "hou"},
		// Outside years 0001-9999 (DuckDB answers a BC or five-digit year).
		{"1000000", "month"}, {"999999", "week"},
	} {
		if got, err := IntervalAt(now, c.amount != "999999", c.amount, c.unit); err == nil {
			t.Errorf("IntervalAt(%q, %q) = %v, want an error", c.amount, c.unit, got)
		}
	}
	for _, lit := range []string{"1h", "1 day 2 hours", "-2 hours", "1.5 hours", "2", "hour"} {
		if got, err := QuotedIntervalAt(now, false, lit); err == nil {
			t.Errorf("QuotedIntervalAt(%q) = %v, want an error", lit, got)
		}
	}
}

// The pruner reads ctx's pinned instant, through the memo and without it,
// and the transform cache key follows it.
func TestPinnedInstantDrivesRangeAndCacheKey(t *testing.T) {
	pin := time.Date(2026, 3, 31, 10, 59, 59, 999999000, time.UTC)
	p := NewPartitionPruner(zerolog.Nop())
	p.SetClock(func() time.Time { return pin })
	const q = "SELECT * FROM cpu WHERE time > now() - INTERVAL '1 hour'"
	ctx := WithQueryNow(context.Background(), pin.Add(500)) // truncated to the µs
	if got, _ := QueryNow(ctx); !got.Equal(pin) {
		t.Fatalf("pin %s, want %s", got, pin)
	}
	want := pin.Add(-time.Hour)
	if tr := p.ExtractTimeRangeCtx(ctx, q); tr == nil || !tr.Start.Equal(want) {
		t.Errorf("no memo: %v", tr)
	}
	if tr := p.ExtractTimeRangeCtx(WithQueryFacts(ctx), q); tr == nil || !tr.Start.Equal(want) {
		t.Errorf("memo: %v", tr)
	}
	// Two pins in one hour key alike; a pin whose range starts an hour later
	// does not.
	k1 := p.CacheEpochCtx(ctx, q)
	k2 := p.CacheEpochCtx(WithQueryNow(context.Background(), pin.Add(-30*time.Minute)), q)
	k3 := p.CacheEpochCtx(WithQueryNow(context.Background(), pin.Add(time.Microsecond)), q)
	if k1 != k2 || k1 == k3 {
		t.Errorf("cache keys: %s %s %s", k1, k2, k3)
	}
}
