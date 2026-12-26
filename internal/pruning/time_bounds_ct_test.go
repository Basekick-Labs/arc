package pruning

import (
	"context"
	"testing"
	"time"

	"github.com/rs/zerolog"
)

// pr-ct: a bare current_timestamp is a column in DuckDB when the table has
// one, and nothing the pruner can see proves it absent across tiers and
// peers: it never bounds a read. now() is unchanged.
func TestBareCurrentTimestampNeverBounds(t *testing.T) {
	p := NewPartitionPruner(zerolog.Nop())
	for _, q := range []string{
		"SELECT * FROM db.cpu WHERE time > CURRENT_TIMESTAMP - INTERVAL '5 minutes' ORDER BY time DESC LIMIT 100",
		"SELECT * FROM cpu WHERE time < current_timestamp",
		"SELECT * FROM cpu WHERE current_timestamp > time AND host = 'a'",
		"SELECT * FROM cpu WHERE time BETWEEN current_timestamp - INTERVAL 1 HOUR AND current_timestamp",
		"SELECT * FROM cpu WHERE time >= current_timestamp - INTERVAL '1 HOURS'",
		"SELECT * FROM cpu WHERE time < t.current_timestamp",
		`SELECT * FROM cpu WHERE time < "current_timestamp"`,
	} {
		if tr := p.ExtractTimeRange(q); tr != nil {
			t.Errorf("%q: range %+v, want none", q, tr)
		}
		if tr := ExtractTimeRangeAt(q, time.Now()); tr != nil {
			t.Errorf("%q: DELETE window %+v, want none", q, tr)
		}
		if tr := p.ExtractTimeRangeCtx(WithQueryFacts(context.Background()), q); tr != nil {
			t.Errorf("%q: ctx range %+v, want none", q, tr)
		}
	}
	nowQ := "SELECT * FROM db.cpu WHERE time > now() - INTERVAL '5 minutes'"
	tr := p.ExtractTimeRange(nowQ)
	if tr == nil {
		t.Fatalf("no range for %q", nowQ)
	}
	if d := time.Since(tr.Start); d < 4*time.Minute || d > 6*time.Minute {
		t.Fatalf("start %v (%v ago), want about 5 minutes ago", tr.Start, d)
	}
}
