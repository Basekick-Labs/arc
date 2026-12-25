package pruning

import (
	"testing"
	"time"
)

// All-caps plural units read as their unit. Before rt-1a the plural was
// stripped before lowering ("DAYS" stayed "DAYS"), so these gave no range and
// Arc's DuckDB path read the measurement unpruned.
func TestExtractTimeRangeCapitalisedUnits(t *testing.T) {
	now := time.Date(2026, 3, 31, 10, 30, 0, 123456000, time.UTC)
	for _, c := range []struct {
		where string
		want  time.Time
	}{
		{"time >= now() - INTERVAL 30 DAYS", now.AddDate(0, 0, -30)},
		{"time >= now() - INTERVAL '30 DAYS'", now.AddDate(0, 0, -30)},
		{"time >= now() - INTERVAL 2 HOURS", now.Add(-2 * time.Hour)},
		{"time >= NOW() - INTERVAL '90 SECONDS'", now.Add(-90 * time.Second)},
		{"time >= now() - INTERVAL 5 MINUTES", now.Add(-5 * time.Minute)},
		{"time >= now() - INTERVAL '2 WEEKS'", now.AddDate(0, 0, -14)},
		{"time >= now() - INTERVAL 1 MONTHS", time.Date(2026, 2, 28, 10, 30, 0, 123456000, time.UTC)},
		// A bare current_timestamp bounds only where no column can have
		// that name (pr-ct, boundClock): read as such here.
		{"time >= CURRENT_TIMESTAMP - INTERVAL 1 DAYS", now.AddDate(0, 0, -1)},
	} {
		tr := extractTimeRangeAt("SELECT * FROM cpu WHERE "+c.where, now, true)
		if tr == nil || !tr.Start.Equal(c.want) {
			t.Errorf("%s: range %v, want start %s", c.where, tr, c.want)
		}
	}
	// Spellings DuckDB rejects still give no range: Go's case folding takes
	// the Kelvin sign for k and the long s for s, DuckDB does not.
	for _, where := range []string{
		"time >= now() - INTERVAL '2 weeK'",
		"time >= now() - INTERVAL '2 ſeconds'",
	} {
		if tr := ExtractTimeRangeAt("SELECT * FROM cpu WHERE "+where, now); tr != nil {
			t.Errorf("%s: range %v, want none", where, tr)
		}
	}
}
