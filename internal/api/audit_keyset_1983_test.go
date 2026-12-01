package api

import (
	"database/sql"
	"encoding/json"
	"io"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"testing"
	"time"

	"github.com/basekick-labs/arc/internal/audit"
	"github.com/basekick-labs/arc/internal/config"
	"github.com/gofiber/fiber/v2"
	"github.com/rs/zerolog"
)

// #1983: the keyset walk the docs recommend for GET /api/v1/audit/logs —
// until = the last row's timestamp string exactly as returned, dropping ids
// already seen — visits every row exactly once, across a tie group split by a
// page boundary and with nanosecond timestamps, under a filter. This pins the
// JSON -> RFC3339 -> Until round trip: the returned timestamp must match its
// own row through the inclusive `timestamp <= ?`.
func TestAuditLogsKeysetWalk(t *testing.T) {
	db, err := sql.Open("sqlite3", filepath.Join(t.TempDir(), "audit.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	al, err := audit.NewLogger(&audit.LoggerConfig{DB: db, Config: &config.AuditLogConfig{Enabled: true, RetentionDays: 90}, Logger: zerolog.Nop()})
	if err != nil {
		t.Fatal(err)
	}
	al.Start()
	stopped := false
	t.Cleanup(func() {
		if !stopped {
			al.Stop()
		}
	})

	base := time.Now().UTC().Truncate(time.Second).Add(123456789 * time.Nanosecond)
	// Offsets in ms from base; three rows share base+0 (a tie group), and every
	// timestamp has nanosecond digits, which a client that re-formats at
	// millisecond precision would lose.
	offsets := []int{-3000, -2000, 0, 0, -1000, 0, 1000, 2000, -1500}
	for i, off := range offsets {
		ts := base.Add(time.Duration(off) * time.Millisecond)
		if off != 0 {
			ts = ts.Add(time.Duration(i) * time.Nanosecond)
		}
		al.LogEvent(&audit.AuditEvent{
			Timestamp: ts,
			EventType: "data.write", Actor: "w", Method: "POST", Path: "/api/v1/write", StatusCode: 204,
		})
		// A non-matching row, so the walk runs under a filter that sorts in a
		// temp b-tree rather than walking the timestamp index.
		al.LogEvent(&audit.AuditEvent{Timestamp: ts, EventType: "auth.failed", Actor: "x", Method: "POST", Path: "/api/v1/write", StatusCode: 401})
	}
	al.Stop() // drains the writer
	stopped = true

	h := NewAuditHandler(al, nil, nil, zerolog.Nop())
	app := fiber.New()
	app.Get("/logs", h.queryLogs) // license gate is not under test

	type row struct {
		ID        int64  `json:"id"`
		Timestamp string `json:"timestamp"`
	}
	get := func(q url.Values) []row {
		t.Helper()
		resp, err := app.Test(httptest.NewRequest("GET", "/logs?"+q.Encode(), nil), -1)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != 200 {
			t.Fatalf("GET /logs?%s: %d %s", q.Encode(), resp.StatusCode, body)
		}
		var out struct {
			Data []row `json:"data"`
		}
		if err := json.Unmarshal(body, &out); err != nil {
			t.Fatal(err)
		}
		return out.Data
	}

	all := get(url.Values{"event_type": {"data.write"}, "limit": {"1000"}})
	if len(all) != len(offsets) {
		t.Fatalf("stored %d data.write rows, want %d", len(all), len(offsets))
	}

	// limit must exceed the tie group (3), or the cursor cannot advance past it.
	var walked []int64
	seen := map[int64]bool{}
	q := url.Values{"event_type": {"data.write"}, "limit": {"4"}}
	for pages := 0; ; pages++ {
		if pages > 20 {
			t.Fatalf("keyset walk did not finish; walked %v", walked)
		}
		page := get(q)
		fresh := 0
		for _, r := range page {
			if !seen[r.ID] {
				seen[r.ID] = true
				walked = append(walked, r.ID)
				fresh++
			}
		}
		if fresh == 0 {
			break
		}
		q.Set("until", page[len(page)-1].Timestamp) // verbatim; Encode escapes it
	}

	want := make([]int64, len(all))
	for i, r := range all {
		want[i] = r.ID
	}
	if len(walked) != len(want) {
		t.Fatalf("keyset walk visited %v, want %v", walked, want)
	}
	for i := range want {
		if walked[i] != want[i] {
			t.Fatalf("keyset walk visited %v, want %v", walked, want)
		}
	}
}
