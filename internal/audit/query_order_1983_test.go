package audit

import (
	"context"
	"database/sql"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"github.com/basekick-labs/arc/internal/config"
	"github.com/rs/zerolog"
)

// newFileTestLogger opens the audit schema on a file database, so every
// pooled connection sees the same rows (":memory:" is per connection).
func newFileTestLogger(t *testing.T) *Logger {
	t.Helper()
	db, err := sql.Open("sqlite3", filepath.Join(t.TempDir(), "audit.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	l, err := NewLogger(&LoggerConfig{
		DB:     db,
		Config: &config.AuditLogConfig{Enabled: true, RetentionDays: 90},
		Logger: zerolog.Nop(),
	})
	if err != nil {
		t.Fatal(err)
	}
	return l
}

// Rows that share a timestamp come back newest id first under every filter
// (#1983). Without the explicit tiebreak the unfiltered query happened to
// return them id DESC (it walks idx_audit_timestamp, whose entries carry the
// rowid), while a query filtered on event_type, actor or database sorts the
// matching rows in a temp b-tree on timestamp alone and returned the same pair
// id ASC — so the same two events swapped places depending on the filter.
// Only the event_type, actor, database and event_type_since_until subtests fail
// without the tiebreak; unfiltered and since_until walk the timestamp index and
// passed before it too.
func TestQueryOrdersTiesByIDDescending(t *testing.T) {
	l := newFileTestLogger(t)

	t0 := time.Date(2026, 11, 30, 12, 0, 0, 123456789, time.UTC)
	before, after := t0.Add(-time.Second), t0.Add(time.Second)
	ev := func(ts time.Time, typ, actor, db string) *AuditEvent {
		return &AuditEvent{Timestamp: ts, EventType: typ, Actor: actor, Database: db, Method: "POST", Path: "/api/v1/write", StatusCode: 204}
	}
	// Inserted in this order, so ids ascend down the list. Ties at t0 are
	// interleaved with non-matching rows at the same instant.
	batch := []*AuditEvent{
		ev(before, "data.write", "w", "db1"),
		ev(t0, "data.write", "w", "db1"),
		ev(t0, "auth.failed", "x", "db2"),
		ev(t0, "data.write", "w", "db1"),
		ev(after, "data.write", "w", "db1"),
		ev(t0, "data.write", "w", "db1"),
		ev(t0, "auth.failed", "x", "db2"),
		ev(before, "data.write", "w", "db1"),
	}
	l.flushBatch(batch)

	ctx := context.Background()
	all, err := l.Query(ctx, &QueryFilter{Limit: 100})
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != len(batch) {
		t.Fatalf("stored %d rows, want %d", len(all), len(batch))
	}

	// The expected order is computed from the stored rows, independently of
	// the query under test: timestamp DESC, then id DESC.
	want := func(keep func(AuditEntry) bool) []int64 {
		var rows []AuditEntry
		for _, e := range all {
			if keep(e) {
				rows = append(rows, e)
			}
		}
		sort.Slice(rows, func(i, j int) bool {
			if !rows[i].Timestamp.Equal(rows[j].Timestamp) {
				return rows[i].Timestamp.After(rows[j].Timestamp)
			}
			return rows[i].ID > rows[j].ID
		})
		ids := make([]int64, len(rows))
		for i, e := range rows {
			ids[i] = e.ID
		}
		return ids
	}
	inRange := func(e AuditEntry) bool { return !e.Timestamp.Before(before) && !e.Timestamp.After(t0) }

	cases := []struct {
		name   string
		filter QueryFilter
		keep   func(AuditEntry) bool
	}{
		{"unfiltered", QueryFilter{}, func(AuditEntry) bool { return true }},
		{"event_type", QueryFilter{EventType: "data.write"}, func(e AuditEntry) bool { return e.EventType == "data.write" }},
		{"actor", QueryFilter{Actor: "w"}, func(e AuditEntry) bool { return e.Actor == "w" }},
		{"database", QueryFilter{Database: "db1"}, func(e AuditEntry) bool { return e.Database == "db1" }},
		{"since_until", QueryFilter{Since: before, Until: t0}, inRange},
		{"event_type_since_until", QueryFilter{EventType: "data.write", Since: before, Until: t0},
			func(e AuditEntry) bool { return e.EventType == "data.write" && inRange(e) }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := tc.filter
			f.Limit = 100
			got, err := l.Query(ctx, &f)
			if err != nil {
				t.Fatal(err)
			}
			gotIDs := make([]int64, len(got))
			for i, e := range got {
				gotIDs[i] = e.ID
			}
			if w := want(tc.keep); !equalIDs(gotIDs, w) {
				t.Fatalf("ids = %v, want %v (timestamp DESC, id DESC)", gotIDs, w)
			}

			// Offset paging over unchanged data walks every row exactly once,
			// pages splitting the tie group included.
			var paged []int64
			for off := 0; ; off += 2 {
				p := tc.filter
				p.Limit, p.Offset = 2, off
				page, err := l.Query(ctx, &p)
				if err != nil {
					t.Fatal(err)
				}
				if len(page) == 0 {
					break
				}
				for _, e := range page {
					paged = append(paged, e.ID)
				}
			}
			if !equalIDs(paged, gotIDs) {
				t.Fatalf("paged ids = %v, want %v", paged, gotIDs)
			}
		})
	}
}

func equalIDs(a, b []int64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
