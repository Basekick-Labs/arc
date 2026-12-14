package api

import (
	"encoding/json"
	"io"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/basekick-labs/arc/internal/database"
	"github.com/basekick-labs/arc/internal/metrics"
	"github.com/basekick-labs/arc/internal/storage"
	"github.com/rs/zerolog"
)

// #2055: /health carries what each tier's store answered this node's writes,
// beside the credential state; it reports and routes nothing.

func healthWriteServer(t *testing.T, hot, cold func() storage.WriteHealth) *Server {
	t.Helper()
	s := NewServer(DefaultServerConfig(), zerolog.Nop())
	s.SetStorageStatus(func() map[string]database.StorageTierStatus {
		return map[string]database.StorageTierStatus{
			"hot": {Backend: "s3", Credentials: "static_keys", State: "ok"},
		}
	}, true)
	s.SetStorageWriteHealth("hot", hot)
	s.SetStorageWriteHealth("cold", cold)
	s.RegisterRoutes()
	s.RegisterMetricsRoutes(nil)
	s.MarkReady()
	return s
}

func probeJSON(t *testing.T, s *Server, path string) (int, map[string]any) {
	t.Helper()
	resp, err := s.app.Test(httptest.NewRequest("GET", path, nil), 2000)
	if err != nil {
		t.Fatal(err)
	}
	var body map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, body
}

func TestHealthReportsStorageWriteOutcomes(t *testing.T) {
	failedAt := time.Date(2026, 12, 14, 20, 0, 0, 0, time.UTC)
	failing := func() storage.WriteHealth {
		return storage.WriteHealth{LastWrite: storage.WriteFailed, ConsecutiveFailures: 7, LastFailed: &failedAt}
	}
	coldCalled := false
	cold := func() storage.WriteHealth {
		coldCalled = true
		return storage.WriteHealth{LastWrite: storage.WriteFailed, ConsecutiveFailures: 2, LastFailed: &failedAt}
	}
	s := healthWriteServer(t, failing, cold)

	code, body := probeJSON(t, s, "/health")
	if code != 200 || body["status"] != "ok" {
		t.Fatalf("/health = %d %v; liveness must stay 200/ok while writes fail", code, body["status"])
	}
	hot := body["storage"].(map[string]any)["hot"].(map[string]any)
	if hot["state"] != "ok" {
		t.Fatalf("credential state changed: %v", hot["state"])
	}
	if hot["last_write"] != "failed" || hot["consecutive_write_failures"] != float64(7) ||
		hot["last_write_failed_at"] != "2026-12-14T20:00:00Z" {
		t.Fatalf("hot = %v", hot)
	}
	if _, ok := hot["last_write_ok_at"]; ok {
		t.Fatalf("hot reports a success that never happened: %v", hot)
	}
	// No cold entry in the credential status: none is invented for it.
	if _, ok := body["storage"].(map[string]any)["cold"]; ok {
		t.Fatalf("cold entry invented: %v", body["storage"])
	}

	// Report only: readiness, even with the credential knob on, is untouched.
	for _, p := range []string{"/ready", "/ready/write", "/ready/read"} {
		if code, _ := probeJSON(t, s, p); code != 200 {
			t.Fatalf("%s = %d while writes fail; write outcomes must route nothing", p, code)
		}
	}

	// The gauge samples every wired tier, cold included.
	resp, err := s.app.Test(httptest.NewRequest("GET", "/metrics", nil), 2000)
	if err != nil {
		t.Fatal(err)
	}
	text, _ := io.ReadAll(resp.Body)
	for _, line := range []string{
		`arc_storage_write_consecutive_failures{tier="hot"} 7`,
		`arc_storage_write_consecutive_failures{tier="cold"} 2`,
	} {
		if !strings.Contains(string(text), line) {
			t.Fatalf("/metrics lacks %q", line)
		}
	}
	if !coldCalled {
		t.Fatal("cold source never sampled")
	}
	if n := metrics.Get().StorageWriteConsecutiveFailures("hot"); n != 7 {
		t.Fatalf("hot gauge = %d", n)
	}
}

// Nothing written yet: no write fields at all, so a reader that never writes
// never reads as failing.
func TestHealthOmitsWriteOutcomesBeforeAnyWrite(t *testing.T) {
	s := healthWriteServer(t, func() storage.WriteHealth { return storage.WriteHealth{} }, nil)
	_, body := probeJSON(t, s, "/health")
	hot := body["storage"].(map[string]any)["hot"].(map[string]any)
	for _, k := range []string{"last_write", "consecutive_write_failures", "last_write_ok_at", "last_write_failed_at"} {
		if _, ok := hot[k]; ok {
			t.Fatalf("hot carries %q before any write: %v", k, hot)
		}
	}
	// A tier with no source samples 0.
	s.sampleStorageWriteHealth()
	if n := metrics.Get().StorageWriteConsecutiveFailures("cold"); n != 0 {
		t.Fatalf("unwired cold gauge = %d", n)
	}
}

// Once a tier has been written, the failure count stays in the payload at 0,
// so a consumer reads 0 rather than a missing field when writes recover.
func TestHealthKeepsZeroFailuresOnceWritten(t *testing.T) {
	okAt := time.Date(2026, 12, 14, 20, 0, 0, 0, time.UTC)
	s := healthWriteServer(t, func() storage.WriteHealth {
		return storage.WriteHealth{LastWrite: storage.WriteOK, LastOK: &okAt}
	}, nil)
	_, body := probeJSON(t, s, "/health")
	hot := body["storage"].(map[string]any)["hot"].(map[string]any)
	if hot["last_write"] != "ok" || hot["consecutive_write_failures"] != float64(0) {
		t.Fatalf("hot = %v", hot)
	}
}
