package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/basekick-labs/arc/internal/shutdown"
	"github.com/basekick-labs/arc/internal/telemetry"
	"github.com/rs/zerolog"
)

const testInstallationID2104 = "0f0f0f0f-0f0f-4f0f-8f0f-0f0f0f0f0f0f"

// #2104: with server.shutdown_timeout=5 and no egress, the final telemetry
// beacon took a fixed 5 s in a hook, the coordinator ran out of budget, and
// the buffer flush, WAL close and database close were skipped. The beacon is
// now the last component: it must find the buffer flush and the
// PriorityDatabase hooks already done when its request goes out (observed
// from inside the request, so a ctx-bounded hook would still fail this), and
// the shutdown must succeed well within its timeout.
func TestTelemetryBeaconRunsLastWithinTheBudget_2104(t *testing.T) {
	for _, tc := range []struct {
		name      string
		hookDelay time.Duration // an earlier hook spending the hooks' share
	}{
		{"hooks quick", 0},
		{"hook window spent", 500 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const timeout = time.Second
			coordinator := shutdown.New(timeout, zerolog.Nop())
			coordinator.SetComponentReserve(shutdownComponentReserve(timeout))

			var bufferFlushed, dbHookRan atomic.Bool
			var beaconSawBuffer, beaconSawDBHook atomic.Bool
			var hits atomic.Int32
			release := make(chan struct{})
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				hits.Add(1)
				beaconSawBuffer.Store(bufferFlushed.Load())
				beaconSawDBHook.Store(dbHookRan.Load())
				select { // no egress: never answers
				case <-release:
				case <-r.Context().Done():
				}
			}))
			defer func() { close(release); srv.Close() }()

			collector, err := telemetry.New(&telemetry.Config{
				Enabled: true, Endpoint: srv.URL, Interval: time.Hour, InstanceID: "test-2104",
			}, "test", zerolog.Nop())
			if err != nil {
				t.Fatal(err)
			}
			collector.RecordClient(telemetry.ClientKindArcli, testInstallationID2104, "26.12.1", "", "")

			// main.go order: telemetry registers before the buffer and
			// the database steps.
			registerTelemetryShutdown(coordinator, collector)
			coordinator.RegisterHook("http-drain", func(ctx context.Context) error {
				time.Sleep(tc.hookDelay)
				return nil
			}, shutdown.PriorityHTTPServer)
			coordinator.Register("arrow-buffer", shutdownFunc(func() error {
				bufferFlushed.Store(true)
				return nil
			}), shutdown.PriorityBuffer)
			coordinator.RegisterHook("iceberg", func(context.Context) error {
				dbHookRan.Store(true)
				return nil
			}, shutdown.PriorityDatabase)

			start := time.Now()
			if err := coordinator.Shutdown(); err != nil {
				t.Fatalf("shutdown failed: %v", err)
			}
			took := time.Since(start)

			if !bufferFlushed.Load() || !dbHookRan.Load() {
				t.Fatalf("buffer flushed=%v, database hook ran=%v: the beacon cost them their turn", bufferFlushed.Load(), dbHookRan.Load())
			}
			if hits.Load() != 1 {
				t.Fatalf("final beacon requests = %d, want 1", hits.Load())
			}
			if !beaconSawBuffer.Load() || !beaconSawDBHook.Load() {
				t.Fatalf("beacon went out before the buffer flush (%v) or the database hook (%v)", beaconSawBuffer.Load(), beaconSawDBHook.Load())
			}
			// Half of what is left, never the whole of it.
			if took > 900*time.Millisecond {
				t.Fatalf("shutdown took %v of its %v: the beacon ran to the deadline", took, timeout)
			}
		})
	}
}

// Past the deadline the beacon is skipped and the shutdown still succeeds:
// an unsent telemetry report must not become exit status 1.
func TestTelemetryBeaconSkippedPastDeadlineIsNotAFailure_2104(t *testing.T) {
	coordinator := shutdown.New(100*time.Millisecond, zerolog.Nop())
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { hits.Add(1) }))
	defer srv.Close()
	collector, err := telemetry.New(&telemetry.Config{
		Enabled: true, Endpoint: srv.URL, Interval: time.Hour, InstanceID: "test-2104",
	}, "test", zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	collector.RecordClient(telemetry.ClientKindArcli, testInstallationID2104, "26.12.1", "", "")
	registerTelemetryShutdown(coordinator, collector)
	coordinator.Register("database", shutdownFunc(func() error {
		time.Sleep(200 * time.Millisecond) // the last real step overruns
		return nil
	}), shutdown.PriorityDatabase)

	if err := coordinator.Shutdown(); err != nil {
		t.Fatalf("a skipped beacon must not fail the shutdown: %v", err)
	}
	if hits.Load() != 0 {
		t.Errorf("no beacon past the deadline, got %d requests", hits.Load())
	}
}
