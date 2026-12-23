package telemetry

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"
)

// hangingEndpoint is a telemetry endpoint that accepts and never answers,
// as a node with no egress sees it. The handler is released before the
// server closes, or Close would wait on it.
func hangingEndpoint(t *testing.T) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	var hits atomic.Int32
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(func() {
		close(release)
		srv.Close()
	})
	return srv, &hits
}

func newPendingCollector(t *testing.T, endpoint string) *Collector {
	t.Helper()
	c, err := New(&Config{Enabled: true, Endpoint: endpoint, Interval: time.Hour, InstanceID: "test-2104"}, "test", zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	c.RecordClient(ClientKindArcli, goodID, "26.09.1", "", "")
	return c
}

// #2104: the final beacon is bounded by the caller's context. It used to
// run on a 5 s deadline of its own, so an unreachable endpoint cost the
// whole shutdown budget at server.shutdown_timeout=5.
func TestStop_FinalBeaconBoundedByContext_2104(t *testing.T) {
	srv, hits := hangingEndpoint(t)
	c := newPendingCollector(t, srv.URL)

	ctx, cancel := context.WithTimeout(context.Background(), 400*time.Millisecond)
	defer cancel()
	start := time.Now()
	c.Stop(ctx)
	took := time.Since(start)

	if hits.Load() != 1 {
		t.Fatalf("final beacon must be attempted once, got %d requests", hits.Load())
	}
	// Half of what is left: ~200 ms, well before the caller's deadline.
	if took > 350*time.Millisecond {
		t.Fatalf("Stop took %v; the beacon must take at most half of the 400 ms left", took)
	}
	if !c.clients.pending() {
		t.Error("a beacon that did not go out must leave its window pending")
	}
}

func TestStop_ExpiredContextSendsNothing_2104(t *testing.T) {
	srv, hits := hangingEndpoint(t)
	c := newPendingCollector(t, srv.URL)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	start := time.Now()
	c.Stop(ctx)
	if took := time.Since(start); took > 100*time.Millisecond {
		t.Fatalf("Stop on an expired context took %v", took)
	}
	if n := hits.Load(); n != 0 {
		t.Fatalf("no beacon may be sent with no time left, got %d requests", n)
	}
}

// With almost no time left (half of it under finalBeaconMin) the beacon is
// not attempted: it could not complete and would only log a failed send.
func TestStop_AlmostSpentContextSendsNothing_2104(t *testing.T) {
	srv, hits := hangingEndpoint(t)
	c := newPendingCollector(t, srv.URL)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer cancel()
	c.Stop(ctx)
	if n := hits.Load(); n != 0 {
		t.Fatalf("no beacon below finalBeaconMin, got %d requests", n)
	}
}

// The initial beacon goes out as soon as Start runs; a stop right after,
// with no egress, must abort it rather than wait on it.
func TestStop_AbortsInFlightInitialBeacon_2104(t *testing.T) {
	srv, hits := hangingEndpoint(t)
	c, err := New(&Config{Enabled: true, Endpoint: srv.URL, Interval: time.Hour, InstanceID: "test-2104"}, "test", zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	c.Start()
	deadline := time.Now().Add(2 * time.Second)
	for hits.Load() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("initial beacon never arrived")
		}
		time.Sleep(5 * time.Millisecond)
	}
	start := time.Now()
	c.Stop(context.Background()) // nothing pending: no final beacon
	if took := time.Since(start); took > 200*time.Millisecond {
		t.Fatalf("Stop waited %v on the in-flight initial beacon", took)
	}
	if n := hits.Load(); n != 1 {
		t.Fatalf("want only the initial beacon, got %d requests", n)
	}
}

func TestFinalBeaconTimeout_2104(t *testing.T) {
	if d := finalBeaconTimeout(context.Background()); d != finalBeaconMax {
		t.Errorf("no deadline: %v, want the cap %v", d, finalBeaconMax)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if d := finalBeaconTimeout(ctx); d != finalBeaconMax {
		t.Errorf("30 s left: %v, want the cap %v", d, finalBeaconMax)
	}
	ctx2, cancel2 := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel2()
	if d := finalBeaconTimeout(ctx2); d > 2*time.Second || d < 1900*time.Millisecond {
		t.Errorf("4 s left: %v, want about half", d)
	}
	done, cancel3 := context.WithCancel(context.Background())
	cancel3()
	if d := finalBeaconTimeout(done); d != 0 {
		t.Errorf("done context: %v, want 0", d)
	}
}
