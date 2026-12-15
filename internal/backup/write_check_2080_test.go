package backup

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"testing"
	"time"

	"github.com/basekick-labs/arc/internal/storage"
	"github.com/rs/zerolog"
)

// writeFault wraps a backend: deny fails every Write; block holds every
// Write until it is closed.
type writeFault struct {
	storage.Backend
	deny  error
	block chan struct{}
}

func (w *writeFault) Write(ctx context.Context, p string, d []byte) error {
	if w.block != nil {
		select {
		case <-w.block:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if w.deny != nil {
		return w.deny
	}
	return w.Backend.Write(ctx, p, d)
}

func localBackend(t *testing.T) storage.Backend {
	t.Helper()
	b, err := storage.NewLocalBackend(t.TempDir(), zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// twoTargetManager has a default target "main" and a routed target "audit".
func twoTargetManager(main, audit storage.Backend) *Manager {
	return &Manager{
		backupStorage: main, targetName: "main",
		targets: map[string]backupTarget{"audit": {backend: audit, name: "audit"}},
		logger:  zerolog.New(io.Discard),
	}
}

func byTarget(rs []TargetWriteCheck) map[string]TargetWriteCheck {
	out := map[string]TargetWriteCheck{}
	for _, r := range rs {
		out[r.Target] = r
	}
	return out
}

// Every destination is checked; a denied one fails with its class and a
// summary, and the results are kept for GET /api/v1/backup/targets (#2080).
func TestCheckTargetWritesAll(t *testing.T) {
	m := twoTargetManager(localBackend(t), &writeFault{Backend: localBackend(t), deny: fs.ErrPermission})
	rs, err := m.CheckTargetWrites(context.Background(), "", true, "node=test")
	if err != nil {
		t.Fatal(err)
	}
	got := byTarget(rs)
	if !got["main"].Default || got["audit"].Default {
		t.Errorf("POST results mark the default wrong: %+v", rs)
	}
	if got["main"].Status != WriteCheckOK {
		t.Errorf("main = %+v, want ok", got["main"])
	}
	if a := got["audit"]; a.Status != WriteCheckFailed || a.Class != storage.ErrClassPermission.String() || a.Error == "" {
		t.Errorf("audit = %+v, want failed, permission denied, with a summary", a)
	}
	listed := byTarget(m.TargetWriteChecks())
	if listed["audit"].Status != WriteCheckFailed || !listed["main"].Default || listed["audit"].Default {
		t.Errorf("TargetWriteChecks = %+v", listed)
	}
}

// A name is matched exactly: an unknown one is an error, never a check of
// the default destination.
func TestCheckTargetWritesUnknownName(t *testing.T) {
	m := twoTargetManager(localBackend(t), localBackend(t))
	if _, err := m.CheckTargetWrites(context.Background(), "nope", false, ""); !errors.Is(err, ErrUnknownTarget) {
		t.Fatalf("err = %v, want ErrUnknownTarget", err)
	}
	rs, err := m.CheckTargetWrites(context.Background(), "audit", false, "")
	if err != nil || len(rs) != 1 || rs[0].Target != "audit" {
		t.Fatalf("audit only: %+v, %v", rs, err)
	}
}

// Startup skips what the operator opted out of, recorded as skipped, and
// checks the rest in the background.
func TestStartupWriteChecksSkip(t *testing.T) {
	m := twoTargetManager(localBackend(t), localBackend(t))
	m.StartupWriteChecks(context.Background(), map[string]bool{"audit": true}, "")
	deadline := time.Now().Add(10 * time.Second)
	for {
		got := byTarget(m.TargetWriteChecks())
		if got["main"].Status == WriteCheckOK {
			if got["audit"].Status != WriteCheckSkipped {
				t.Fatalf("audit = %+v, want skipped", got["audit"])
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("main never checked: %+v", got)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// One check per destination at a time: a second request while one runs
// reports running instead of probing again.
func TestCheckTargetWritesInflight(t *testing.T) {
	block := make(chan struct{})
	m := twoTargetManager(&writeFault{Backend: localBackend(t), block: block}, localBackend(t))
	done := make(chan []TargetWriteCheck)
	go func() {
		rs, _ := m.CheckTargetWrites(context.Background(), "main", false, "")
		done <- rs
	}()
	deadline := time.Now().Add(5 * time.Second)
	for byTarget(m.TargetWriteChecks())["main"].Status != WriteCheckRunning {
		if time.Now().After(deadline) {
			t.Fatal("first check never started")
		}
		time.Sleep(5 * time.Millisecond)
	}
	rs, err := m.CheckTargetWrites(context.Background(), "main", false, "")
	if err != nil || len(rs) != 1 || rs[0].Status != WriteCheckRunning {
		t.Fatalf("second check while the first runs: %+v, %v; want running", rs, err)
	}
	close(block)
	if first := <-done; first[0].Status != WriteCheckOK {
		t.Fatalf("first check: %+v", first[0])
	}
}

// A check cut short by its context (shutdown) records nothing: a clean stop
// must not read as a failed destination.
func TestCheckTargetWritesCancelledRecordsNothing(t *testing.T) {
	block := make(chan struct{})
	defer close(block)
	m := twoTargetManager(&writeFault{Backend: localBackend(t), block: block}, localBackend(t))
	ctx, cancel := context.WithCancel(context.Background())
	go func() { time.Sleep(50 * time.Millisecond); cancel() }()
	rs, err := m.CheckTargetWrites(ctx, "main", false, "")
	if err != nil || rs[0].Status != WriteCheckNotRun {
		t.Fatalf("cancelled check: %+v, %v; want not_run", rs, err)
	}
	if got := byTarget(m.TargetWriteChecks())["main"]; got.Status != WriteCheckNotRun || got.CheckedAt != nil {
		t.Fatalf("recorded %+v after a cancelled check", got)
	}
}
