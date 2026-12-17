package backup

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/basekick-labs/arc/internal/storage"
)

// Destination write checks (#2080): the startup check #2079 gives the primary
// store and the cold tier, for backup destinations. A destination Arc cannot
// write to, or cannot read back what it wrote (an SSE-KMS bucket whose key
// Arc's principal may not use), is otherwise found by the first backup.
//
// A failure neither refuses to start nor blocks backups: the data path is
// fine, and a backup to that destination fails with the same error anyway.
// It is logged, kept per destination, and shown by GET
// /api/v1/backup/targets; POST /api/v1/backup/targets/check re-checks after
// a fix, without a restart.

// ErrUnknownTarget is a write check asked for a target name that is not
// configured. Exact names only: the by-name lookup used elsewhere falls back
// to the default destination, which here would probe the wrong store.
var ErrUnknownTarget = errors.New("no backup target of that name is configured")

// Write check states.
const (
	WriteCheckNotRun  = "not_run"
	WriteCheckRunning = "running"
	WriteCheckOK      = "ok"
	WriteCheckFailed  = "failed"
	WriteCheckSkipped = "skipped"
)

// TargetWriteCheck is a destination's last write check.
type TargetWriteCheck struct {
	// Target is the target name; "" is backup.local_path, the destination
	// when no backup.targets are configured.
	Target  string `json:"target"`
	Default bool   `json:"default"`
	Status  string `json:"status"`
	// Class and Error describe a failure: how it classifies, and what failed
	// without the store's own error text (no request ids or ARNs), with the
	// KMS hint when the bucket's key is the cause. The log has the full error.
	Class         string     `json:"class,omitempty"`
	Error         string     `json:"error,omitempty"`
	DeleteRefused bool       `json:"delete_refused,omitempty"`
	CheckedAt     *time.Time `json:"checked_at,omitempty"`
	TookMS        int64      `json:"took_ms,omitempty"`
}

// TargetWriteChecks is every destination with its last write check, the
// default first.
func (m *Manager) TargetWriteChecks() []TargetWriteCheck {
	m.wcMu.Lock()
	defer m.wcMu.Unlock()
	targets := m.configuredTargets()
	out := make([]TargetWriteCheck, 0, len(targets))
	for i, t := range targets {
		r, ok := m.wcLast[t.name]
		if !ok {
			r = TargetWriteCheck{Target: t.name, Status: WriteCheckNotRun}
		}
		if m.wcInflight[t.name] {
			r.Status = WriteCheckRunning
		}
		r.Default = i == 0
		out = append(out, r)
	}
	return out
}

// CheckTargetWrites runs the write check on the named destination, or on
// every destination when all is set, concurrently, and returns the results
// in TargetWriteChecks order. A destination whose check is already running
// (the startup check, right after boot) is reported as running and not
// checked twice. When ctx ends before a check does (shutdown), that check
// records nothing. An HTTP client going away does not end ctx (fasthttp
// closes it only at shutdown): the check finishes and records its result.
func (m *Manager) CheckTargetWrites(ctx context.Context, name string, all bool, body string) ([]TargetWriteCheck, error) {
	targets := m.configuredTargets()
	defaultName := targets[0].name
	if !all {
		var picked []backupTarget
		for _, t := range targets {
			if t.name == name {
				picked = append(picked, t)
			}
		}
		if len(picked) == 0 {
			return nil, ErrUnknownTarget
		}
		targets = picked
	}
	results := m.checkTargets(ctx, targets, body)
	for i := range results {
		results[i].Default = results[i].Target == defaultName
	}
	return results, nil
}

// StartupWriteChecks checks every destination not in skip in the
// background and returns at once: a slow or unreachable bucket must not hold
// up the boot. Skipped destinations are recorded as skipped.
func (m *Manager) StartupWriteChecks(ctx context.Context, skip map[string]bool, body string) {
	var run []backupTarget
	m.wcMu.Lock()
	if m.wcLast == nil {
		m.wcLast = map[string]TargetWriteCheck{}
	}
	for _, t := range m.configuredTargets() {
		if skip[t.name] {
			m.wcLast[t.name] = TargetWriteCheck{Target: t.name, Status: WriteCheckSkipped}
			continue
		}
		run = append(run, t)
	}
	m.wcMu.Unlock()
	if len(run) == 0 {
		return
	}
	go m.checkTargets(ctx, run, body)
}

func (m *Manager) checkTargets(ctx context.Context, targets []backupTarget, body string) []TargetWriteCheck {
	results := make([]TargetWriteCheck, len(targets))
	var wg sync.WaitGroup
	for i, t := range targets {
		m.wcMu.Lock()
		if m.wcInflight == nil {
			m.wcInflight = map[string]bool{}
		}
		if m.wcInflight[t.name] {
			m.wcMu.Unlock()
			results[i] = TargetWriteCheck{Target: t.name, Status: WriteCheckRunning}
			continue
		}
		m.wcInflight[t.name] = true
		m.wcMu.Unlock()
		wg.Add(1)
		go func(i int, t backupTarget) {
			defer wg.Done()
			results[i] = m.checkTarget(ctx, t, body)
		}(i, t)
	}
	wg.Wait()
	return results
}

func (m *Manager) checkTarget(ctx context.Context, t backupTarget, body string) TargetWriteCheck {
	defer func() {
		m.wcMu.Lock()
		delete(m.wcInflight, t.name)
		m.wcMu.Unlock()
	}()
	cctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	out := storage.RunWriteCheck(cctx, t.backend, storage.WriteCheckOptions{Body: body})
	if ctx.Err() != nil {
		// Shutdown, not the destination: record and log nothing, or a clean
		// stop would read as a failed check.
		return TargetWriteCheck{Target: t.name, Status: WriteCheckNotRun}
	}
	now := time.Now().UTC()
	r := TargetWriteCheck{Target: t.name, CheckedAt: &now, TookMS: out.Took.Milliseconds()}
	ev := m.logger.Warn().Str("target", t.name)
	switch {
	case out.SweepErr != nil:
		ev.Err(out.SweepErr).Msg("Could not list the probe objects earlier write checks left in " + t.describe())
	case out.SweepFailed > 0:
		ev.Int("not_removed", out.SweepFailed).Msg("Some probe objects earlier write checks left in " + t.describe() + " could not be deleted; they are tiny and ignored by Arc")
	default:
		ev.Discard()
	}
	if out.Err != nil {
		r.Status = WriteCheckFailed
		var wc *storage.WriteCheckError
		if errors.As(out.Err, &wc) {
			r.Class, r.Error = wc.Class.String(), wc.Summary()
		} else {
			r.Class, r.Error = storage.ClassifyErr(out.Err).String(), "write check failed"
		}
		lev := m.logger.Error()
		if wc != nil && wc.Class == storage.ErrClassTransient {
			lev = m.logger.Warn()
		}
		lev.Err(out.Err).Str("target", t.name).
			Msg("Write check of " + t.describe() + " failed: backups to it will fail until this is fixed; POST /api/v1/backup/targets/check re-checks it without a restart")
	} else {
		r.Status = WriteCheckOK
		r.DeleteRefused = out.DeleteErr != nil
		if out.DeleteErr != nil {
			optOut := "this target's startup_write_check=false"
			if t.name == "" {
				optOut = "storage.startup_write_check=false" // backup.local_path has no per-target key
			}
			m.logger.Warn().Err(out.DeleteErr).Str("target", t.name).
				Msg("Write check of " + t.describe() + ": the probe was written and read back but could not be deleted (a WORM or retention-locked bucket); it stays under " + storage.WriteCheckRoot + "/. Set " + optOut + " to stop probing it at startup")
		}
		m.logger.Info().Str("target", t.name).Dur("took", out.Took).
			Msg("Write check of " + t.describe() + " passed: it takes a write, serves it back and deletes it")
	}
	m.wcMu.Lock()
	if m.wcLast == nil {
		m.wcLast = map[string]TargetWriteCheck{}
	}
	m.wcLast[t.name] = r
	m.wcMu.Unlock()
	return r
}
