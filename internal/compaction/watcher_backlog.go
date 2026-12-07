package compaction

import (
	"context"
	"errors"
	"os"
	"time"
)

// The staged backlog (#2011). The cluster stages at most a fixed number of
// jobs (raft maxStagedCompactions); a compactor can hold far more staged
// manifests than that (a historical load of small files makes hundreds of
// thousands). The watcher used to walk every one of them per poll with a
// Raft barrier each, and send a Stage the cluster refused as full for every
// job without a slot: a pass took hours, committed one cap's worth, and the
// backlog took about a month to drain.
//
// Now, per poll:
//   - staged manifests are read once and kept (they never change until they
//     are removed: the subprocess writes the staged state once, and job ids
//     are never reused);
//   - one barrier syncs the manifest for the whole pass;
//   - every job the cluster knows (staged, committed, finalizing) or this
//     node is driving is visited, as before;
//   - a job the cluster has not staged is sent a Stage only while the
//     cluster has a free slot; the others wait without a Raft round trip,
//     except a job that can never stage (an expired object output, an
//     input that left the cluster manifest), which is ended;
//   - under a cluster compaction pause, only jobs the cluster has staged are
//     visited (and ended); the others wait for the pause to end.

// backlogInputCheckEvery paces the check for waiting jobs whose inputs left
// the cluster manifest (a lookup per input, across the whole backlog).
const backlogInputCheckEvery = time.Minute

// backlogWaitLogEvery paces the log line for jobs waiting for a slot.
const backlogWaitLogEvery = time.Minute

// backlogDropBudget bounds the time a pass spends ending waiting jobs that
// can never stage. Those ends use the pass's manifest view (no barrier each),
// so the pass must stay short; the rest are ended by the following passes,
// which check inputs again at once instead of waiting backlogInputCheckEvery.
var backlogDropBudget = 2 * time.Second

// backlogEntry is what the watcher keeps of one staged manifest between
// polls: enough to ask the cluster about the job and to check that it can
// still stage, not the manifest itself.
type backlogEntry struct {
	jobID     string
	object    bool
	createdAt time.Time
	outPath   string
	outSHA    string
	inputs    []string
	malformed bool
}

func (e *backlogEntry) lite() StagedJob {
	return StagedJob{JobID: e.jobID, Object: e.object, Output: CompactedOutput{Path: e.outPath, SHA256: e.outSHA}}
}

func newBacklogEntry(m *CompletionManifest) *backlogEntry {
	e := &backlogEntry{jobID: m.JobID, object: m.StagedObject, createdAt: m.CreatedAt}
	job, ok := stagedJobOf(m)
	if !ok {
		e.malformed = true
		return e
	}
	e.outPath, e.outSHA = job.Output.Path, job.Output.SHA256
	e.inputs = make([]string, len(job.Inputs))
	for i, in := range job.Inputs {
		e.inputs[i] = in.Path
	}
	return e
}

// refreshBacklog brings the cache in line with the listed manifests (sorted
// paths), reading only new ones, and returns the listed manifests that are
// not staged (read again by applyOne). Loop goroutine only.
func (w *CompletionWatcher) refreshBacklog(paths []string) []string {
	if w.backlog == nil {
		w.backlog = map[string]*backlogEntry{}
	}
	var other []string
	var added []*backlogEntry
	var addedPaths []string
	hits := 0
	for _, p := range paths {
		if _, ok := w.backlog[p]; ok {
			hits++
			continue
		}
		m, err := readCompletionManifest(p)
		if err != nil || m.State != CompletionStateStaged {
			other = append(other, p)
			continue
		}
		e := newBacklogEntry(m)
		w.backlog[p] = e
		added = append(added, e)
		addedPaths = append(addedPaths, p)
	}
	var gone []*backlogEntry
	var gonePaths []string
	if hits < len(w.backlog)-len(added) {
		// A cached manifest left the listing: find which (only then is the
		// listing indexed, so a steady backlog costs no map per poll).
		listed := make(map[string]struct{}, len(paths))
		for _, p := range paths {
			listed[p] = struct{}{}
		}
		for p, e := range w.backlog {
			if _, ok := listed[p]; !ok {
				gone = append(gone, e)
				gonePaths = append(gonePaths, p)
				delete(w.backlog, p)
			}
		}
	}
	if len(added) > 0 || len(gone) > 0 {
		w.reg.mu.Lock()
		if w.reg.inputs == nil {
			w.reg.inputs = map[string]int{}
		}
		if w.reg.paths == nil {
			w.reg.paths = map[string]bool{}
		}
		for i, e := range added {
			w.reg.paths[addedPaths[i]] = true
			for _, in := range e.inputs {
				w.reg.inputs[in]++
			}
		}
		for i, e := range gone {
			delete(w.reg.paths, gonePaths[i])
			for _, in := range e.inputs {
				if w.reg.inputs[in]--; w.reg.inputs[in] <= 0 {
					delete(w.reg.inputs, in)
				}
			}
		}
		w.reg.mu.Unlock()
	}
	w.backlogSize.Store(int64(len(w.backlog)))
	return other
}

// StagedBacklog is the number of staged manifests on this node (#2011): the
// manager starts no staged job while it is large.
func (w *CompletionWatcher) StagedBacklog() int {
	return int(w.backlogSize.Load())
}

// StagedWaiting is the number of staged jobs that waited for a slot in the
// cluster in the last pass (#2011).
func (w *CompletionWatcher) StagedWaiting() int {
	return int(w.backlogWaiting.Load())
}

// backlogActive reports a job the cluster knows (staged, committed,
// finalizing) or this node is driving: it is visited every pass.
func (w *CompletionWatcher) backlogActive(e *backlogEntry) bool {
	if e.malformed {
		return true
	}
	status := w.cfg.Staged.Status(e.lite())
	if status.Staged || status.Committed || status.Finalizing {
		return true
	}
	st := w.stagedJobs[e.jobID]
	return st != nil && (st.staged || st.committed || !st.committedAt.IsZero())
}

// backlogDead reports why a job the cluster has not staged can never stage,
// or "": its object output is past the age a stage may take, or one of its
// inputs left the cluster manifest (checked when checkInputs).
func (w *CompletionWatcher) backlogDead(e *backlogEntry, checkInputs bool) string {
	if e.object && !e.createdAt.IsZero() && time.Since(e.createdAt) > stagedObjectMaxAge {
		return "the staged output is too old to stage"
	}
	if checkInputs {
		sc := w.cfg.Staged
		for _, in := range e.inputs {
			if !sc.Registered(in) && !sc.HoldsRegistration(in) {
				return "an input left the cluster manifest before the job could stage"
			}
		}
	}
	return ""
}

// readBacklogManifest reads a cached staged manifest for a step; false when
// it is gone or unreadable (the next refresh drops a gone one).
func (w *CompletionWatcher) readBacklogManifest(path string) (*CompletionManifest, bool) {
	m, err := readCompletionManifest(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, false
	}
	if err != nil {
		w.logger.Warn().Err(err).Str("path", path).Msg("Failed to read completion manifest; leaving in place")
		w.applyErrors.Add(1)
		return nil, false
	}
	w.manifestsSeen.Add(1)
	return m, true
}

// applyBacklog drives the staged manifests one step each (paths: this poll's
// sorted listing). Loop goroutine only.
func (w *CompletionWatcher) applyBacklog(ctx context.Context, paths []string) {
	sc := w.cfg.Staged
	if err := sc.SyncManifest(ctx); err != nil {
		w.manifestsNotLeader.Add(1)
		return
	}
	w.abortOrphanStaged(ctx)

	var active, waiting []string
	for _, p := range paths {
		e := w.backlog[p]
		if e == nil {
			continue
		}
		if w.backlogActive(e) {
			active = append(active, p)
		} else {
			waiting = append(waiting, p)
		}
	}
	for _, p := range active {
		if ctx.Err() != nil {
			return
		}
		if m, ok := w.readBacklogManifest(p); ok && m.State == CompletionStateStaged {
			w.applyStaged(ctx, p, m)
		}
	}
	if w.pausedByGate() {
		// A job the cluster never staged holds nothing a restore could
		// strand: it waits, and its Stage checks its inputs against whatever
		// manifest the pause leaves.
		w.backlogWaiting.Store(int64(len(waiting)))
		return
	}

	free := sc.StagedFree()
	checkInputs := w.backlogDropsPending || time.Since(w.lastBacklogInputCheck) >= backlogInputCheckEvery
	if checkInputs {
		w.lastBacklogInputCheck = time.Now()
	}
	w.backlogDropsPending = false
	var dropUntil time.Time // set at the first drop: the budget is for drops
	dropped, failed, dropBudgetHit := 0, 0, false
	dropReasons := map[string]int{}
	var dropSample []string
	short := 0
	// The pass's drop accounting, on every exit (a cancelled context too).
	defer func() {
		w.backlogDropsPending = dropBudgetHit
		if dropped > 0 {
			w.backlogDeadDropped.Add(int64(dropped))
		}
		if dropped > 0 || failed > 0 {
			ev := w.logger.Info()
			if failed > 0 {
				ev = w.logger.Warn()
			}
			ev.Int("dropped", dropped).Int("failed", failed).Interface("reasons", dropReasons).
				Strs("sample_job_ids", dropSample).Bool("more_pending", dropBudgetHit).
				Msg("Dropped staged compactions that could never stage (failed ones are retried next pass); their inputs that left the cluster manifest are removed here (or by the re-home job or DELETE that took them, once this node's reads allow), the others stay for a later cycle")
		}
	}()
	for i, p := range waiting {
		if ctx.Err() != nil {
			return
		}
		// A pause that starts during the pass: the rest wait for it to end
		// (applyStaged would end each one, with a barrier each).
		if w.pausedByGate() {
			short += len(waiting) - i
			break
		}
		e := w.backlog[p]
		if why := w.backlogDead(e, checkInputs); why != "" {
			// Past the budget, dead jobs wait for the next pass; the loop
			// goes on for the jobs that can still stage.
			if dropBudgetHit {
				continue
			}
			if dropUntil.IsZero() {
				dropUntil = time.Now().Add(backlogDropBudget)
			}
			if w.endBacklogEntry(ctx, p, why) {
				dropped++
				dropReasons[why]++
				if len(dropSample) < 3 {
					dropSample = append(dropSample, e.jobID)
				}
			} else {
				failed++
			}
			if time.Now().After(dropUntil) {
				dropBudgetHit = true
			}
			continue
		}
		if free <= 0 {
			short++
			continue
		}
		m, ok := w.readBacklogManifest(p)
		if !ok || m.State != CompletionStateStaged {
			continue
		}
		switch w.applyStaged(ctx, p, m) {
		case StagedOK:
			free--
		case StagedFull, StagedRetry:
			// Full, or not now (no leader, a timeout, a pause the leader
			// saw first): no more Stage requests this pass.
			free = 0
		case StagedRefused:
			// Refused (an input changed: a DELETE, retention) between the
			// minute's input checks: the jobs after it are likely dead too.
			// Check them on this pass's view, so they drop within the budget
			// rather than each through a Stage and a barrier of its own.
			if !checkInputs {
				checkInputs = true
				w.lastBacklogInputCheck = time.Now()
			}
		}
		// No memory kept for a job that did not stage: the backlog is
		// large, and its state is in the cluster and the manifest.
		if st := w.stagedJobs[e.jobID]; st != nil && !st.staged && !st.committed && st.committedAt.IsZero() {
			delete(w.stagedJobs, e.jobID)
		}
	}
	w.backlogWaiting.Store(int64(short))
	if short > 0 && time.Since(w.lastBacklogWaitLog) >= backlogWaitLogEvery {
		w.lastBacklogWaitLog = time.Now()
		w.logger.Info().Int("waiting", short).Int("backlog", len(w.backlog)).
			Msg("Staged compactions wait for a free slot in the cluster")
	}
}

// endBacklogEntry ends a waiting job that can never stage, on the pass's
// manifest view, and reports whether it ended.
func (w *CompletionWatcher) endBacklogEntry(ctx context.Context, path, why string) bool {
	if w.cfg.Storage == nil {
		return false
	}
	m, ok := w.readBacklogManifest(path)
	if !ok || m.State != CompletionStateStaged {
		return false
	}
	job, ok := stagedJobOf(m)
	if !ok {
		w.applyStaged(ctx, path, m) // ends a malformed manifest
		return false
	}
	if job.Object {
		return w.endStagedObjectAs(ctx, path, job, why, true)
	}
	return w.endStagedAs(ctx, path, job, why, true)
}

// StagedDeadDropped is the number of waiting staged jobs dropped because they
// could never stage, since start.
func (w *CompletionWatcher) StagedDeadDropped() int {
	return int(w.backlogDeadDropped.Load())
}
