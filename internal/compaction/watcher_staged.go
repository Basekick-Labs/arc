package compaction

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/basekick-labs/arc/internal/storage"
)

// The CompletionWatcher's staged commit (#1207 d2a2a). A manifest in state
// "staged" is driven one step per poll, never blocking the others:
//
//	not in the cluster -> verify the staged copy -> Stage
//	staged             -> wait until MinHolders other nodes hold it (bounded
//	                      by a deadline that grows with the output's size)
//	                   -> verify the copy again -> Commit
//	committed          -> the output at its final path (adopted from the
//	                      staged copy; pulled from a holder if that copy is
//	                      gone) -> local copies of the inputs the manifest no
//	                      longer lists removed -> observers -> manifest removed
//
// A refusal, a pause, the cluster dropping the job or a missing staged copy
// ends it: the staged copy and the manifest are removed, the inputs (never
// touched) stay, and the partition is compacted again by a later cycle.

const (
	// stagedHolderWait is the base wait for a holder; stagedHolderRate adds
	// time for the output's size, as a slow pull should not lose the job.
	stagedHolderWait = 10 * time.Minute
	stagedHolderRate = 10 << 20 // bytes per second
	// stagedForcePullAfter: a committed job whose output this node cannot
	// adopt (its staged copy is gone) pulls it from a holder.
	stagedForcePullAfter = 2 * time.Minute
	// stagedOrphanEvery paces the sweep for this node's staged jobs it no
	// longer has a manifest for.
	stagedOrphanEvery = time.Minute
)

// stagedJobState is the watcher's memory of one staged job; the cluster and
// the manifest are the durable record.
type stagedJobState struct {
	stagedAt    time.Time
	staged      bool
	verified    bool
	observed    bool
	committedAt time.Time
	forcedAt    time.Time
	// committed / consumed: an object job this node committed, and whose
	// observers ran (#1207 d2a2b).
	committed bool
	consumed  bool
	// woke: the finisher was woken once this node's view showed the object
	// job finalizing (#2015).
	woke bool
}

// stagedRegistry is the watcher state other goroutines read: the jobs in
// their commit branch (a pause waits for them) and the inputs of every local
// staged manifest (the manager keeps them out of new jobs).
type stagedRegistry struct {
	mu         sync.Mutex
	committing map[string]bool
	// inputs: how many local staged manifests list each input (#2011: kept
	// up to date as manifests come and go, not rebuilt per poll).
	inputs map[string]int
	// paths: the local staged manifests (PendingCommits skips them).
	paths map[string]bool
}

func (w *CompletionWatcher) stagedState(job string) *stagedJobState {
	if w.stagedJobs == nil {
		w.stagedJobs = map[string]*stagedJobState{}
	}
	st := w.stagedJobs[job]
	if st == nil {
		st = &stagedJobState{}
		w.stagedJobs[job] = st
	}
	return st
}

// LocallyStagedInput reports an input of a staged manifest on this node.
func (w *CompletionWatcher) LocallyStagedInput(path string) bool {
	w.reg.mu.Lock()
	defer w.reg.mu.Unlock()
	return w.reg.inputs[path] > 0
}

// HasStagedJob reports whether this node holds a completion manifest for job
// (any state): its staged directory is in use.
func (w *CompletionWatcher) HasStagedJob(job string) bool {
	if job == "" || validateJobID(job) != nil {
		return false
	}
	_, err := os.Stat(filepath.Join(w.cfg.Dir, job+".json"))
	return err == nil
}

func (w *CompletionWatcher) setCommitting(job string, on bool) {
	w.reg.mu.Lock()
	defer w.reg.mu.Unlock()
	if w.reg.committing == nil {
		w.reg.committing = map[string]bool{}
	}
	if on {
		w.reg.committing[job] = true
	} else {
		delete(w.reg.committing, job)
	}
}

func (w *CompletionWatcher) committingCount() int {
	w.reg.mu.Lock()
	defer w.reg.mu.Unlock()
	return len(w.reg.committing)
}

func stagedJobOf(m *CompletionManifest) (StagedJob, bool) {
	if m.StagedOutput == nil || m.StagedKey == "" || len(m.Inputs) == 0 ||
		m.StagedKey != StagedKey(m.JobID, m.StagedOutput.Path) {
		return StagedJob{}, false
	}
	return StagedJob{JobID: m.JobID, StagedKey: m.StagedKey, Output: *m.StagedOutput, Inputs: m.Inputs,
		Object: m.StagedObject, CreatedAt: m.CreatedAt}, true
}

// applyStaged drives one staged manifest one step, and reports how a Stage
// it sent was answered (stagedNone when it sent none).
//
// The caller has synced the manifest in this poll (applyBacklog's one
// barrier per pass, #2011): every command this node sent for the job went
// out in an earlier pass, so the local view holds it. The steps that delete
// local files barrier again themselves (commitStaged, endStaged), except a
// waiting job the backlog pass found dead, which ends on the pass's view
// (endStagedAs, synced).
func (w *CompletionWatcher) applyStaged(ctx context.Context, path string, m *CompletionManifest) StagedOutcome {
	sc := w.cfg.Staged
	if sc == nil || w.cfg.Storage == nil {
		w.logger.Warn().Str("job_id", m.JobID).Msg("A staged compaction manifest with no staged commit wired; leaving it")
		return stagedNone
	}
	job, ok := stagedJobOf(m)
	if !ok {
		w.logger.Error().Str("job_id", m.JobID).Msg("Malformed staged compaction manifest; dropping the job (its inputs were never touched)")
		w.endStaged(ctx, path, StagedJob{JobID: m.JobID}, "malformed manifest")
		return stagedNone
	}
	st := w.stagedState(job.JobID)
	if job.Object {
		return w.applyStagedObject(ctx, path, job, st)
	}
	status := sc.Status(job)
	if status.Committed {
		w.commitStaged(ctx, path, job, st)
		return stagedNone
	}
	if w.pausedByGate() {
		// A restore may replace the manifest: no job stays staged across it.
		// (applyBacklog brings only cluster-staged jobs here under a pause;
		// a job the cluster never staged waits for the pause to end, #2011.)
		if status.Staged {
			if err := sc.Abort(ctx, job.JobID, "compaction paused"); err != nil {
				return stagedNone
			}
		}
		w.endStaged(ctx, path, job, "a compaction pause started")
		return stagedNone
	}
	now := time.Now()
	if !status.Staged {
		if st.staged {
			w.endStaged(ctx, path, job, "the cluster dropped the staged job")
			return stagedNone
		}
		if !w.verifyStaged(ctx, job, st) {
			w.endStaged(ctx, path, job, "the staged output is missing or damaged")
			return stagedNone
		}
		out, err := sc.Stage(ctx, job)
		switch out {
		case StagedOK:
			st.staged, st.stagedAt = true, now
		case StagedCommitted:
			w.commitStaged(ctx, path, job, st)
		case StagedRefused:
			w.endStaged(ctx, path, job, "the cluster refused to stage it: "+errText(err))
		default:
			w.logger.Debug().Err(err).Str("job_id", job.JobID).Msg("Staging the compaction deferred; retrying")
		}
		return out
	}
	st.staged = true
	if st.stagedAt.IsZero() {
		st.stagedAt = now
	}
	if status.Holders < status.MinHolders {
		deadline := stagedHolderWait + time.Duration(job.Output.SizeBytes/stagedHolderRate)*time.Second
		if now.Sub(st.stagedAt) > deadline {
			if err := sc.Abort(ctx, job.JobID, "no node pulled the staged output in time"); err != nil {
				return stagedNone
			}
			w.endStaged(ctx, path, job, "no node pulled the staged output in time")
		}
		return stagedNone
	}
	if !w.verifyStaged(ctx, job, st) {
		if err := sc.Abort(ctx, job.JobID, "staged output missing"); err != nil {
			return stagedNone
		}
		w.endStaged(ctx, path, job, "the staged output is missing or damaged")
		return stagedNone
	}
	if !st.observed && w.cfg.BeforeCommit != nil {
		w.cfg.BeforeCommit(job.Output.Path)
		st.observed = true
	}
	out, err := sc.Commit(ctx, job)
	switch out {
	case StagedOK, StagedCommitted:
		w.commitStaged(ctx, path, job, st)
	case StagedRefused:
		if aerr := sc.Abort(ctx, job.JobID, "commit refused"); aerr != nil {
			return stagedNone
		}
		w.endStaged(ctx, path, job, "the cluster refused the commit: "+errText(err))
	default:
		w.logger.Debug().Err(err).Str("job_id", job.JobID).Msg("Committing the compaction deferred; retrying")
	}
	return stagedNone
}

// stagedObjectMaxAge: an object job's staged output older than this when it
// would be staged is dropped instead (#1207 d2a2b): a sweep removes staged
// objects no job owns after a while, and must never race a late stage.
const stagedObjectMaxAge = 30 * time.Minute

// applyStagedObject drives a staged job on an object store one step (#1207
// d2a2b). Its output waits in the bucket; there are no holders: the stage is
// followed by the commit at once. After the commit, the job's finisher (see
// the cluster package) copies the output into place, deletes the input
// objects and ends the job; this node then drops its manifest. The input
// objects are never deleted here: until the commit they are the data, after
// it the finisher owns them.
func (w *CompletionWatcher) applyStagedObject(ctx context.Context, path string, job StagedJob, st *stagedJobState) StagedOutcome {
	sc := w.cfg.Staged
	status := sc.Status(job)
	if status.Finalizing || status.Committed {
		w.commitStagedObject(ctx, path, job, st, status)
		return stagedNone
	}
	if st.committed {
		// Committed here, and the job ended (finished, or its output left
		// the manifest and the finisher cleaned up, or reverted).
		w.endCommittedObject(ctx, path, job, st)
		return stagedNone
	}
	if w.pausedByGate() {
		// A restore may replace the manifest: no uncommitted job stays
		// staged across it.
		if status.Staged {
			if err := sc.Abort(ctx, job.JobID, "compaction paused"); err != nil {
				return stagedNone
			}
		}
		w.endStagedObject(ctx, path, job, "a compaction pause started")
		return stagedNone
	}
	stagedNow := false
	if !status.Staged {
		if st.staged {
			w.endStagedObject(ctx, path, job, "the cluster dropped the staged job")
			return stagedNone
		}
		if !job.CreatedAt.IsZero() && time.Since(job.CreatedAt) > stagedObjectMaxAge {
			w.endStagedObject(ctx, path, job, "the staged output is too old to stage")
			return stagedNone
		}
		ok, err := w.verifyStagedObject(ctx, job)
		if err != nil {
			w.logger.Debug().Err(err).Str("job_id", job.JobID).Msg("Checking the staged output failed; retrying")
			return stagedNone
		}
		if !ok {
			w.endStagedObject(ctx, path, job, "the staged output is missing or damaged")
			return stagedNone
		}
		out, err := sc.Stage(ctx, job)
		switch out {
		case StagedOK:
			st.staged, st.stagedAt = true, time.Now()
			stagedNow = true
		case StagedCommitted:
			w.markObjectCommitted(job, st)
			return stagedNone
		case StagedRefused:
			w.endStagedObject(ctx, path, job, "the cluster refused to stage it: "+errText(err))
			return stagedNone
		default:
			w.logger.Debug().Err(err).Str("job_id", job.JobID).Msg("Staging the compaction deferred; retrying")
			return out
		}
	}
	st.staged = true
	if !st.observed && w.cfg.BeforeCommit != nil {
		w.cfg.BeforeCommit(job.Output.Path)
		st.observed = true
	}
	out, err := sc.Commit(ctx, job)
	switch out {
	case StagedOK, StagedCommitted:
		w.markObjectCommitted(job, st)
	case StagedRefused:
		if aerr := sc.Abort(ctx, job.JobID, "commit refused"); aerr != nil {
			return stagedNone
		}
		w.endStagedObject(ctx, path, job, "the cluster refused the commit: "+errText(err))
	default:
		w.logger.Debug().Err(err).Str("job_id", job.JobID).Msg("Committing the compaction deferred; retrying")
	}
	if stagedNow {
		// The slot it took counts against the backlog pass's free slots.
		return StagedOK
	}
	return stagedNone
}

// markObjectCommitted records that this node committed an object job (#2015).
// Nothing reads the job's status in this pass: on a node that is not the Raft
// leader the commit applied on the leader and may not have applied here yet,
// and a stale view (still staged, not finalizing) reads as "the job ended".
// The next pass syncs the manifest first and drives the job from there; the
// job counts as committing meanwhile, so a pause waits for it.
func (w *CompletionWatcher) markObjectCommitted(job StagedJob, st *stagedJobState) {
	st.staged, st.committed = true, true
	w.setCommitting(job.JobID, true)
}

// endCommittedObject ends an object job this node committed that the cluster
// no longer lists as finalizing or committed (#2015). The job is over, so it
// no longer counts as committing (a pause waits on nothing here). Its
// consumed-inputs observer runs first if it has not (it failed, or the job
// ended before this node saw it finalizing), unless the finisher reverted it:
// its inputs are registered again (a Raft command, so the pass barrier's view
// shows it) and were not compacted into anything. The compacted-into
// observer does not run here: the output is not registered any more.
func (w *CompletionWatcher) endCommittedObject(ctx context.Context, path string, job StagedJob, st *stagedJobState) {
	w.setCommitting(job.JobID, false)
	if st.consumed {
		w.dropStagedObjectManifest(path, job, "finished")
		return
	}
	sc := w.cfg.Staged
	for _, in := range job.Inputs {
		if sc.Registered(in.Path) {
			if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
				w.logger.Warn().Err(err).Str("path", path).Msg("Could not remove the completion manifest; retrying")
				return
			}
			delete(w.stagedJobs, job.JobID)
			w.logger.Warn().Str("job_id", job.JobID).Str("input", in.Path).
				Msg("Committed compaction was reverted (its inputs are registered again); nothing was compacted")
			return
		}
	}
	if w.cfg.OnCommitted != nil {
		inputs := make([]string, 0, len(job.Inputs))
		for _, in := range job.Inputs {
			inputs = append(inputs, in.Path)
		}
		if err := w.cfg.OnCommitted(inputs); err != nil {
			w.logger.Warn().Err(err).Str("job_id", job.JobID).Msg("Compaction committed and ended; its observers failed, retrying")
			return
		}
	}
	st.consumed = true
	w.dropStagedObjectManifest(path, job, "finished")
}

// commitStagedObject: the object job is committed. Its observers run once
// here, on its compactor; the manifest stays until the finisher ended the
// job.
func (w *CompletionWatcher) commitStagedObject(ctx context.Context, path string, job StagedJob, st *stagedJobState, status StagedStatus) {
	st.committed = true
	w.setCommitting(job.JobID, true)
	// Wake the finisher once this node's view holds the commit: the wake at
	// the commit itself is lost on a node that is not the Raft leader, whose
	// finisher reads its local view (#2015). Before the observers, which may
	// fail and retry.
	if status.Finalizing && !st.woke {
		st.woke = true
		w.cfg.Staged.WakeFinisher()
	}
	if !st.consumed && w.cfg.OnCommitted != nil {
		inputs := make([]string, 0, len(job.Inputs))
		for _, in := range job.Inputs {
			inputs = append(inputs, in.Path)
		}
		if err := w.cfg.OnCommitted(inputs); err != nil {
			w.logger.Warn().Err(err).Str("job_id", job.JobID).Msg("Compaction committed; its observers failed, retrying")
			return
		}
		if w.cfg.OnCommittedInto != nil {
			if err := w.cfg.OnCommittedInto(inputs, job.Output.Path); err != nil {
				w.logger.Warn().Err(err).Str("job_id", job.JobID).Msg("Compaction committed; its observers failed, retrying")
				return
			}
		}
	}
	st.consumed = true
	if status.Finalizing {
		return
	}
	w.dropStagedObjectManifest(path, job, "finished")
}

// dropStagedObjectManifest removes an object job's manifest once the cluster
// ended the job.
func (w *CompletionWatcher) dropStagedObjectManifest(path string, job StagedJob, why string) {
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		w.logger.Warn().Err(err).Str("path", path).Msg("Could not remove the completion manifest; retrying")
		return
	}
	delete(w.stagedJobs, job.JobID)
	w.setCommitting(job.JobID, false)
	w.manifestsApplied.Add(1)
	if w.cfg.OnFinished != nil {
		w.cfg.OnFinished()
	}
	w.settled(job)
	w.logger.Info().Str("job_id", job.JobID).Str("output", job.Output.Path).Str("end", why).
		Msg("Compaction committed")
}

// verifyStagedObject checks an object job's staged output: its size and the
// checksum it records. An error is a failed check, to retry.
func (w *CompletionWatcher) verifyStagedObject(ctx context.Context, job StagedJob) (bool, error) {
	copier, ok := w.cfg.Storage.(storage.ObjectCopier)
	if !ok {
		return false, nil
	}
	size, sha, err := copier.ObjectSHA(ctx, job.StagedKey)
	if err != nil {
		return false, err
	}
	return size == job.Output.SizeBytes && sha == job.Output.SHA256, nil
}

// endStagedObject drops an object job that did not commit here (or ended
// while this node was down): its staged object and manifest. Its input
// objects are the data and stay.
func (w *CompletionWatcher) endStagedObject(ctx context.Context, path string, job StagedJob, why string) {
	w.endStagedObjectAs(ctx, path, job, why, false)
}

// endStagedObjectAs is endStagedObject; quiet logs at Debug (the backlog
// pass reports its drops in a summary). It reports whether the job ended.
func (w *CompletionWatcher) endStagedObjectAs(ctx context.Context, path string, job StagedJob, why string, quiet bool) bool {
	if err := w.cfg.Storage.Delete(ctx, job.StagedKey); err != nil && !storage.IsNotFound(err) {
		w.logger.Warn().Err(err).Str("job_id", job.JobID).Msg("Could not remove the staged output; retrying")
		return false
	}
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		return false
	}
	delete(w.stagedJobs, job.JobID)
	w.setCommitting(job.JobID, false)
	if w.cfg.OnFinished != nil {
		w.cfg.OnFinished()
	}
	if quiet {
		w.logger.Debug().Str("job_id", job.JobID).Str("reason", why).Msg("Staged compaction ended without a commit by this node")
		return true
	}
	w.logger.Warn().Str("job_id", job.JobID).Str("reason", why).
		Msg("Staged compaction ended without a commit by this node; its inputs are untouched unless the cluster committed it")
	return true
}

// verifyStaged checks the staged copy: its size every time, its checksum
// once.
func (w *CompletionWatcher) verifyStaged(ctx context.Context, job StagedJob, st *stagedJobState) bool {
	size, err := w.cfg.Storage.StatFile(ctx, job.StagedKey)
	if err != nil || size != job.Output.SizeBytes {
		return false
	}
	if st.verified {
		return true
	}
	h := sha256.New()
	if err := w.cfg.Storage.ReadTo(ctx, job.StagedKey, h); err != nil {
		return false
	}
	st.verified = hex.EncodeToString(h.Sum(nil)) == job.Output.SHA256
	return st.verified
}

// commitStaged finishes a committed job.
func (w *CompletionWatcher) commitStaged(ctx context.Context, path string, job StagedJob, st *stagedJobState) {
	sc := w.cfg.Staged
	w.setCommitting(job.JobID, true)
	if st.committedAt.IsZero() {
		st.committedAt = time.Now()
	}
	if size, err := w.cfg.Storage.StatFile(ctx, job.Output.Path); err != nil || size != job.Output.SizeBytes {
		if aerr := sc.Adopt(ctx, job); aerr != nil {
			// Pulled from a node that holds it, again each period: a pull can be
			// dropped (queue full) or run out of attempts.
			if time.Since(st.committedAt) > stagedForcePullAfter && time.Since(st.forcedAt) > stagedForcePullAfter {
				w.logger.Warn().Err(aerr).Str("job_id", job.JobID).Str("output", job.Output.Path).
					Msg("Committed compaction output not adoptable here; pulling it from a node that holds it")
				sc.ForcePull(job)
				st.forcedAt = time.Now()
			}
			return
		}
	}
	// This node's copies of the inputs: the delete callbacks remove them,
	// but those are in memory and a crash loses them. A path the manifest
	// lists again, or this node's outbox owns, is not this job's to remove.
	if err := sc.SyncManifest(ctx); err != nil {
		return
	}
	var consumed []string
	for _, in := range job.Inputs {
		consumed = append(consumed, in.Path)
		if sc.Registered(in.Path) || sc.HoldsRegistration(in.Path) {
			continue
		}
		if err := w.cfg.Storage.Delete(ctx, in.Path); err != nil && !errors.Is(err, os.ErrNotExist) {
			w.logger.Warn().Err(err).Str("path", in.Path).Msg("Could not remove a compacted input; retrying")
			return
		}
	}
	if w.cfg.OnCommitted != nil {
		if err := w.cfg.OnCommitted(consumed); err != nil {
			w.logger.Warn().Err(err).Str("job_id", job.JobID).Msg("Compaction committed; its observers failed, retrying")
			return
		}
	}
	if w.cfg.OnCommittedInto != nil {
		if err := w.cfg.OnCommittedInto(consumed, job.Output.Path); err != nil {
			w.logger.Warn().Err(err).Str("job_id", job.JobID).Msg("Compaction committed; its observers failed, retrying")
			return
		}
	}
	if mover, ok := w.cfg.Storage.(storage.ObjectMover); ok {
		if err := mover.RemoveAll(ctx, StagedJobDir(job.JobID)); err != nil {
			w.logger.Warn().Err(err).Str("job_id", job.JobID).Msg("Could not remove the staged directory; retrying")
			return
		}
	}
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		w.logger.Warn().Err(err).Str("path", path).Msg("Could not remove the completion manifest; retrying")
		return
	}
	delete(w.stagedJobs, job.JobID)
	w.setCommitting(job.JobID, false)
	w.manifestsApplied.Add(1)
	w.settled(job)
	w.logger.Info().Str("job_id", job.JobID).Str("output", job.Output.Path).Int("inputs", len(job.Inputs)).
		Msg("Compaction committed")
}

// endStaged drops a job that did not commit: its staged copy and manifest.
// An input the manifest no longer lists (and this node's outbox does not
// own) was removed by someone else (a DELETE, retention, a re-home, a commit
// of this job before a crash); its local copy goes too, as its delete
// callback, lost with the crash, would have done. Not always here and now:
// a re-home job's source is unlinked by the job once this node's reads from
// before its latch end, a DELETE rewrite's old file by the delete workers
// once the rewrite is on this node, and an input another compaction took by
// the delete workers once that job's output is in place here; InputUnlink
// says which (#2022, #2024).
// The rest are removed before the job's manifest, so a failed removal is
// retried with the job.
//
// A job the fresh view shows committed is not ended: it is finished instead
// (#2011). Abort answers nil for a committed job, so a caller acting on an
// older view (the pass barrier, a commit whose local apply is in flight)
// would otherwise remove the staged directory, which may hold the output's
// only copy.
func (w *CompletionWatcher) endStaged(ctx context.Context, path string, sj StagedJob, why string) {
	w.endStagedAs(ctx, path, sj, why, false)
}

// endStagedAs is endStaged; synced means the caller's view is fresh enough
// for the local deletes without a barrier of its own, and reports the end in
// a summary of its own (the backlog pass, for a waiting job it found dead:
// the job was never staged, so it cannot be committed, and its inputs left
// the manifest on that view; a path that left the manifest is not registered
// again outside a pause). It reports whether the job ended.
func (w *CompletionWatcher) endStagedAs(ctx context.Context, path string, sj StagedJob, why string, synced bool) bool {
	job, inputs := sj.JobID, sj.Inputs
	if len(inputs) > 0 {
		sc := w.cfg.Staged
		if synced {
			// A pause may have started since the pass looked: a restore
			// could put inputs back.
			if w.pausedByGate() {
				return false
			}
		} else if err := sc.SyncManifest(ctx); err != nil {
			return false
		}
		if sj.Output.Path != "" && sc.Status(sj).Committed {
			w.commitStaged(ctx, path, sj, w.stagedState(job))
			return false
		}
		for _, in := range inputs {
			if sc.Registered(in.Path) || sc.HoldsRegistration(in.Path) {
				continue
			}
			// Asked, not assumed: the input may have left the manifest
			// for a re-home job or a DELETE rewrite whose own unlink waits
			// for this node's reads (#2022).
			if sc.InputUnlink(ctx, in.Path) != InputDeleteHere {
				continue
			}
			if err := w.cfg.Storage.Delete(ctx, in.Path); err != nil && !errors.Is(err, os.ErrNotExist) {
				return false
			}
		}
	}
	if mover, ok := w.cfg.Storage.(storage.ObjectMover); ok && validateJobID(job) == nil {
		if err := mover.RemoveAll(ctx, StagedJobDir(job)); err != nil {
			w.logger.Warn().Err(err).Str("job_id", job).Msg("Could not remove the staged directory; retrying")
			return false
		}
	}
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		return false
	}
	delete(w.stagedJobs, job)
	w.setCommitting(job, false)
	if synced {
		w.logger.Debug().Str("job_id", job).Str("reason", why).Msg("Staged compaction dropped")
		return true
	}
	w.logger.Warn().Str("job_id", job).Str("reason", why).
		Msg("Staged compaction dropped; its inputs stay unless they already left the cluster manifest, and a later cycle compacts them")
	return true
}

// abortOrphanStaged aborts the uncommitted jobs this node staged and holds no
// manifest for (it crashed and lost its completion directory, or the
// manifest was removed): nothing will commit them, and they keep their inputs
// out of compaction.
func (w *CompletionWatcher) abortOrphanStaged(ctx context.Context) {
	sc := w.cfg.Staged
	if sc == nil || time.Since(w.lastOrphanSweep) < stagedOrphanEvery {
		return
	}
	w.lastOrphanSweep = time.Now()
	for _, job := range sc.OwnStaged() {
		if w.HasStagedJob(job) {
			continue
		}
		if err := sc.Abort(ctx, job, "the compactor holds no record of it"); err != nil {
			w.logger.Debug().Err(err).Str("job_id", job).Msg("Aborting an orphaned staged compaction failed; retrying")
			continue
		}
		w.logger.Warn().Str("job_id", job).Msg("Aborted a staged compaction this node no longer has a record of")
	}
}

func errText(err error) string {
	if err == nil {
		return "no reason given"
	}
	return err.Error()
}

// SetStagedIntoObserver sets OnCommittedInto (#1683). Call before Start.
func (w *CompletionWatcher) SetStagedIntoObserver(fn func(inputs []string, output string) error) {
	w.cfg.OnCommittedInto = fn
}

// SetStagedObservers sets BeforeCommit and OnCommitted (the manager's
// observers, which exist once the watcher does). Call before Start.
func (w *CompletionWatcher) SetStagedObservers(before func(output string), committed func(inputs []string) error) {
	w.cfg.BeforeCommit, w.cfg.OnCommitted = before, committed
}

// SetStagedFinished sets OnFinished. Call before Start.
func (w *CompletionWatcher) SetStagedFinished(finished func()) {
	w.cfg.OnFinished = finished
}

// SetStagedSettled sets OnSettled (the manager's MeasurementCompacted).
func (w *CompletionWatcher) SetStagedSettled(settled func(database, measurement string)) {
	w.cfg.OnSettled = settled
}

// settled reports a staged job whose inputs are gone and output in place.
func (w *CompletionWatcher) settled(job StagedJob) {
	if w.cfg.OnSettled != nil {
		w.cfg.OnSettled(job.Output.Database, job.Output.Measurement)
	}
}
