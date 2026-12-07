package compaction

// Phase 4 CompletionWatcher: the parent-side component that bridges the
// completion-manifest handoff into Raft commands.
//
// Responsibility: poll {CompletionDir} on a tick, read each pending manifest,
// and apply RegisterFile / DeleteFile via a ManifestBridge into the cluster
// coordinator. On success, remove the manifest from disk. On failure, leave
// it in place and retry next tick.
//
// The watcher is intentionally dumb — all the smarts live in:
//   - the subprocess (which writes the manifests atomically with state
//     transitions; see completion.go)
//   - the bridge (which owns the leader-check and the mapping from
//     CompactedOutput to the Raft command shape)
//
// This keeps the watcher single-purpose and lets both sides be tested in
// isolation with stubs.

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/basekick-labs/arc/internal/storage"
	"github.com/rs/zerolog"
)

// ErrNotLeader is returned by a ManifestBridge when the local node is not
// the Raft leader and therefore cannot append to the cluster manifest.
// The watcher treats this as a transient retry condition: the completion
// manifest is kept on disk, no counters are incremented, and the next poll
// cycle tries again. By the time Raft leadership stabilizes (sub-second in
// practice) the retry succeeds.
//
// Why a sentinel instead of a generic retryable error: we want the watcher
// to distinguish leader flap (expected, noisy, don't log at Error) from a
// real bridge failure (unexpected, should surface loudly). errors.Is against
// ErrNotLeader is the cheapest way to make that distinction explicit.
var ErrNotLeader = errors.New("compaction bridge: not the Raft leader")

// CompactedFile is the cluster-agnostic shape the bridge uses to register
// a compacted output in the Raft manifest. It intentionally excludes
// raft.FileEntry.LSN (the FSM stamps it at apply time) and
// raft.FileEntry.OriginNodeID (the bridge sets it to the local node ID
// because the compactor IS the origin from Phase 2/3's perspective).
//
// The bridge converts CompactedFile to raft.FileEntry inside the cluster
// package, keeping the compaction package free of any raft.* imports.
type CompactedFile struct {
	Path          string // storage-relative path
	SHA256        string // hex-encoded 64 chars
	SizeBytes     int64
	Database      string
	Measurement   string
	PartitionTime time.Time
	Tier          string
	CreatedAt     time.Time
}

// DeleteSourceOp carries the arguments for a DeleteCompactedSource batch
// operation. A struct rather than bare string fields keeps the batch call
// signature extensible without breaking callers.
type DeleteSourceOp struct {
	Path   string
	Reason string
}

// ManifestBridge is the narrow interface the compaction package imports
// from the cluster package. It abstracts "append to the cluster manifest"
// without pulling in the Raft types or the coordinator struct directly.
//
// Both methods MUST return ErrNotLeader (via %w wrapping) when the local
// node is not the Raft leader — the watcher relies on errors.Is to keep
// the manifest on disk for retry. Any other error is treated as a hard
// failure and the manifest is kept for inspection but the failure is
// logged at Error.
//
// Context is accepted so the watcher can bound each apply attempt by its
// poll interval; implementations typically pass it through to the Raft
// Apply call's timeout budget.
type ManifestBridge interface {
	RegisterCompactedFile(ctx context.Context, file CompactedFile) error
	DeleteCompactedSource(ctx context.Context, path, reason string) error
	// BatchFileOps groups all register and delete operations for one manifest
	// into a single Raft log entry. The watcher always calls this in applyOne
	// instead of the individual methods — O(1) Raft applies per manifest
	// regardless of file count.
	BatchFileOps(ctx context.Context, registers []CompactedFile, deletes []DeleteSourceOp) error
}

// CompletionWatcherConfig bundles the watcher's dependencies and tunables.
// All fields are required unless explicitly marked optional.
type CompletionWatcherConfig struct {
	// Dir is the local-disk directory scanned for pending completion manifests.
	// Matches the compaction Manager's CompletionDir field. Must not be empty.
	Dir string

	// Bridge is the cluster-side manifest appender. Required.
	Bridge ManifestBridge

	// PollInterval is the time between scan cycles. Default: 1s. Smaller
	// values catch up faster but add load; larger values delay visibility
	// of compacted files in the cluster manifest.
	PollInterval time.Duration

	// ApplyTimeout bounds a single bridge call. Default: 5s. The watcher
	// derives a fresh context from its own context with this deadline for
	// each Register/Delete call so a stuck bridge call doesn't pin the
	// poll loop.
	ApplyTimeout time.Duration

	// PauseGate, when set, reports whether compaction is paused cluster-wide
	// (#1087). While it reports paused, manifests in state output_written
	// are left untouched: their phase-1 register would otherwise be
	// re-issued by a fresh watcher (registeredOutputs is per instance, so a
	// process restart or a regained lease re-registers), and a restore may
	// just have removed that very output from the manifest. sources_deleted
	// manifests are applied regardless: they are the drain the pause ack
	// waits for. nil means never paused.
	PauseGate func() bool

	// Staged commit (#1207 d2a2a); nil Staged means no staged manifests are
	// expected. Storage is this node's backend (the staged copy, the output,
	// the inputs); the legacy path also uses it, to check that an
	// output_written record's output is in storage before registering it. BeforeCommit runs before a job's commit is proposed,
	// OnCommitted after it applied and the output is in place, with the
	// inputs consumed (its error retries the job's finish).
	Staged       StagedCommitter
	Storage      storage.Backend
	BeforeCommit func(output string)
	OnCommitted  func(inputs []string) error
	// OnCommittedInto runs right after OnCommitted succeeded, with the job's
	// output (#1683). Its error retries the finish, as OnCommitted's does.
	OnCommittedInto func(inputs []string, output string) error
	// OnFinished runs when an object job's finisher ended it, its input
	// objects deleted (#1207 d2a2b).
	OnFinished func()
	// OnSettled, when set, is told the database and measurement of a staged
	// job once its inputs are removed and its output is in place here: a
	// local job at its commit, an object job when its finisher ended it
	// (#1722: the Iceberg export catches up then).
	OnSettled func(database, measurement string)

	// Logger receives structured log output. Defaults to Nop if zero.
	Logger zerolog.Logger
}

// CompletionWatcher polls the completion-manifest directory and applies
// pending manifests via the ManifestBridge. Run one per compactor node.
//
// Lifecycle:
//
//	w := NewCompletionWatcher(cfg)
//	w.Start(ctx)  // kicks off the poll loop in a background goroutine
//	...
//	w.Stop()      // signals stop, waits for the loop to drain one final poll
//
// The watcher is safe to Start/Stop multiple times. It is NOT safe for
// concurrent Start calls from different goroutines.
type CompletionWatcher struct {
	cfg    CompletionWatcherConfig
	logger zerolog.Logger

	// Lifecycle
	ctx     context.Context
	cancel  context.CancelFunc
	wg      sync.WaitGroup
	mu      sync.Mutex
	started bool

	// registeredOutputs tracks job IDs whose RegisterCompactedFile has
	// already been applied while the manifest was in output_written state.
	// This prevents redundant Raft traffic on every poll tick while
	// waiting for the subprocess to advance the manifest to
	// sources_deleted. The set is cleared when the manifest is removed
	// (sources_deleted applied) or on watcher restart.
	//
	// Guarded by applyMu: the loop goroutine reads and writes it in
	// applyOne, and RetractOutput (the compaction cycle's goroutine) drops
	// an entry.
	registeredOutputs map[string]struct{}

	// applyMu serialises the legacy (non-staged) part of applyOne with
	// RetractOutput, so a register cannot land after the un-register it
	// would undo. Not held across the staged path, which calls back into
	// the compaction manager and can run long.
	applyMu sync.Mutex

	// unregisterableLogged holds the jobs whose output_written record was
	// left unapplied because its output is not in storage as recorded,
	// with the poll count at which to look again: the warning lands once
	// per job and the storage check is not repeated every poll. Guarded by
	// applyMu.
	unregisterableLogged map[string]int64

	// pauseSkipLogged is set once the watcher has logged that it is leaving
	// output_written manifests alone under a pause (#1087), and cleared when
	// the pause ends, so the log line lands once per pause, not per tick.
	// Loop goroutine only.
	pauseSkipLogged bool

	// Staged commit state (#1207 d2a2a): per-job memory (loop goroutine
	// only), what other goroutines read, and the orphan sweep's pace.
	stagedJobs      map[string]*stagedJobState
	reg             stagedRegistry
	lastOrphanSweep time.Time

	// The staged backlog (#2011, watcher_backlog.go): the local staged
	// manifests, read once (loop goroutine only), and its size and the jobs
	// waiting for a slot (atomic, read by the manager and Stats).
	backlog               map[string]*backlogEntry
	lastBacklogInputCheck time.Time
	lastBacklogWaitLog    time.Time
	backlogSize           atomic.Int64
	backlogWaiting        atomic.Int64
	backlogDeadDropped    atomic.Int64
	// backlogDropsPending: the last pass ran out of its drop budget with
	// dead jobs left; the next checks inputs at once (loop goroutine only).
	backlogDropsPending bool

	// Metrics (atomic for lock-free observability via Stats)
	pollsTotal         atomic.Int64 // total scan cycles attempted
	manifestsSeen      atomic.Int64 // manifests observed across all polls
	manifestsApplied   atomic.Int64 // successful full applies (removed after)
	manifestsNotLeader atomic.Int64 // skipped because we're not the Raft leader
	applyErrors        atomic.Int64 // bridge errors that are NOT ErrNotLeader
	registerCalls      atomic.Int64 // total files registered (items, not calls)
	deleteCalls        atomic.Int64 // total files deleted (items, not calls)
	batchCalls         atomic.Int64 // total BatchFileOps calls (one per manifest apply)
	lastPollAt         atomic.Int64 // unix nanos of most recent poll end
}

// NewCompletionWatcher constructs a watcher. Returns an error if any
// required dependency is missing.
func NewCompletionWatcher(cfg CompletionWatcherConfig) (*CompletionWatcher, error) {
	if cfg.Dir == "" {
		return nil, errors.New("completion watcher: Dir is required")
	}
	if cfg.Bridge == nil {
		return nil, errors.New("completion watcher: Bridge is required")
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 1 * time.Second
	}
	if cfg.ApplyTimeout <= 0 {
		cfg.ApplyTimeout = 5 * time.Second
	}
	return &CompletionWatcher{
		cfg:                  cfg,
		logger:               cfg.Logger.With().Str("component", "compaction-completion-watcher").Logger(),
		registeredOutputs:    make(map[string]struct{}),
		unregisterableLogged: make(map[string]int64),
	}, nil
}

// Start launches the poll loop in a background goroutine. Safe to call
// multiple times — second and subsequent calls are no-ops.
func (w *CompletionWatcher) Start(parentCtx context.Context) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.started {
		return
	}
	w.ctx, w.cancel = context.WithCancel(parentCtx)
	w.started = true
	w.wg.Add(1)
	go w.loop()
	w.logger.Info().
		Str("dir", w.cfg.Dir).
		Dur("poll_interval", w.cfg.PollInterval).
		Dur("apply_timeout", w.cfg.ApplyTimeout).
		Msg("Phase 4 completion watcher started")
}

// Stop signals the poll loop to exit and waits for it to drain. Safe to
// call multiple times; second and subsequent calls are no-ops. After Stop,
// the watcher can be Started again with a fresh context if desired.
func (w *CompletionWatcher) Stop() {
	w.mu.Lock()
	if !w.started {
		w.mu.Unlock()
		return
	}
	w.cancel()
	w.mu.Unlock()
	w.wg.Wait()
	w.mu.Lock()
	w.started = false
	w.mu.Unlock()
	w.logger.Info().
		Int64("polls_total", w.pollsTotal.Load()).
		Int64("manifests_applied", w.manifestsApplied.Load()).
		Int64("manifests_not_leader", w.manifestsNotLeader.Load()).
		Int64("apply_errors", w.applyErrors.Load()).
		Msg("Phase 4 completion watcher stopped")
}

// PendingCommits reports the completion manifests waiting in the pending
// directory by state (#1087), so the cluster-wide compaction pause can tell
// when this node has drained its phase-2 commits: sourcesDeleted counts
// manifests whose inputs are gone from storage but not yet manifest-deleted
// (the poll loop applies them at its next tick; the pause waits for zero),
// outputWritten lists the job IDs of manifests at output_written (the output
// is registered, or is waiting to be because it is not in storage as
// recorded) whose subprocess has not yet reported the inputs deleted. Once no compaction
// cycle is running no subprocess is alive, so an output_written manifest at
// that point is stuck and will not advance; the caller warns and proceeds.
// writing_output manifests are left out: they belong to a live subprocess, or
// are orphans the startup cleanup removes. A manifest that cannot be read is
// left out too: the poll loop cannot apply it either, so it is not a pending
// commit. Reads only the directory; safe alongside the poll loop.
func (w *CompletionWatcher) PendingCommits() (sourcesDeleted int, outputWritten []string, err error) {
	paths, err := listPendingCompletionManifests(w.cfg.Dir)
	if err != nil {
		return 0, nil, err
	}
	// A staged manifest counts only in its commit branch (below); a large
	// backlog is not read again on every quiescer tick (#2011).
	w.reg.mu.Lock()
	unstaged := paths[:0:0]
	for _, p := range paths {
		if !w.reg.paths[p] {
			unstaged = append(unstaged, p)
		}
	}
	w.reg.mu.Unlock()
	for _, path := range unstaged {
		manifest, rerr := readCompletionManifest(path)
		if rerr != nil {
			continue
		}
		switch manifest.State {
		case CompletionStateSourcesDeleted:
			sourcesDeleted++
		case CompletionStateOutputWritten:
			outputWritten = append(outputWritten, manifest.JobID)
		}
	}
	// A staged job in its commit branch has deleted its inputs from the
	// manifest and is finishing; the pause waits for it like a phase 2.
	// Jobs the cluster staged and has not committed end at the pause on
	// their own; jobs it never staged wait for the pause to end (#2011).
	return sourcesDeleted + w.committingCount(), outputWritten, nil
}

// Stats returns a point-in-time snapshot of the watcher's metrics, suitable
// for /api/v1/cluster/status. The returned map is safe to marshal as JSON
// directly — all values are int64 or strings.
func (w *CompletionWatcher) Stats() map[string]int64 {
	return map[string]int64{
		"polls_total":          w.pollsTotal.Load(),
		"manifests_seen":       w.manifestsSeen.Load(),
		"manifests_applied":    w.manifestsApplied.Load(),
		"manifests_not_leader": w.manifestsNotLeader.Load(),
		"apply_errors":         w.applyErrors.Load(),
		"register_calls":       w.registerCalls.Load(),
		"delete_calls":         w.deleteCalls.Load(),
		"batch_calls":          w.batchCalls.Load(),
		"last_poll_at":         w.lastPollAt.Load(),
		"staged_backlog":       w.backlogSize.Load(),
		"staged_waiting_slot":  w.backlogWaiting.Load(),
		"staged_dead_dropped":  w.backlogDeadDropped.Load(),
	}
}

// loop is the background poll loop. Ticks on cfg.PollInterval, honors
// ctx cancellation, runs a final poll on shutdown to drain any manifests
// that accumulated during the shutdown grace period.
func (w *CompletionWatcher) loop() {
	defer w.wg.Done()

	ticker := time.NewTicker(w.cfg.PollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-w.ctx.Done():
			// Final drain pass with a fresh context so bridge calls don't
			// fail immediately with "context canceled". The 10s timeout
			// bounds how long shutdown waits for the drain to finish. If
			// this pass hits ErrNotLeader or an error, the manifests stay
			// on disk and the NEXT compactor start picks them up.
			drainCtx, drainCancel := context.WithTimeout(context.Background(), 10*time.Second)
			w.poll(drainCtx)
			drainCancel()
			return
		case <-ticker.C:
			w.poll(w.ctx)
		}
	}
}

// poll runs a single scan cycle: list pending manifests, apply each in
// order, remove on success. Never panics; internal errors are logged and
// counted but do not propagate out. The ctx argument is used for bridge
// calls — during normal operation it's w.ctx; during shutdown drain it's
// a fresh context with a bounded timeout.
func (w *CompletionWatcher) poll(ctx context.Context) {
	w.pollsTotal.Add(1)
	defer w.lastPollAt.Store(time.Now().UnixNano())

	paths, err := listPendingCompletionManifests(w.cfg.Dir)
	if err != nil {
		w.logger.Warn().Err(err).Str("dir", w.cfg.Dir).Msg("Failed to list pending completion manifests")
		return
	}
	other := paths
	if w.cfg.Staged != nil {
		other = w.refreshBacklog(paths)
		if len(w.backlog) > 0 {
			w.applyBacklog(ctx, paths)
		} else {
			w.backlogWaiting.Store(0)
			w.abortOrphanStaged(ctx)
		}
	}
	if len(other) == 0 {
		return
	}

	for _, path := range other {
		// Check ctx between manifests so shutdown is responsive even on a
		// large backlog. We don't check mid-apply because a single apply
		// is bounded by ApplyTimeout and is expected to be sub-second.
		if ctx.Err() != nil {
			return
		}
		w.applyOne(ctx, path)
	}
}

// RetractOutput un-registers a legacy compaction output before the caller
// removes it from storage, or after finding it missing: it removes the
// output's cluster manifest entry and the completion record that would
// (re)register it. Crash recovery calls it before it discards an output whose
// stored size disagrees with the job's, and before it gives up on a job whose
// output is gone. Without it the cluster manifest keeps an entry for a file
// no node holds (#1811).
//
// Order, and why:
//
//  1. the output_written record is removed first, so no watcher instance
//     can register the output afterwards;
//  2. then the cluster manifest entry, one Raft batch. It is issued whether
//     or not this node has a record: on shared storage the output may have
//     been registered by another node's watcher. Deleting a path the
//     manifest does not hold is a no-op.
//
// The caller's storage delete comes after both. Any error means the caller
// must delete NOTHING and keep its recovery manifest. Every step is
// idempotent, and nothing but a later compaction cycle with that recovery
// manifest in its scope repeats it. A failure after step 1 leaves the entry
// and the file in place with no record; step 2 needs no record, so such a
// cycle can still finish the job.
//
// A record at sources_deleted is refused: the watcher is about to delete
// the job's sources from the cluster manifest, and the output is then the
// only copy.
func (w *CompletionWatcher) RetractOutput(ctx context.Context, jobID, outputPath string) error {
	w.applyMu.Lock()
	defer w.applyMu.Unlock()

	// The gate is read directly: pausedByGate also updates loop-goroutine
	// state. A cycle does not start under a pause, so this is a backstop.
	if w.cfg.PauseGate != nil && w.cfg.PauseGate() {
		return errors.New("compaction is paused cluster-wide; not un-registering a compaction output")
	}

	if err := validateJobID(jobID); err == nil {
		recordPath := filepath.Join(w.cfg.Dir, jobID+".json")
		record, err := readCompletionManifest(recordPath)
		switch {
		case errors.Is(err, os.ErrNotExist):
		case err != nil:
			return fmt.Errorf("read completion record of job %s before un-registering its output: %w", jobID, err)
		case record.State == CompletionStateOutputWritten:
			if err := deleteCompletionManifest(recordPath); err != nil {
				return fmt.Errorf("remove completion record of job %s before un-registering its output: %w", jobID, err)
			}
		case record.State == CompletionStateWritingOutput:
			// Never registered; the parent drops the record.
		default:
			return fmt.Errorf("completion record of job %s is in state %q; not un-registering its output", jobID, record.State)
		}
	}

	applyCtx, cancel := context.WithTimeout(ctx, w.cfg.ApplyTimeout)
	err := w.cfg.Bridge.BatchFileOps(applyCtx, nil, []DeleteSourceOp{{
		Path:   outputPath,
		Reason: "compaction-recovery:" + jobID,
	}})
	cancel()
	w.batchCalls.Add(1)
	w.deleteCalls.Add(1)
	if err != nil {
		return fmt.Errorf("un-register compaction output %s from the cluster manifest: %w", outputPath, err)
	}
	delete(w.registeredOutputs, jobID)
	delete(w.unregisterableLogged, jobID)
	return nil
}

// unregisterableRecheckPolls is how many polls pass before an output_written
// record whose output was not in storage as recorded is checked again.
const unregisterableRecheckPolls = 60

// pausedByGate reports the cluster-wide compaction pause (#1087) through the
// configured gate, and re-arms the once-per-pause log line when it ends.
func (w *CompletionWatcher) pausedByGate() bool {
	if w.cfg.PauseGate == nil {
		return false
	}
	paused := w.cfg.PauseGate()
	if !paused {
		w.pauseSkipLogged = false
	}
	return paused
}

// applyOne processes a single completion manifest: read, apply via bridge,
// remove on success. On bridge error leaves the manifest in place.
func (w *CompletionWatcher) applyOne(ctx context.Context, path string) {
	manifest, err := readCompletionManifest(path)
	if errors.Is(err, os.ErrNotExist) {
		// Removed since the listing: the parent drops a finished job's
		// writing_output record (#1343), and this poll raced it.
		return
	}
	if err != nil {
		w.logger.Warn().Err(err).Str("path", path).Msg("Failed to read completion manifest; leaving in place")
		w.applyErrors.Add(1)
		return
	}
	w.manifestsSeen.Add(1)

	// writing_output manifests are still in progress inside the subprocess.
	// The watcher ignores them until the subprocess advances the state.
	// Orphan cleanup for stuck writing_output is handled separately: the
	// parent drops a finished job's record once its subprocess exited
	// (#1343), and Manager.CleanupOrphanedCompletionManifests at startup.
	if manifest.State == CompletionStateStaged {
		// With a staged commit wired, staged manifests are the backlog's
		// (applyBacklog, after its barrier): one that became staged since
		// this poll's listing is picked up by the next.
		if w.cfg.Staged == nil {
			w.applyStaged(ctx, path, manifest)
		}
		return
	}
	if manifest.State == CompletionStateWritingOutput {
		return
	}

	// The cluster-wide compaction pause (#1087): an output_written manifest
	// waits for the pause to end. Its phase-1 register may already have been
	// applied by a previous watcher instance, and a restore holding the
	// pause may have removed that output from the manifest; re-registering
	// it now would leave a manifest entry no node holds. sources_deleted
	// manifests fall through: applying them is how this node drains before
	// it acks the pause.
	if manifest.State == CompletionStateOutputWritten && w.pausedByGate() {
		if !w.pauseSkipLogged {
			w.pauseSkipLogged = true
			w.logger.Info().
				Str("job_id", manifest.JobID).
				Msg("Compaction is paused cluster-wide; leaving output_written completion manifests on disk until it ends")
		}
		return
	}

	// From here on the legacy path: serialised with RetractOutput, and the
	// record is read again under the lock, since a retract may have removed
	// it since the read above.
	w.applyMu.Lock()
	defer w.applyMu.Unlock()
	manifest, err = readCompletionManifest(path)
	if errors.Is(err, os.ErrNotExist) {
		return
	}
	if err != nil {
		w.logger.Warn().Err(err).Str("path", path).Msg("Failed to read completion manifest; leaving in place")
		w.applyErrors.Add(1)
		return
	}
	if manifest.State != CompletionStateOutputWritten && manifest.State != CompletionStateSourcesDeleted {
		return
	}

	// Skip RegisterCompactedFile if we already applied it for this job on
	// a previous tick. This happens when the manifest is in output_written
	// state: the register succeeds, but we leave the manifest in place
	// waiting for the subprocess to advance to sources_deleted. Without
	// this check, every poll tick would re-issue the same RegisterFile
	// commands (idempotent but wasteful Raft traffic).
	_, alreadyRegistered := w.registeredOutputs[manifest.JobID]

	// Build the register slice. Skipped if RegisterFile was already applied
	// on a previous tick (manifest in output_written waiting for the
	// subprocess to advance to sources_deleted).
	var registers []CompactedFile
	if !alreadyRegistered {
		for _, output := range manifest.Outputs {
			registers = append(registers, CompactedFile{
				Path:          output.Path,
				SHA256:        output.SHA256,
				SizeBytes:     output.SizeBytes,
				Database:      output.Database,
				Measurement:   output.Measurement,
				PartitionTime: output.PartitionTime,
				Tier:          output.Tier,
				CreatedAt:     output.CreatedAt,
			})
		}
	}

	// An output_written record says "this output is in storage": check that
	// it still is before telling the cluster so. The record outlives the
	// file when recovery discards or misses the output on another node, or
	// when the file is removed some other way, and this watcher's memory of
	// having registered it does not survive a restart. Registering it then
	// would leave a cluster manifest entry no node can serve (#1811).
	//
	// Only for output_written. Once the sources are deleted the output is
	// all there is, and the cluster manifest must stop listing the sources
	// whatever state the output is in.
	if len(registers) > 0 && manifest.State == CompletionStateOutputWritten && w.cfg.Storage != nil {
		// A record already found wanting is looked at again only every
		// unregisterableRecheckPolls polls: nothing may ever remove it (the
		// job was recovered on another node), and a storage request per
		// poll for it would never end.
		if next, waiting := w.unregisterableLogged[manifest.JobID]; waiting && w.pollsTotal.Load() < next {
			return
		}
		for _, output := range manifest.Outputs {
			// Bounded: this runs under applyMu, which RetractOutput (the
			// compaction cycle) waits on.
			statCtx, statCancel := context.WithTimeout(ctx, w.cfg.ApplyTimeout)
			size, statErr := w.cfg.Storage.StatFile(statCtx, output.Path)
			statCancel()
			if statErr != nil {
				// Unknown: try again next tick.
				w.logger.Debug().Err(statErr).Str("job_id", manifest.JobID).Str("output", output.Path).
					Msg("Could not check a compaction output before registering it; will retry next tick")
				return
			}
			if size == output.SizeBytes {
				continue
			}
			if _, logged := w.unregisterableLogged[manifest.JobID]; !logged {
				w.logger.Warn().
					Str("job_id", manifest.JobID).
					Str("output", output.Path).
					Int64("recorded_size", output.SizeBytes).
					Int64("stored_size", size).
					Msg("Compaction output is not in storage as its completion record describes (stored_size -1 means absent); not registering it in the cluster manifest. The record stays and is looked at again periodically; nothing removes it unless this node's own recovery handles the job, so delete it by hand if the job was recovered elsewhere")
			}
			w.unregisterableLogged[manifest.JobID] = w.pollsTotal.Load() + unregisterableRecheckPolls
			return
		}
		delete(w.unregisterableLogged, manifest.JobID)
	}

	// Build the delete slice. Only safe once the subprocess has confirmed
	// sources are gone from storage (sources_deleted state). In
	// output_written state the sources still exist on disk — issuing
	// DeleteFile before that would make the manifest claim they're gone
	// while they're still readable, breaking "manifest is source of truth".
	var deletes []DeleteSourceOp
	if manifest.State == CompletionStateSourcesDeleted {
		for _, source := range manifest.DeletedSources {
			deletes = append(deletes, DeleteSourceOp{
				Path:   source,
				Reason: fmt.Sprintf("compaction:%s", manifest.JobID),
			})
		}
	}

	// Nothing to do yet: registers already applied and not yet sources_deleted.
	if len(registers) == 0 && len(deletes) == 0 {
		return
	}

	// One Raft log entry for the whole manifest — O(1) applies regardless
	// of file count.
	applyCtx, cancel := context.WithTimeout(ctx, w.cfg.ApplyTimeout)
	err = w.cfg.Bridge.BatchFileOps(applyCtx, registers, deletes)
	cancel()
	w.batchCalls.Add(1)
	w.registerCalls.Add(int64(len(registers)))
	w.deleteCalls.Add(int64(len(deletes)))

	if err != nil {
		if errors.Is(err, ErrNotLeader) {
			w.manifestsNotLeader.Add(1)
			w.logger.Debug().
				Str("job_id", manifest.JobID).
				Msg("Not leader; will retry completion manifest next tick")
			return
		}
		w.applyErrors.Add(1)
		w.logger.Error().
			Err(err).
			Str("job_id", manifest.JobID).
			Msg("Bridge BatchFileOps failed; leaving manifest for retry")
		return
	}

	// Mark registers applied so the next tick skips the register phase
	// while waiting for sources_deleted.
	if len(registers) > 0 {
		w.registeredOutputs[manifest.JobID] = struct{}{}
	}

	// If we only registered (no deletes yet), leave the manifest in place:
	// the subprocess will rewrite it in sources_deleted state shortly.
	// This is NOT an error — it's the normal two-step progression.
	if manifest.State != CompletionStateSourcesDeleted {
		return
	}

	// All bridge calls succeeded. Remove the manifest so the next tick
	// doesn't re-apply them (even though the FSM handlers are idempotent,
	// re-applying is wasted Raft traffic).
	if err := deleteCompletionManifest(path); err != nil {
		w.logger.Warn().
			Err(err).
			Str("path", path).
			Msg("Failed to remove completion manifest after successful apply; will retry cleanup next tick")
		w.applyErrors.Add(1)
		return
	}
	// Clean up the in-memory dedup tracker — the manifest is gone from
	// disk so no future tick will see it.
	delete(w.registeredOutputs, manifest.JobID)
	delete(w.unregisterableLogged, manifest.JobID)
	w.manifestsApplied.Add(1)
	w.logger.Info().
		Str("job_id", manifest.JobID).
		Int("outputs", len(manifest.Outputs)).
		Int("deleted_sources", len(manifest.DeletedSources)).
		Msg("Phase 4 completion manifest applied and removed")
}
