package compaction

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/basekick-labs/arc/internal/metrics"
	"github.com/basekick-labs/arc/internal/storage"
	"github.com/rs/zerolog"
)

// ErrCycleAlreadyRunning is returned when attempting to start a compaction cycle while one is already in progress
var ErrCycleAlreadyRunning = errors.New("compaction cycle already running")

// ErrCompactionPaused is returned by a cycle that did not start, or stopped
// at a batch boundary, because compaction is paused cluster-wide (#1087): a
// cluster restore holds the pause while it rewrites the manifest. Batches
// already running finish first; the cycle status is "paused". Not an error
// for the scheduler, which logs it at Info.
var ErrCompactionPaused = errors.New("compaction is paused cluster-wide")

// ErrCompactionStopping is returned by a cycle that did not start, or stopped
// at a batch boundary, because the server is shutting down (#1887), and by
// ClaimCycle once shutdown has begun. Like the pause, a running batch is
// never killed for it; only BeginShutdown's caller, at its deadline, cancels
// what is still running (KillCycles).
var ErrCompactionStopping = errors.New("compaction is stopping: the server is shutting down")

// Where a cycle came from, recorded on its outcome so an operator can tell
// their own trigger's cycle from the scheduler's. "unspecified" is the honest
// label for the public RunCompactionCycle* family: the scheduler claims a cycle
// and runs its body directly, so those exported entries have no production
// caller today and guessing "scheduler" for them would mislabel whichever caller
// is added next.
const (
	cycleSourceAPI         = "api"
	cycleSourceScheduler   = "scheduler"
	cycleSourceUnspecified = "unspecified"
)

// CycleHistoryLimit bounds the retained cycle outcomes (#1162). Exported so
// the API can clamp its limit parameter to it.
//
// The default schedules are hourly "5 * * * *" plus daily "0 3 * * *", so a
// completely idle node still burns 25 ids a day -- every tick claims a cycle
// and records a slot even with zero candidates. 500 is therefore ~20 days at
// the defaults, and ~41 hours at the "*/5 * * * *" an operator reconciling a
// large migration might set. 100 (the bound appendJobHistory uses) would have
// been 4 days and 8.3 hours respectively: short enough that the scheduler's
// own empty cycles would evict an operator's trigger overnight.
const CycleHistoryLimit = 500

// cycleFailedPartitionLimit bounds the DISTINCT partitions recorded per cycle.
//
// #1162 shipped this as a 10-entry sample, on the assumption that job history
// could answer the rest once it carried a cycle id. It cannot: every
// invocation of compactFilesAdaptively writes a job record, and a batch killed
// for memory splits 30 -> 15 -> 7 -> 3, so ONE failing batch emits four
// records. The customer case is 80 partitions over ~1,500 batches, so a cycle
// that fails throughout emits ~6,000 records against a 100-entry job ring --
// under 2% of the answer. (Even one batch per partition would be ~320, still
// three times the ring.)
//
// This list is the complete answer instead, because it is populated at the
// outer dispatch level (one call per failed batch, no split-attempt noise) and
// keyed by partition path, so the many batches of one partition collapse to
// one entry. The customer case that motivated #1162 is 80 partitions over
// ~1,500 batches; deduplicated that is 80 entries.
//
// 200 distinct partitions is ~16 KB per cycle at typical path lengths. Against
// CycleHistoryLimit that is a ~8 MB ceiling, reached only if all 500 retained
// cycles each failed 200+ distinct partitions -- a wholly broken deployment.
// Typical cost is zero, because a healthy cycle fails nothing.
const cycleFailedPartitionLimit = 200

// cycleProgress holds a running cycle's live counters. These were locals in
// runClaimed, which meant a lookup of a running cycle could report its scope
// and start time but nothing about progress -- useless for the multi-hour
// cycles this endpoint exists to observe. The outcome record holds a pointer
// while the cycle runs; the finalizer copies the values out and clears it.
type cycleProgress struct {
	discovered      atomic.Int64
	started         atomic.Int64
	succeeded       atomic.Int64
	failed          atomic.Int64
	interrupted     atomic.Int64
	discoveryErrors atomic.Int64
	// skippedTooWide counts candidates left alone as too wide to compact
	// (too_wide.go). Not part of discovered: they are not batches.
	skippedTooWide atomic.Int64

	mu sync.Mutex
	// failedPartitions maps a partition path to how many of its batches
	// failed, so one entry covers a partition however many batches it was
	// split into. failedTruncated records that the distinct-partition cap was
	// reached, so a consumer never reads a capped list as complete.
	failedPartitions map[string]int
	failedTruncated  bool
}

// recordFailure counts a failed batch against its partition. Called once per
// failed batch from the outer dispatch loop, so the count is in batches while
// the key space is partitions.
//
// A partition already present is always counted, even past the cap: the cap
// bounds how many DISTINCT partitions are tracked, not how many failures an
// already-tracked partition may accumulate.
func (p *cycleProgress) recordFailure(partitionPath string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.failedPartitions == nil {
		p.failedPartitions = make(map[string]int)
	}
	if _, known := p.failedPartitions[partitionPath]; !known && len(p.failedPartitions) >= cycleFailedPartitionLimit {
		p.failedTruncated = true
		return
	}
	p.failedPartitions[partitionPath]++
}

// snapshotFailedPartitions copies the map out from under the mutex, with the
// flag saying whether the distinct-partition cap dropped anything.
func (p *cycleProgress) snapshotFailedPartitions() (map[string]int, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.failedPartitions) == 0 {
		return nil, p.failedTruncated
	}
	return copyCounts(p.failedPartitions), p.failedTruncated
}

// CycleRecord is the outcome of one compaction cycle. It records only eligible
// batches actually discovered during this cycle; unvisited measurements are
// never counted as unstarted work.
//
// Exported because the API serves it per cycle id (#1162). Retained in a
// bounded in-memory ring -- see CycleHistoryLimit.
type CycleRecord struct {
	CycleID int64
	Status  string
	Source  string

	// Requested scope. Databases is nil when the cycle covered every database
	// and Measurement is empty when it covered every measurement -- the cycle
	// body works on its own expanded copy, so these stay what the caller asked
	// for, which is what an operator is trying to match against.
	Databases   []string
	Measurement string
	Tiers       []string

	StartedAt  time.Time
	FinishedAt time.Time // zero while the cycle runs

	Discovered      int64
	Started         int64
	Succeeded       int64
	Failed          int64
	Interrupted     int64
	Unstarted       int64
	DiscoveryErrors int64
	// SkippedTooWide counts partitions the cycle left alone because they are
	// remembered as too wide to compact (too_wide.go).
	SkippedTooWide int64

	// Err is the cycle error, truncated. A discovery-error count with no
	// reason attached is a dead end for whoever has to act on it.
	Err string
	// FailedPartitions maps each partition that failed at least one batch to
	// its failed-batch count. Deduplicated by partition, so this is the list
	// of partitions to retry, not a sample of failures.
	FailedPartitions map[string]int
	// FailedPartitionsTruncated is true when more distinct partitions failed
	// than cycleFailedPartitionLimit retains.
	FailedPartitionsTruncated bool

	// progress is non-nil only while the cycle runs, and is read only when
	// FinishedAt is zero. The finalizer copies the counters into the fields
	// above and clears it, so a finished outcome never follows the pointer.
	progress *cycleProgress
}

// counters returns the outcome with its live counters resolved. A running
// cycle's numbers come from progress; a finished one already has them.
func (o CycleRecord) counters() CycleRecord {
	p := o.progress
	if p == nil {
		return o
	}
	o.progress = nil
	// Started is loaded FIRST, deliberately. Every batch is counted in
	// discovered before started, so S <= D at any instant -- but these are two
	// separate loads, and a full discover-dispatch-start sequence landing
	// between them (async preemption can stretch that to milliseconds) would
	// give Started(t2) > Discovered(t1) and a NEGATIVE Unstarted. Loading the
	// smaller counter first makes Unstarted = D(t2) - S(t1) >= 0 always,
	// because discovered is non-decreasing.
	o.Started = p.started.Load()
	o.Discovered = p.discovered.Load()
	o.Succeeded = p.succeeded.Load()
	o.Failed = p.failed.Load()
	o.Interrupted = p.interrupted.Load()
	o.DiscoveryErrors = p.discoveryErrors.Load()
	o.SkippedTooWide = p.skippedTooWide.Load()
	o.Unstarted = o.Discovered - o.Started
	o.FailedPartitions, o.FailedPartitionsTruncated = p.snapshotFailedPartitions()
	return o
}

// clone deep-copies the slices so a retained outcome never shares backing
// storage with a caller outside the lock.
func (o CycleRecord) clone() CycleRecord {
	if o.Databases != nil {
		dbs := make([]string, len(o.Databases))
		copy(dbs, o.Databases)
		o.Databases = dbs
	}
	if o.Tiers != nil {
		tiers := make([]string, len(o.Tiers))
		copy(tiers, o.Tiers)
		o.Tiers = tiers
	}
	o.FailedPartitions = copyCounts(o.FailedPartitions)
	return o
}

// Manager orchestrates compaction jobs across all measurements
type Manager struct {
	// OpenJobs is the legacy jobs whose output and inputs can both be in
	// storage; queries read one side of each (never nil).
	OpenJobs        *OpenJobs
	StorageBackend  storage.Backend
	LockManager     *LockManager
	ManifestManager *ManifestManager

	// Configuration
	MinAgeHours int
	MinFiles    int
	// MaxFilesPerBatch bounds how many files one compaction job feeds to a
	// single DuckDB read_parquet() call. Already clamped to the supported
	// range by NewManager.
	MaxFilesPerBatch int
	MaxConcurrent    int
	CycleTimeout     time.Duration // Shared budget for scheduled and manual cycles
	TempDirectory    string        // Temp directory for compaction files
	MemoryLimit      string        // DuckDB memory limit for EACH subprocess (e.g., "8GB")
	Threads          int           // DuckDB thread count for EACH subprocess (0 = DuckDB decides: the container CPU quota, or all cores when unlimited)

	// excludeDatabases holds compaction.exclude_databases as a set, built
	// once by NewManager from the normalized excludeList. Immutable after
	// construction, so readers need no lock. Consulted only by
	// filterExcludedDatabases — see that method for the semantics.
	excludeDatabases map[string]struct{}
	// excludeList is the normalized, de-duplicated configured order, kept
	// for startup logging and Stats().
	excludeList []string
	// Phase 4: local-disk directory where compaction subprocesses write
	// completion manifests for the parent-side CompletionWatcher to pick
	// up. Empty means "OSS mode, no completion-manifest handoff". Set by
	// the main wiring to filepath.Join(TempDirectory, ".completion", "pending")
	// when clustering + replication are enabled.
	CompletionDir string

	// Sort key configuration (from ingest config)
	SortKeysConfig  map[string][]string // measurement -> sort keys
	DefaultSortKeys []string            // default sort keys

	// Tiers
	Tiers []Tier

	// Job history. Each entry is one ATTEMPT (one subprocess invocation), not
	// one batch: a batch rescued by the adaptive splitter contributes several.
	// tooWide remembers partitions too wide to compact in a job's memory
	// (too_wide.go). Persisted under TempDirectory; per node.
	tooWide *tooWideMemo
	// misfiled is the files compaction leaves alone because a job found rows
	// in them outside the partition they sit in (misfiled.go). Persisted
	// under TempDirectory; per node.
	misfiled *misfiledMemo
	// mergeMisfiledInputs turns that check off
	// (compaction.refuse_misfiled_inputs = false).
	mergeMisfiledInputs bool
	// misfiledPruneFrom is where the next end-of-cycle check of the memo
	// against storage starts (pruneMisfiled).
	misfiledPruneFrom int
	// refusedJobs holds tier+partition of a job that just refused its inputs
	// as misfiled, from compactPartition to the batch loop that called it
	// (a partition's batches run one after another in one goroutine).
	refusedJobs sync.Map
	// settled remembers settled-day jobs that ran and left their files
	// (#1774), so a day the job cannot compact is not run every cycle.
	settled    *settledMemo
	jobHistory []map[string]interface{}

	// activeJobs counts attempts currently in flight -- incremented once
	// compactPartition holds the partition lock and decremented by its defer,
	// so it is the same unit as totalJobsCompleted/Failed/Interrupted and as
	// jobHistory. Two API surfaces advertised this number long before anything
	// produced it: /status emitted null and /jobs an unconditional 0 (#1168).
	// Read it through ActiveJobs(), never by asserting a type out of Stats().
	activeJobs atomic.Int64

	// Cycle management - prevents concurrent compaction cycles.
	//
	// claimMu makes taking the claim and publishing its id one step (#1153).
	// Without it there is a window between the winner's CompareAndSwap and
	// its cycleID.Add in which another caller reads the PREVIOUS, finished
	// cycle's id -- and the trigger endpoint reports that id to an operator,
	// who has no way to tell it apart from the cycle that is actually
	// running. Held only around the claim and by the id accessors, never
	// across cycle work or any I/O.
	//
	// It closes that window only for callers that take it. Stats() still
	// reads cycleRunning and the id as two independent loads, so
	// /api/v1/compaction/stats can pair cycle_running true with the previous
	// cycle's id for an instant. Narrow, pre-existing, and not worth
	// serialising a stats read behind the claim.
	claimMu      sync.Mutex
	cycleRunning atomic.Bool

	// stopping is set by BeginShutdown (#1887), under claimMu so no claim is
	// taken after it: cycles stop at their next boundary, and ClaimCycle
	// refuses. cycleKill cancels every cycle's context (KillCycles), the last
	// resort at shutdown's deadline; cycleKillCtx is what runClaimed folds
	// into each cycle's context.
	stopping     atomic.Bool
	cycleKillCtx context.Context
	cycleKill    context.CancelFunc

	// bootID tells this process's cycle ids from another's (#1884): ids come
	// from cycleID, which restarts at 1 with every process, so the same id can
	// name two cycles across a restart, or on two nodes. Made once, here.
	bootID  string
	cycleID atomic.Int64
	// cycleReleased is closed by the next claim release, and made when someone
	// first waits for it (cycleReleaseSignal). Guarded by claimMu.
	cycleReleased chan struct{}

	// Metrics
	totalJobsCompleted   int
	totalJobsFailed      int
	totalJobsInterrupted int
	totalFilesCompacted  int
	totalBytesSaved      int64
	totalManifestsRecov  int // Number of manifests recovered

	// Callback invoked after a successful compaction job (in parent process).
	// Used to invalidate DuckDB and query caches after files are deleted.
	onCompactionComplete func()

	// onMeasurementCompacted, when set, is told a measurement whose files a
	// compaction just replaced: the inputs are deleted and the output is in
	// place (main.go: the Iceberg scheduler's RequestReconcile, #1722).
	// Guarded by mu, like onCompactionComplete.
	onMeasurementCompacted func(database, measurement string)

	// syncEligibility, when set, restricts compaction inputs to files the
	// edge sync ledger reports delivered (issue #610): compacting an
	// undelivered raw would destroy the only copy of rows the hub never
	// received. nil means unrestricted (edge sync absent or the operator
	// opted out via edge_sync.spoke.defer_compaction_until_synced=false).
	// Guarded by mu, like onCompactionComplete.
	syncEligibility func(ctx context.Context, paths []string) (map[string]bool, error)

	// namespaceExpander, when set, returns the top-level segments this node
	// holds as an edge-sync HUB (the registered spoke IDs). The cycle
	// replaces each matching top-level directory with {spoke}/{child}
	// pseudo-databases so received data compacts like any other (#619);
	// candidates from pseudo-databases are SyncExempt. nil means no
	// expansion. Guarded by mu.
	namespaceExpander func(ctx context.Context) (map[string]struct{}, error)

	// onConsumedInputs, when set, receives the storage keys of the SOURCE
	// files each successful compaction actually consumed and deleted —
	// j.compactedFiles across IPC, or manifest.InputFiles on the recovery
	// path. The edge-sync hub marks the matching receipts compacted so the
	// sync protocol keeps answering "present" for content that now lives
	// inside an output (#619 / the #611 gate). FALLIBLE: a non-nil error
	// means the marks did not all commit, and the caller must KEEP the
	// retained crash-recovery manifest so recovery re-fires them — deleting
	// it anyway would silently lose the marks (deep-review B1). Guarded by mu.
	onConsumedInputs func(inputs []string) error

	// onConsumedInto, when set, runs right after onConsumedInputs succeeded,
	// with the job's single output: where the inputs' content now lives.
	// Edge sync records it on the receipts (#1683) so a hub can later prove
	// it still holds a compacted spoke file. Same retry rules as
	// onConsumedInputs: an error keeps the manifest for a re-fire.
	onConsumedInto func(inputs []string, output string) error

	// onCompactedOutput, when set, receives the storage key of every
	// compacted output the parent learns about — from a subprocess result
	// AND from manifest crash-recovery — so the edge sync ledger can mark
	// it as already-delivered content that must never sync (issue #610).
	onCompactedOutput func(storageKey string)
	// isPending reports a file this node flushed that the cluster manifest
	// has not confirmed yet (#1212). Compacting one races its registration:
	// the drain can register a source after compaction dropped it, leaving an
	// entry for a file about to be deleted. Such files wait a cycle.
	isPending func(path string) bool
	// isOwned reports a file a re-home job in flight owns (SetOwnedFilter).
	isOwned func(path string) bool

	// Staged commit (#1207 d2a2a), guarded by mu: stagedMode reports whether
	// a job launched now is staged (the cluster's compaction commit is on
	// and storage is local); inputLookup describes a candidate as the
	// cluster manifest lists it; locallyStaged reports an input of a job this
	// node staged and the cluster has not seen yet.
	stagedMode func() bool
	// retired: the DELETE journal's files (storage.ReadRetired),
	// read at most every retiredTTL (filterRewriteLeftovers).
	retiredMu     sync.Mutex
	retired       map[string]bool
	retiredAt     time.Time
	inputLookup   InputLookup
	locallyStaged func(path string) bool
	// stagedBacklog: the watcher's count of local staged manifests
	// (SetStagedBacklog, #2011); stagedBacklogLogged paces its log line.
	stagedBacklog       func() int
	stagedWaiting       func() int
	stagedDeadDropped   func() int
	stagedBacklogLogged atomic.Int64

	// outputRetractor un-registers a legacy job's output from the cluster
	// before crash recovery removes it (#1811); CompletionWatcher.RetractOutput.
	// Guarded by mu.
	outputRetractor func(ctx context.Context, jobID, outputPath string) error

	// Nil in production. Deterministic cycle tests may inject a batch
	// runner without starting an external compaction subprocess.
	compactBatchForTest func(context.Context, Candidate) error
	// attemptForTest replaces one compactPartition attempt inside
	// compactFilesAdaptively (the splitter's ladder).
	attemptForTest func(context.Context, Candidate) error

	// pauseGate, when set, reports whether compaction is paused cluster-wide
	// (#1087); main.go wires it to the cluster coordinator. Consulted at
	// cycle start, before every worker launch and between the batches of a
	// partition. nil (OSS, no cluster) means never paused. Lock-free so the
	// hot loop and Stats (which holds mu) can both read it.
	pauseGate atomic.Pointer[func() bool]

	lastCycle CycleRecord

	// cycleHistory retains the newest CycleHistoryLimit outcomes so a cycle id
	// can be looked up after the fact (#1162). In memory only, like
	// jobHistory: this package has no persistence, so the window dies with the
	// process. Append-only and monotonic in CycleID, which is what lets the
	// finalizer update the newest entry in place and the lookup treat the first
	// and last entries as the retained range.
	cycleHistory []CycleRecord

	logger zerolog.Logger
	mu     sync.Mutex
}

// SetPauseGate wires the cluster-wide compaction pause (#1087). The gate is
// read before every batch, so it must be cheap: the coordinator's is one FSM
// read and a clock comparison.
func (m *Manager) SetPauseGate(gate func() bool) {
	if gate == nil {
		m.pauseGate.Store(nil)
		return
	}
	m.pauseGate.Store(&gate)
}

// Paused reports whether compaction is paused cluster-wide. False when no
// gate is wired (OSS, standalone, a cluster without a Raft manifest).
func (m *Manager) Paused() bool {
	gate := m.pauseGate.Load()
	return gate != nil && (*gate)()
}

// ManagerConfig holds configuration for creating a compaction manager
type ManagerConfig struct {
	StorageBackend storage.Backend
	LockManager    *LockManager
	MinAgeHours    int
	MinFiles       int
	// MaxFilesPerBatch bounds files per compaction job. Out-of-range values
	// (including 0 from an unset field) are clamped by NewManager — see
	// clampFilesPerBatch.
	MaxFilesPerBatch int
	MaxConcurrent    int
	CycleTimeout     time.Duration // Zero selects the backward-compatible 30m default
	// ExcludeDatabases is compaction.exclude_databases: databases that
	// scheduled (unscoped) cycles skip during candidate discovery.
	// Database-scoped cycles bypass it. Normalized by NewManager.
	ExcludeDatabases []string
	TempDirectory    string // Temp directory for compaction files
	// MergeMisfiledInputs turns off the check that an input's rows belong to
	// the partition it sits in (compaction.refuse_misfiled_inputs = false):
	// such a file is then merged with its neighbours, as before #1825.
	MergeMisfiledInputs bool
	MemoryLimit         string              // DuckDB memory limit for EACH subprocess (e.g., "8GB")
	Threads             int                 // DuckDB thread count for EACH subprocess (0 = DuckDB decides: the container CPU quota, or all cores when unlimited)
	CompletionDir       string              // Phase 4: local-disk completion-manifest dir (empty = OSS mode)
	SortKeysConfig      map[string][]string // Per-measurement sort keys from ingest config
	DefaultSortKeys     []string            // Default sort keys from ingest config
	Tiers               []Tier
	Logger              zerolog.Logger
}

// NewManager creates a new compaction manager
func NewManager(cfg *ManagerConfig) *Manager {
	// Set defaults
	if cfg.MinAgeHours == 0 {
		cfg.MinAgeHours = 1
	}
	if cfg.MinFiles == 0 {
		cfg.MinFiles = 10
	}
	if cfg.MaxConcurrent == 0 {
		cfg.MaxConcurrent = 2
	}
	if cfg.CycleTimeout <= 0 {
		cfg.CycleTimeout = 30 * time.Minute
	}
	// Clamp the batch size once here rather than per-partition, so an
	// out-of-range configured value produces exactly one warning at startup.
	// SplitCandidateIntoBatches clamps again defensively.
	maxFilesPerBatch, batchSizeAdjusted := clampFilesPerBatch(cfg.MaxFilesPerBatch)
	if cfg.TempDirectory == "" {
		cfg.TempDirectory = "./data/compaction"
	}

	// Set default sort keys if not provided
	sortKeysConfig := cfg.SortKeysConfig
	if sortKeysConfig == nil {
		sortKeysConfig = make(map[string][]string)
	}

	defaultSortKeys := cfg.DefaultSortKeys
	if defaultSortKeys == nil {
		defaultSortKeys = []string{"time"} // Default to time-only sorting
	}

	logger := cfg.Logger.With().Str("component", "compaction-manager").Logger()

	excludeList := normalizeExcludeDatabases(cfg.ExcludeDatabases)
	excludeSet := make(map[string]struct{}, len(excludeList))
	for _, db := range excludeList {
		excludeSet[db] = struct{}{}
	}

	killCtx, kill := context.WithCancel(context.Background())
	m := &Manager{
		cycleKillCtx:     killCtx,
		cycleKill:        kill,
		bootID:           newBootID(),
		OpenJobs:         NewOpenJobs(cfg.StorageBackend),
		StorageBackend:   cfg.StorageBackend,
		LockManager:      cfg.LockManager,
		ManifestManager:  NewManifestManager(cfg.StorageBackend, logger),
		MinAgeHours:      cfg.MinAgeHours,
		MinFiles:         cfg.MinFiles,
		MaxFilesPerBatch: maxFilesPerBatch,
		MaxConcurrent:    cfg.MaxConcurrent,
		CycleTimeout:     cfg.CycleTimeout,
		TempDirectory:    cfg.TempDirectory,
		MemoryLimit:      cfg.MemoryLimit,
		Threads:          cfg.Threads,
		CompletionDir:    cfg.CompletionDir,
		SortKeysConfig:   sortKeysConfig,
		DefaultSortKeys:  defaultSortKeys,
		Tiers:            cfg.Tiers,
		excludeDatabases: excludeSet,
		excludeList:      excludeList,
		jobHistory:       make([]map[string]interface{}, 0),
		logger:           logger,
	}
	m.tooWide = newTooWideMemo(cfg.TempDirectory, logger)
	m.mergeMisfiledInputs = cfg.MergeMisfiledInputs
	if !m.mergeMisfiledInputs {
		// With the check off the list is neither read nor used: files
		// remembered earlier are compacted like any other, and the file on
		// disk is left for a later start with the check on.
		m.misfiled = newMisfiledMemo(cfg.TempDirectory, logger)
		for _, tier := range m.Tiers {
			if ex, ok := tier.(interface{ SetExclude(func(string) bool) }); ok {
				name := tier.GetTierName()
				ex.SetExclude(func(path string) bool { return m.misfiled.has(name, path) })
			}
		}
	}
	metrics.Get().SetCompactionFilesMisfiled(int64(m.misfiled.files()))
	m.settled = newSettledMemo()
	metrics.Get().SetCompactionPartitionsTooWide(int64(m.tooWide.memoized(m.TooWideSettings())))

	if len(excludeList) > 0 {
		m.logger.Info().
			Strs("exclude_databases", excludeList).
			Msg("Compaction exclusion list active: scheduled cycles skip these databases; database-scoped manual triggers bypass the list")
		for _, db := range excludeList {
			if excludeEntryCanNeverMatch(db) {
				m.logger.Warn().
					Str("entry", db).
					Msg("compaction.exclude_databases entry can never match a discovered database; check for a typo")
			}
		}
	}

	if batchSizeAdjusted {
		m.logger.Warn().
			Int("configured", cfg.MaxFilesPerBatch).
			Int("effective", maxFilesPerBatch).
			Int("min", MinFilesPerBatch).
			Int("max", MaxAllowedFilesPerBatch).
			Msg("compaction.max_files_per_batch out of range; using adjusted value")
	}

	// Log tier information
	if len(m.Tiers) > 0 {
		var enabledTiers []string
		for _, tier := range m.Tiers {
			if tier.IsEnabled() {
				enabledTiers = append(enabledTiers, tier.GetTierName())
			}
		}
		m.logger.Info().
			Strs("tiers", enabledTiers).
			Str("subprocess_memory_limit", m.MemoryLimit).
			Int("subprocess_threads", m.Threads).
			Int("max_concurrent", m.MaxConcurrent).
			Msg("Compaction manager initialized with tiers")
	} else {
		m.logger.Info().
			Str("subprocess_memory_limit", m.MemoryLimit).
			Int("subprocess_threads", m.Threads).
			Int("max_concurrent", m.MaxConcurrent).
			Msg("Compaction manager initialized (no tiers)")
	}

	// Logged once, so cycle log lines (which carry only cycle_id) from
	// before and after a restart can be told apart (#1884).
	m.logger.Info().Str("boot_id", m.bootID).Msg("Compaction manager ready: cycle ids are counted from 1 in this process")
	return m
}

// jobAttribution says which cycle dispatched a job and how deep in the
// adaptive splitter the attempt sits.
//
// AttemptDepth matters because job records count ATTEMPTS, not batches: a
// batch that fails at 30 files and then succeeds as 15+15 writes three
// records for the same partition path, identical in every other field, and the
// depth is the only thing that tells them apart.
//
// Do NOT read depth-0 failures as the batch failures. recordFailure and
// failed.Add fire together, and only when compactFilesAdaptively returns an
// error -- so a batch that fails at depth 0 and is then RESCUED by splitting
// returns nil, counts as succeeded, and contributes no failed partition, while
// still leaving a depth-0 success=false record in job history. Depth-0
// failures therefore exceed failed_batches whenever the splitter rescues
// anything.
//
// The invariant that does hold exactly, and the one to reconcile against:
//
//	sum(FailedPartitions values) == Failed    (when not truncated)
type jobAttribution struct {
	CycleID      int64
	AttemptDepth int
}

// copyCounts copies a partition->count map so a retained one never escapes
// the lock. One helper rather than three hand-rolled loops, so the "never hand
// out the retained map" invariant is one line to audit.
func copyCounts(in map[string]int) map[string]int {
	if in == nil {
		return nil
	}
	out := make(map[string]int, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

// attributeJobToCycle stamps a job record with the cycle that dispatched it.
//
// A zero cycle id is omitted entirely rather than recorded as 0: ids start at
// 1, so a zero would read as a real cycle. Zero means the job ran outside any
// cycle, which no caller does today -- CompactPartition is exported, and this
// guard is here so a future direct caller cannot misattribute its jobs.
//
// Extracted rather than inlined at the one call site because that call site is
// inside compactPartition, which runs a real compaction subprocess and cannot
// be reached from a unit test. Inlined, the guard was unverifiable: a mutation
// recording cycle_id unconditionally passed the whole suite, because the test
// fixture seeded history through its own helper and never ran this code.
func attributeJobToCycle(job map[string]interface{}, attr jobAttribution) {
	if attr.CycleID > 0 {
		job["cycle_id"] = attr.CycleID
	}
	job["attempt_depth"] = attr.AttemptDepth
}

// JobHistoryLimit bounds the retained per-job compaction records. Exported so
// the API can clamp its limit parameter to it.
const JobHistoryLimit = 100

// appendJobHistory keeps the newest JobHistoryLimit job-stat maps. When
// trimming is required, copy the retained map references into fresh slice
// storage so the current history does not keep an older backing array that may
// retain evicted pointer-containing entries. The maps themselves are
// intentionally shared.
func appendJobHistory(history []map[string]interface{}, jobStats map[string]interface{}) []map[string]interface{} {
	history = append(history, jobStats)
	if len(history) <= JobHistoryLimit {
		return history
	}

	retained := make([]map[string]interface{}, JobHistoryLimit)
	copy(retained, history[len(history)-JobHistoryLimit:])
	return retained
}

// appendCycleHistory keeps the newest CycleHistoryLimit cycle outcomes. Same
// trim-from-the-front shape as appendJobHistory, so the newest entry stays
// last -- the invariant the in-place finalizer update relies on.
func appendCycleHistory(history []CycleRecord, outcome CycleRecord) []CycleRecord {
	history = append(history, outcome)
	if len(history) <= CycleHistoryLimit {
		return history
	}

	retained := make([]CycleRecord, CycleHistoryLimit)
	copy(retained, history[len(history)-CycleHistoryLimit:])
	return retained
}

// SetOnCompactionComplete sets the callback invoked after each successful compaction job.
// This is used to invalidate DuckDB and query caches in the parent process after
// the compaction subprocess deletes old parquet files.
// Safe to call concurrently with running compaction jobs (the setter takes
// m.mu): main.go wires this callback after the schedulers have already
// started, so a job may complete concurrently (#351).
func (m *Manager) SetOnCompactionComplete(fn func()) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.onCompactionComplete = fn
}

// SetOnMeasurementCompacted sets what is told, with the measurement, once a
// compaction's inputs are deleted and its output is in place: a legacy job
// whose subprocess reported its sources deleted, or a staged job the cluster
// finished (MeasurementCompacted, from the completion watcher). Safe to call
// while jobs run, like SetOnCompactionComplete.
func (m *Manager) SetOnMeasurementCompacted(fn func(database, measurement string)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.onMeasurementCompacted = fn
}

// MeasurementCompacted tells the SetOnMeasurementCompacted observer that a
// compaction replaced files in database/measurement. The completion watcher
// calls it for staged jobs.
func (m *Manager) MeasurementCompacted(database, measurement string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	fn := m.onMeasurementCompacted
	m.mu.Unlock()
	if fn != nil {
		fn(database, measurement)
	}
}

// SetSyncEligibility installs the edge sync delivery gate (issue #610).
// A fail-closed placeholder may be installed at construction time and
// swapped for the ledger-backed hook once the spoke ledger exists — a
// scheduler tick during slow startup must never run unfiltered.
func (m *Manager) SetSyncEligibility(fn func(ctx context.Context, paths []string) (map[string]bool, error)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.syncEligibility = fn
}

// SetOnCompactedOutput installs the compacted-output observer (issue #610),
// covering both delivery paths: subprocess results (CompactPartition) and
// manifest crash-recovery (notifyCompactedOutput is handed to
// RecoverOrphanedManifests per call, copied under mu there).
func (m *Manager) SetOnCompactedOutput(fn func(storageKey string)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.onCompactedOutput = fn
}

// SetPendingFilter keeps files still pending cluster registration out of
// compaction candidates (#1212). Safe to call concurrently with a cycle.
func (m *Manager) SetPendingFilter(fn func(path string) bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.isPending = fn
}

// SetOwnedFilter keeps files a re-home job in flight owns out of compaction
// (#1825): the file being moved, which a job with
// compaction.refuse_misfiled_inputs off would merge, and the files its rows
// are moved into, which are not all in place yet. Safe to call concurrently
// with a cycle.
func (m *Manager) SetOwnedFilter(fn func(path string) bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.isOwned = fn
}

// anyOwned reports whether a re-home job in flight owns one of files.
func (m *Manager) anyOwned(files []string) bool {
	m.mu.Lock()
	isOwned := m.isOwned
	m.mu.Unlock()
	if isOwned == nil {
		return false
	}
	for _, f := range files {
		if isOwned(f) {
			return true
		}
	}
	return false
}

// dropPending removes objects still pending cluster registration, and
// objects a re-home job in flight owns.
func (m *Manager) dropPending(objects []string) []string {
	m.mu.Lock()
	isPending, isOwned := m.isPending, m.isOwned
	m.mu.Unlock()
	if isPending == nil && isOwned == nil {
		return objects
	}
	kept := objects[:0:0]
	for _, o := range objects {
		if (isPending != nil && isPending(o)) || (isOwned != nil && isOwned(o)) {
			continue
		}
		kept = append(kept, o)
	}
	return kept
}

// filterRewriteLeftovers drops every member of a rewrite family
// (storage.RewriteFamily) with more than one member in the candidate: a row
// DELETE rewrote the file and its old copy is still in storage, and
// compacting them together would put the surviving rows in the output twice,
// for good. They wait until the DELETE side removes the old copy. A staged
// job compacts only files the cluster manifest lists, which never holds
// both, so it is left alone. minFilesFor is re-checked on the rest.
func (m *Manager) filterRewriteLeftovers(candidate Candidate, tier Tier) (Candidate, bool) {
	m.mu.Lock()
	mode := m.stagedMode
	m.mu.Unlock()
	if mode != nil && mode() {
		return candidate, true
	}
	families := storage.RewriteFamilies(candidate.Files)
	retired := m.retiredFiles()
	kept := make([]string, 0, len(candidate.Files))
	for _, f := range candidate.Files {
		// A file the DELETE journal names stays out even alone: its
		// replacement may be gone (rewritten again, deleted whole) while the
		// journal still waits to remove it.
		if _, ok := families[storage.RewriteFamily(f)]; !ok && !retired[f] {
			kept = append(kept, f)
		}
	}
	if len(kept) == len(candidate.Files) {
		return candidate, true
	}
	m.logger.Warn().
		Str("partition", candidate.PartitionPath).
		Str("tier", candidate.Tier).
		Int("files", len(candidate.Files)-len(kept)).
		Msg("Files a DELETE rewrote whose old copy is still in storage are not compacted until it is removed; queries read their rows twice meanwhile")
	if len(kept) < minFilesFor(candidate, tier) {
		return candidate, false
	}
	candidate.Files = kept
	candidate.FileCount = len(kept)
	return candidate, true
}

// filterPending drops candidate files still pending cluster registration and
// re-applies minFilesFor to what remains (#1212). Compacting a pending
// file races its registration: the drain can register a source after
// compaction dropped it from the manifest, leaving an entry for a file about
// to be deleted.
// retiredTTL bounds how stale filterRewriteLeftovers' view of the DELETE
// journal may be.
const retiredTTL = 30 * time.Second

// retiredFiles returns the files the DELETE journal names, read
// at most every retiredTTL. A journal that cannot be read gives the last
// view (none at first): the family rule still applies.
func (m *Manager) retiredFiles() map[string]bool {
	if m.StorageBackend == nil {
		return nil
	}
	m.retiredMu.Lock()
	defer m.retiredMu.Unlock()
	if time.Since(m.retiredAt) < retiredTTL {
		return m.retired
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if r, err := storage.ReadRetired(ctx, m.StorageBackend); err == nil {
		m.retired = r
	} else {
		m.logger.Warn().Err(err).Msg("Could not read the DELETE journal; files it names may be compacted this cycle")
	}
	m.retiredAt = time.Now()
	return m.retired
}

func (m *Manager) filterPending(candidate Candidate, tier Tier) (Candidate, bool) {
	kept := m.dropPending(candidate.Files)
	if len(kept) == len(candidate.Files) {
		return candidate, true
	}
	m.logger.Info().
		Str("partition", candidate.PartitionPath).
		Str("tier", candidate.Tier).
		Int("pending", len(candidate.Files)-len(kept)).
		Msg("Files pending cluster registration, or owned by a re-home job in flight, wait for the next compaction cycle")
	if len(kept) < minFilesFor(candidate, tier) {
		return candidate, false
	}
	candidate.Files = kept
	candidate.FileCount = len(kept)
	return candidate, true
}

// filterSyncEligibility drops candidate files the edge sync ledger has not
// confirmed delivered, re-applying minFilesFor (the tier's MinFiles, or 1
// for a settled day, #1774) to what remains. Returns false when the partition should be deferred this cycle.
// A hook error defers the whole candidate: the fail-safe direction is to
// compact nothing rather than risk consuming undelivered rows.
func (m *Manager) filterSyncEligibility(ctx context.Context, candidate Candidate, tier Tier) (Candidate, bool) {
	filtered, eligible, _ := m.filterSyncEligibilityWithError(ctx, candidate, tier)
	return filtered, eligible
}

func (m *Manager) filterSyncEligibilityWithError(ctx context.Context, candidate Candidate, tier Tier) (Candidate, bool, error) {
	if candidate.SyncExempt {
		// Expander-produced spoke-namespace candidates: received data is
		// never owed upstream (the node's own sync discovery excludes these
		// namespaces for exactly that reason), so the delivery gate does not
		// apply — without this bypass a dual-role node would defer every
		// received partition forever (#619 review F2).
		return candidate, true, nil
	}
	m.mu.Lock()
	fn := m.syncEligibility
	m.mu.Unlock()
	if fn == nil {
		return candidate, true, nil
	}

	eligible, err := fn(ctx, candidate.Files)
	if err != nil {
		if ctx.Err() == nil {
			m.logger.Warn().Err(err).
				Str("partition", candidate.PartitionPath).
				Msg("Sync eligibility lookup failed; deferring this partition (fail-safe)")
		}
		return candidate, false, err
	}

	kept := make([]string, 0, len(candidate.Files))
	for _, f := range candidate.Files {
		if eligible[f] {
			kept = append(kept, f)
		}
	}
	deferred := len(candidate.Files) - len(kept)
	if deferred > 0 {
		m.logger.Info().
			Str("partition", candidate.PartitionPath).
			Str("tier", candidate.Tier).
			Int("deferred", deferred).
			Int("eligible", len(kept)).
			Msg("Edge sync deferral: files await delivery before compaction")
	}
	if len(kept) < minFilesFor(candidate, tier) {
		return candidate, false, nil
	}
	candidate.Files = kept
	candidate.FileCount = len(kept)
	return candidate, true, nil
}

// SetNamespaceExpander installs the hub's spoke-namespace expansion (#619).
func (m *Manager) SetNamespaceExpander(fn func(ctx context.Context) (map[string]struct{}, error)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.namespaceExpander = fn
}

// SetOnConsumedInputs installs the consumed-inputs observer (#619).
func (m *Manager) SetOnConsumedInputs(fn func(inputs []string) error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.onConsumedInputs = fn
}

// SetOnConsumedInto installs the output-aware consumed-inputs observer (#1683).
func (m *Manager) SetOnConsumedInto(fn func(inputs []string, output string) error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.onConsumedInto = fn
}

// notifyConsumedInto invokes the output-aware observer, if any.
func (m *Manager) notifyConsumedInto(inputs []string, output string) error {
	if len(inputs) == 0 || output == "" {
		return nil
	}
	m.mu.Lock()
	fn := m.onConsumedInto
	m.mu.Unlock()
	if fn == nil {
		return nil
	}
	return fn(inputs, output)
}

// notifyConsumedInputs invokes the consumed-inputs observer, if any. A
// returned error means the receipt marks did not all commit.
func (m *Manager) notifyConsumedInputs(inputs []string) error {
	if len(inputs) == 0 {
		return nil
	}
	m.mu.Lock()
	fn := m.onConsumedInputs
	m.mu.Unlock()
	if fn == nil {
		return nil
	}
	return fn(inputs)
}

// expandNamespaces replaces registered spoke namespaces in a database list
// with {spoke}/{child} pseudo-databases (#619). A bare spoke directory
// yields no candidates on its own (its children are databases, not
// partition years), so it is dropped once expanded. Expander errors are
// fail-safe: spoke top-level dirs are SKIPPED for this cycle (never
// compacted unexpanded) and everything else proceeds.
func (m *Manager) expandNamespaces(ctx context.Context, databases []string) []string {
	out, _ := m.expandNamespacesChecked(ctx, databases)
	return out
}

// expandNamespacesChecked is expandNamespaces, also reporting whether every
// spoke namespace was listed (a skipped one is no discovery error, but the
// cycle did not see its partitions).
func (m *Manager) expandNamespacesChecked(ctx context.Context, databases []string) ([]string, bool) {
	m.mu.Lock()
	fn := m.namespaceExpander
	m.mu.Unlock()
	if fn == nil {
		return databases, true
	}

	spokes, err := fn(ctx)
	if err != nil {
		m.logger.Warn().Err(err).
			Msg("Spoke-namespace lookup failed; skipping received namespaces this cycle (fail-safe)")
		return databases, false
	}
	if len(spokes) == 0 {
		return databases, true
	}
	complete := true

	out := make([]string, 0, len(databases))
	for _, db := range databases {
		if _, isSpoke := spokes[db]; !isSpoke {
			out = append(out, db)
			continue
		}
		children, err := m.listMeasurements(ctx, db)
		if err != nil {
			m.logger.Warn().Err(err).Str("spoke", db).
				Msg("Could not list a spoke namespace; skipping it this cycle")
			complete = false
			continue
		}
		for _, child := range children {
			out = append(out, db+"/"+child)
		}
	}
	return out, complete
}

// normalizeExcludeDatabases canonicalizes compaction.exclude_databases:
// entries are whitespace-trimmed, de-duplicated, and empties dropped.
// Nothing else is rewritten — matching is exact and case-sensitive, with no
// prefixes, globs, or separator splitting, so an entry can never bleed onto
// a sibling database ("wh" must not match "wh-other"; see the #534 class),
// and a spoke namespace whose ID legally contains a comma or dot is
// excluded verbatim rather than silently split into fragments that exclude
// unrelated databases. Environment overrides need no splitting here either:
// viper delivers ARC_COMPACTION_EXCLUDE_DATABASES="a b" as separate
// whitespace-separated entries already; a name the environment form cannot
// express belongs in the arc.toml array.
func normalizeExcludeDatabases(entries []string) []string {
	var out []string
	seen := make(map[string]struct{})
	for _, entry := range entries {
		name := strings.TrimSpace(entry)
		if name == "" {
			continue
		}
		if _, dup := seen[name]; dup {
			continue
		}
		seen[name] = struct{}{}
		out = append(out, name)
	}
	return out
}

// excludeEntryCanNeverMatch reports whether an exclusion entry can never
// equal a database name that candidate discovery produces: listDatabases
// skips reserved root directories (leading "_" or ".") and compaction's
// scratch root; discovered names carry no path escapes or control
// characters; and slashes appear only in the exactly-one-slash
// "spoke/child" form that expandNamespaces builds — so a leading or
// trailing slash ("staging/") or two-plus slashes is always a typo, never
// a match. Warning on these catches configuration mistakes without ever
// rejecting a legal spoke namespace, whose IDs may contain dots, commas,
// or leading digits (validateSpokeID is a blocklist, not a database-name
// allowlist).
func excludeEntryCanNeverMatch(name string) bool {
	if storage.IsReservedRootDir(name) || name == "compaction" {
		return true
	}
	if strings.Contains(name, "\\") || strings.Contains(name, "..") {
		return true
	}
	if strings.HasPrefix(name, "/") || strings.HasSuffix(name, "/") ||
		strings.Count(name, "/") >= 2 {
		return true
	}
	for _, r := range name {
		if r < 0x20 || r == 0x7f {
			return true
		}
	}
	return false
}

// filterExcludedDatabases drops databases named in
// compaction.exclude_databases. Callers apply it to unscoped discovery only
// — an operator explicitly scoping a cycle to one database bypasses the
// list — and apply it on both sides of namespace expansion, so an excluded
// spoke parent ("spoke1") never has its children listed, and a single
// received pseudo-database ("spoke1/telemetry") can be excluded on its own.
// Manifest recovery is deliberately NOT filtered: exclusion gates new
// candidate discovery, never the completion of work a previous cycle
// already started.
func (m *Manager) filterExcludedDatabases(databases []string) []string {
	if len(m.excludeDatabases) == 0 {
		return databases
	}
	out := make([]string, 0, len(databases))
	var skipped []string
	for _, db := range databases {
		if _, excluded := m.excludeDatabases[db]; excluded {
			skipped = append(skipped, db)
			continue
		}
		out = append(out, db)
	}
	if len(skipped) > 0 {
		m.logger.Debug().
			Strs("excluded", skipped).
			Msg("Skipping databases excluded from compaction")
	}
	return out
}

// ExcludedDatabases returns the normalized compaction.exclude_databases
// list, for operator-facing surfaces (trigger responses, stats). The
// returned slice is a copy; the configuration itself is immutable after
// construction.
func (m *Manager) ExcludedDatabases() []string {
	if len(m.excludeList) == 0 {
		return nil
	}
	return append([]string(nil), m.excludeList...)
}

// sanitizeDBForName replaces slashes with dots so the database portion of
// a job ID is one path segment. Job IDs also name temporary directories and
// completion-manifest files; validateJobID rejects path separators.
//
// This is NOT a unique database encoding. Spoke IDs may contain dots, so
// "rocket.01/telemetry" and "rocket/01.telemetry" both become
// "rocket.01.telemetry". Never use this token alone as a database identity.
// Manager-generated job IDs also include the folded partition path, which
// differs for this example. The original database name is not changed.
func sanitizeDBForName(database string) string {
	return strings.ReplaceAll(database, "/", ".")
}

// cleanupSubprocessTempDir removes the exact working directory owned by a
// subprocess. The JobID validation prevents an empty or path-like ID from
// resolving to the temp-directory base or escaping it.
func cleanupSubprocessTempDir(tempDirectory, jobID string) error {
	if tempDirectory == "" {
		return errors.New("cannot cleanup subprocess temp directory with an empty base directory")
	}
	if err := validateJobID(jobID); err != nil {
		return fmt.Errorf("cannot cleanup subprocess temp directory: %w", err)
	}
	return os.RemoveAll(jobTempDir(tempDirectory, jobID))
}

// notifyCompactedOutput invokes the compacted-output observer, if any.
func (m *Manager) notifyCompactedOutput(storageKey string) {
	if storageKey == "" {
		return
	}
	m.mu.Lock()
	fn := m.onCompactedOutput
	m.mu.Unlock()
	if fn != nil {
		fn(storageKey)
	}
}

// recoverOrphanedManifests wires cluster completion updates into storage recovery.
func (m *Manager) recoverOrphanedManifests(ctx context.Context, scope recoveryScope) (int, error) {
	hooks := recoveryHooks{stop: m.shutdownStop}
	if m.CompletionDir != "" {
		hooks.beforeInputDelete = m.writeRecoveredOutputWrittenManifest
		hooks.afterInputDelete = m.writeRecoveredSourcesDeletedManifest
	}
	hooks.consumedInto = m.notifyConsumedInto
	// Copied under the lock: main.go wires it after the schedulers start,
	// and clears it again if the cluster coordinator then fails to start.
	// Nil when this node has no completion watcher (OSS, or a node that
	// fell back to standalone): there is no cluster manifest to keep in
	// step, and recovery deletes as it always did.
	m.mu.Lock()
	retract := m.outputRetractor
	m.mu.Unlock()
	if retract != nil {
		hooks.beforeOutputGone = func(ctx context.Context, manifest *Manifest) error {
			return retract(ctx, manifest.JobID, manifest.OutputPath)
		}
	}
	return m.ManifestManager.recoverOrphanedManifestsWithHooks(ctx, scope, m.notifyCompactedOutput, m.notifyConsumedInputs, hooks)
}

// FindCandidates finds partitions that are candidates for compaction across all databases
func (m *Manager) FindCandidates(ctx context.Context) ([]Candidate, error) {
	var candidates []Candidate

	m.logger.Info().Msg("Scanning for compaction candidates")

	tiers := enabledTiers(m.Tiers)
	if len(tiers) == 0 {
		m.logger.Info().Int("candidates", 0).Msg("Found compaction candidates")
		return nil, nil
	}

	// Discover all databases. Namespace expansion here too, so the
	// candidates listing endpoint previews the same partitions a cycle
	// would actually process (#619 review F4).
	databases, err := m.listDatabases(ctx)
	if err != nil {
		return nil, err
	}
	// The exclusion list applies here exactly as in a scheduled cycle, on
	// both sides of the expansion, so this endpoint keeps previewing what
	// a cycle would actually process (#619 review F4).
	databases = m.filterExcludedDatabases(databases)
	databases = m.expandNamespaces(ctx, databases)
	databases = m.filterExcludedDatabases(databases)

	m.logger.Info().Strs("databases", databases).Msg("Discovered databases for compaction")

	// Process each database
	for _, database := range databases {
		// List all measurements in this database
		measurements, err := m.listMeasurements(ctx, database)
		if err != nil {
			m.logger.Error().Err(err).Str("database", database).Msg("Failed to list measurements")
			continue
		}

		// Find candidates for each measurement across all tiers. Nothing
		// changes the store between tiers here, so one listing serves them
		// all (#316).
		for _, meas := range measurements {
			objects, err := m.StorageBackend.List(ctx, measurementPrefix(database, meas))
			if err != nil {
				m.logger.Error().Err(err).
					Str("database", database).
					Str("measurement", meas).
					Msg("Failed to list measurement objects")
				continue
			}
			objects = m.dropPending(objects)
			for _, tier := range tiers {
				candidates = append(candidates, tier.FindCandidatesFromListing(database, meas, objects)...)
			}
		}
	}

	m.logger.Info().Int("candidates", len(candidates)).Msg("Found compaction candidates")
	return candidates, nil
}

// CompactPartition compacts a single partition using subprocess isolation.
// Running compaction in a subprocess ensures that DuckDB's jemalloc memory
// is fully released when the subprocess exits, preventing memory retention.
//
// Jobs recorded through this exported entry carry no cycle_id: it compacts one
// partition on its own, outside any cycle. The cycle path goes through
// compactPartition instead, which attributes the record.
//
// The signature is deliberately unchanged. jobAttribution is unexported, so
// adding it here would have made this method uncallable from outside the
// package -- and it already has an external caller in
// cmd/arc/license_compaction_subprocess_test.go.
func (m *Manager) CompactPartition(ctx context.Context, candidate Candidate) error {
	return m.compactPartition(ctx, candidate, jobAttribution{})
}

// subprocessJob builds the job a compaction subprocess runs for candidate.
func (m *Manager) subprocessJob(candidate Candidate, jobID string) *SubprocessJobConfig {
	config := &SubprocessJobConfig{
		Database:         candidate.Database,
		Measurement:      candidate.Measurement,
		PartitionPath:    candidate.PartitionPath,
		Files:            candidate.Files,
		Tier:             candidate.Tier,
		BatchNumber:      candidate.BatchNumber,
		TempDirectory:    m.TempDirectory,
		MemoryLimit:      m.MemoryLimit,
		Threads:          m.Threads,
		SortKeys:         m.GetSortKeys(candidate.Measurement),
		SortKeysExplicit: m.hasMeasurementSortKeys(candidate.Measurement),
		StorageType:      m.StorageBackend.Type(),
		StorageConfig:    m.StorageBackend.ConfigJSON(),
		// Phase 4: cluster-mode fields. CompletionDir is empty in OSS
		// (cmd/arc sets it only in cluster mode, completionDirFor), so the
		// subprocess's clusterMode() returns false and no completion
		// manifest is written.
		JobID:         jobID,
		CompletionDir: m.CompletionDir,
		PartitionTime: candidate.PartitionTime,
		// A job checks that its inputs belong to the partition (#1825).
		CheckInputWindow: !m.mergeMisfiledInputs,
	}
	// When the hub observes consumed inputs (#619), the subprocess leaves
	// the crash-recovery manifest in place and THIS process deletes it after
	// receipt marking commits — the manifest-before-storage discipline
	// applied to bookkeeping: a crash in the window re-fires the marks via
	// recovery instead of silently losing them.
	m.mu.Lock()
	config.ParentFinalizesManifest = m.onConsumedInputs != nil
	m.mu.Unlock()

	// The storage credentials travel in the job itself, over stdin (#1104).
	config.Credentials = subprocessCredentials(m.StorageBackend)
	return config
}

// compactPartition is CompactPartition with job attribution. attr says which
// cycle dispatched the work and how deep in the adaptive splitter the attempt
// sits. A zero CycleID means "outside any cycle": the history entry then
// carries no cycle_id at all, rather than a zero that would read as a real
// cycle (ids start at 1).
func (m *Manager) compactPartition(ctx context.Context, candidate Candidate, attr jobAttribution) error {
	lockKey := filepath.Join(candidate.Database, candidate.PartitionPath)

	// Try to acquire lock
	if !m.LockManager.AcquireLock(lockKey) {
		m.logger.Info().Str("partition", lockKey).Msg("Partition already locked, skipping")
		return nil
	}
	defer m.LockManager.ReleaseLock(lockKey)

	// In flight from here, not from function entry: the lock-skip return above
	// does no work and is excluded from totalJobs* for the same reason. The
	// window deliberately covers the post-subprocess bookkeeping (receipt
	// marking, manifest delete, cache invalidation) -- the attempt is not
	// finished until those are. Both edges are pinned by tests that observe
	// the count from inside this function; nothing outside it can see them.
	//
	// Deferred so the count cannot leak past a return. It would also survive a
	// panic, though nothing recovers one here: compaction runs in goroutines
	// with no recover, so a panic takes the process down regardless.
	m.activeJobs.Add(1)
	defer m.activeJobs.Add(-1)

	// Build subprocess config. JobID is generated here (not inside NewJob)
	// so the parent and subprocess agree on the completion-manifest filename.
	//
	// BatchNumber is included because sibling batches of one partition differ
	// in nothing else: same database, same partition path, and a wall-clock
	// nanosecond that is not guaranteed distinct (macOS returns a coarse
	// clock). A JobID collision would make two batches share a
	// completion-manifest filename (completion.go writes {JobID}.json), so one
	// batch's manifest would overwrite the other's and its output would never
	// be registered in the Raft manifest. Batches run sequentially today, which
	// makes this remote — BatchNumber makes it impossible.
	//
	// This assumes the candidate came from SplitCandidateIntoBatches, which
	// always sets a 1-based BatchNumber (1 of 1 for an unsplit partition).
	// Today that holds: the only caller is compactFilesAdaptively, which is
	// only ever reached from runCycleInternal via the split. A candidate
	// constructed directly would carry BatchNumber 0 and yield a "_b0" suffix
	// — still unique against real batches, but a signal the invariant was
	// bypassed.
	jobID := fmt.Sprintf("%s_%s_%d_b%d",
		sanitizeDBForName(candidate.Database),
		strings.ReplaceAll(candidate.PartitionPath, "/", "_"),
		time.Now().UnixNano(),
		candidate.BatchNumber,
	)
	jobID = boundJobID(jobID)
	var stagedInputs map[string]StagedInput
	if m.stagedBacklogFull() {
		return nil
	}
	if staged, files, inputs := m.stagedCandidate(ctx, candidate); staged {
		// One file is enough only for a settled day's hour-level file (#1774).
		if len(files) < MinFilesPerBatch && !singleFileJob(candidate, files) {
			m.logger.Info().Str("partition", lockKey).Int("eligible", len(files)).
				Msg("Too few files the cluster manifest lists unchanged; the partition waits for the next compaction cycle")
			return nil
		}
		candidate.Files, candidate.FileCount, stagedInputs = files, len(files), inputs
	}
	config := m.subprocessJob(candidate, jobID)
	config.Staged, config.Inputs = stagedInputs != nil, stagedInputs
	if config.Staged {
		// A staged job writes no crash-recovery manifest: the watcher marks
		// the receipts at its commit.
		config.ParentFinalizesManifest = false
	}
	// A legacy job writes its output into the partition before deleting its
	// inputs: register it before the output can exist, so queries read one
	// side only (OpenJobs). A staged job's output waits under its staged
	// key until the cluster commits it.
	var activeOutput string
	if !config.Staged {
		config.OutputName = CompactionOutputName(candidate.Measurement, candidate.Tier, candidate.BatchNumber, time.Now())
		activeOutput = m.registerOpenJob(candidate, jobID, config.OutputName)
	}
	// A re-home job that began between this candidate's filters and here
	// owns one of its files (#1825). Each side registers, then looks for
	// the other: the re-home job, right after it takes ownership, refuses
	// while a compaction is open on the measurement, and this job gives up
	// now that it is. One of the two always sees the other.
	if m.anyOwned(candidate.Files) {
		if activeOutput != "" {
			m.OpenJobs.finish(activeOutput, true)
		}
		m.logger.Info().
			Str("partition", candidate.PartitionPath).
			Str("tier", candidate.Tier).
			Msg("Not compacting: a re-home job began on one of the partition's files; the next cycle takes the rest")
		return nil
	}

	// Run compaction in subprocess for memory isolation
	result, err := runJobInSubprocess(ctx, config, m.logger)

	// The subprocess writes and deletes crash-recovery manifests through its
	// OWN ManifestManager, so this process's remembered set of manifest-held
	// files knows nothing of them. A job that could not delete its inputs
	// leaves its manifest behind precisely so those inputs stay out of
	// compaction; the daily tier later in this same cycle (which groups the
	// day's hour files, under a different partition lock) and a cycle that
	// starts right after this one would both filter against the stale set and
	// compact the kept output together with the inputs it replaces. Forget
	// the set whenever a subprocess has returned, whatever its result.
	if m.ManifestManager != nil {
		m.ManifestManager.invalidateCache()
	}

	// Always clean up temp directories for this partition after subprocess completes.
	// The subprocess has its own defer cleanup, but if it crashes or gets OOM-killed,
	// the defer never runs. This ensures cleanup happens from the parent process.
	// The parent already generated config.JobID, so remove only that exact
	// job-owned directory and never infer identity from partition names.
	if removeErr := cleanupSubprocessTempDir(config.TempDirectory, config.JobID); removeErr != nil {
		m.logger.Debug().Err(removeErr).
			Str("dir", jobTempDir(config.TempDirectory, config.JobID)).
			Msg("Failed to cleanup subprocess temp directory")
	} else {
		m.logger.Debug().
			Str("dir", jobTempDir(config.TempDirectory, config.JobID)).
			Msg("Cleaned up subprocess temp directory")
	}

	// Update metrics. Cache invalidation is gated on FilesCompacted > 0, not
	// just success: a zero-file completion (all files already compacted, or a
	// no-time-column skip) changed nothing on storage, and dropping the parquet
	// metadata + query caches for it would cost every in-flight query a cold
	// re-read — every cycle, for a partition that skips every cycle.
	jobSucceeded := err == nil && result != nil && result.Success
	// Interrupted: the parent's context ended the attempt. Either the child
	// was killed for it, or it got the same stop signal itself (a service
	// manager stopping the whole process group) and reported a failure.
	jobInterrupted := !jobSucceeded && ctx.Err() != nil
	shouldInvalidateCache := jobSucceeded && result.FilesCompacted > 0
	// A settled day's job that ran, whatever its outcome short of the cycle's
	// own cancellation, is not run again while its files stay the same
	// (#1774). Recorded here, where a job ran, not by the caller: a lock
	// already held or a staged filter that left too few files returns nil
	// without running one, and that day must be tried again next cycle. On
	// success the files are gone, so the entry never matches again.
	//
	// Not a job that refused its inputs as misfiled: it compacted nothing, the
	// files it refused are remembered below, and the day's next candidate is
	// the rest of these same files, which the entry would match.
	refused := result != nil && len(result.MisfiledInputs) > 0
	remembered := false
	if refused {
		// Before the staged path returns, below: a staged job refuses too.
		remembered = m.rememberMisfiled(candidate, result.MisfiledInputs)
		m.refusedJobs.Store(refusedJobKey(candidate.Tier, candidate.PartitionPath), struct{}{})
	}
	// A refusal the list had no room for is recorded like any job that ran:
	// the day's next candidate would be these same files, refused again.
	if candidate.Settled && !jobInterrupted && (!refused || !remembered) {
		m.settled.record(candidate.Tier, candidate.PartitionPath, candidate.Files)
	}

	// The job ran in the subprocess, whose metrics registry nothing scrapes:
	// its outcome, and the storage I/O it did, are counted here (#1343).
	countJobOutcome(result, jobSucceeded, jobInterrupted)
	m.dropDeadCompletionRecord(ctx, candidate, config)

	m.mu.Lock()
	if jobSucceeded {
		m.totalJobsCompleted++
		m.totalFilesCompacted += result.FilesCompacted
		m.totalBytesSaved += (result.BytesBefore - result.BytesAfter)
	} else if jobInterrupted {
		m.totalJobsInterrupted++
	} else {
		m.totalJobsFailed++
	}

	// Build job stats for history
	jobStats := map[string]interface{}{
		"database":       candidate.Database,
		"measurement":    candidate.Measurement,
		"partition_path": candidate.PartitionPath,
		"tier":           candidate.Tier,
	}
	attributeJobToCycle(jobStats, attr)

	if result != nil {
		jobStats["files_compacted"] = result.FilesCompacted
		jobStats["bytes_before"] = result.BytesBefore
		jobStats["bytes_after"] = result.BytesAfter
		jobStats["success"] = result.Success
		if result.BytesBefore > 0 {
			jobStats["compression_ratio"] = 1 - float64(result.BytesAfter)/float64(result.BytesBefore)
		}
		if result.Error != "" {
			jobStats["error"] = result.Error
		}
		if len(result.MisfiledInputs) > 0 {
			jobStats["misfiled_inputs"] = len(result.MisfiledInputs)
		}
	}
	if err != nil {
		jobStats["error"] = err.Error()
		jobStats["success"] = false
	}

	// Add to history while holding m.mu so Stats sees a consistent history.
	m.jobHistory = appendJobHistory(m.jobHistory, jobStats)
	// Copy the callback while still holding the lock — main.go wires it via
	// SetOnCompactionComplete after the schedulers have started (#351).
	onComplete := m.onCompactionComplete
	m.mu.Unlock()

	// Invalidate caches outside the lock — the callback performs IO (DuckDB Exec)
	// and should not block stat reads or other concurrent compaction goroutines.
	// The subprocess deleted old parquet files from storage, but cache_httpfs
	// and Arc's file-list caches still name them. (DuckDB's Parquet metadata
	// cache keeps their footers until memory_limit evicts them; nothing frees
	// it, #1372.)
	// Edge sync compacted-output observer (issue #610): record the output
	// in the sync ledger before anything can discover it as a new file.
	// A staged job's output is not in place and its inputs are not consumed
	// until the cluster commits it: the watcher runs these then (FinishStaged).
	if config.Staged {
		if jobSucceeded {
			m.logger.Debug().Str("job_id", config.JobID).Msg("Compaction output staged; observers run at its commit")
		}
		return attemptError(ctx, err, result, jobInterrupted)
	}
	if jobSucceeded && result != nil {
		m.notifyCompactedOutput(result.OutputFile)
	}

	// Consumed-inputs observer (#619): mark edge-sync receipts for the
	// sources this job deleted, THEN finalize the retained crash-recovery
	// manifest — and ONLY if every mark committed. The surviving manifest is
	// what makes the marks durable: recovery re-fires them idempotently, so
	// on a mark failure (or a failed delete) the manifest must stay put
	// (deep-review B1).
	if jobSucceeded && result != nil {
		markErr := m.notifyConsumedInputs(result.CompactedInputs)
		if markErr == nil {
			markErr = m.notifyConsumedInto(result.CompactedInputs, result.OutputFile)
		}
		if result.ManifestPath != "" && m.ManifestManager != nil {
			if markErr != nil {
				m.logger.Warn().Err(markErr).Str("manifest", result.ManifestPath).
					Msg("Receipt marking incomplete; keeping the compaction manifest so recovery re-fires the marks")
			} else if err := m.ManifestManager.DeleteManifest(ctx, result.ManifestPath); err != nil {
				m.logger.Warn().Err(err).Str("manifest", result.ManifestPath).
					Msg("Could not finalize the compaction manifest; recovery re-fires the marks and retries the delete")
			}
		}
	}

	if shouldInvalidateCache && onComplete != nil {
		onComplete()
	}
	// After the caches are dropped: a query planned from here reads the
	// partition as it now is.
	if activeOutput != "" {
		m.OpenJobs.finish(activeOutput, jobOver(result))
	}
	// The output is in place: an export that still names the inputs should
	// catch up now, not at its next timed pass (#1722). That holds whether
	// or not every input was deleted. After a delete that failed part-way,
	// the job stays open (OpenJobs, its manifest) and the export publishes
	// the output in place of all its inputs, the deleted ones included.
	if jobSucceeded && result.OutputFile != "" {
		m.MeasurementCompacted(candidate.Database, candidate.Measurement)
	}

	// Return error if subprocess failed
	return attemptError(ctx, err, result, jobInterrupted)
}

// attemptError is what compactPartition returns for an attempt. An
// interrupted one always wraps ctx's error, even when the subprocess
// reported its own failure after receiving the same stop signal: the cycle
// tells an interrupted batch from a failed one by errors.Is(err,
// ctx.Err()) and must agree with how the attempt was counted (#1343), and
// must not split a batch the shutdown cut short.
func attemptError(ctx context.Context, err error, result *SubprocessJobResult, interrupted bool) error {
	if err == nil && result != nil && !result.Success {
		err = errors.New(result.Error)
	}
	if interrupted && err != nil && !errors.Is(err, ctx.Err()) {
		return fmt.Errorf("%v: %w", err, ctx.Err())
	}
	if interrupted && err == nil {
		return ctx.Err()
	}
	return err
}

// compactFilesAdaptively attempts compaction with adaptive batch sizing.
// If compaction fails with a recoverable error (segfault, OOM), it splits the batch
// in half and retries each half recursively. This allows large compactions to succeed
// by automatically finding a batch size that fits in memory.
//
// Parameters:
//   - ctx: context for cancellation
//   - candidate: the original candidate (used for metadata)
//   - files: the current subset of files to compact
//   - depth: recursion depth (0 = original batch, 1+ = split retries)
//   - stderr: stderr output from last failed attempt (for error classification)
//
// The algorithm:
//  1. Try to compact all files in the batch
//  2. If it fails with a recoverable error and batch size > minBatchSize:
//     - Split files in half
//     - Recursively compact each half
//  3. If batch size <= minBatchSize and still failing, give up
func (m *Manager) compactFilesAdaptively(ctx context.Context, candidate Candidate, files []string, depth int, stderr string, cycleID int64) error {
	// Maximum split depth. Each level halves the batch, so the ladder starts at
	// whatever compaction.max_files_per_batch produced and bottoms out at
	// MinFilesPerBatch — e.g. at the default 30: 30 → 15 → 7 → 3 → stop.
	// A larger configured batch size does not get proportionally more retries,
	// which is part of why MaxAllowedFilesPerBatch caps it.
	const maxDepth = 4
	// Don't split below MinFilesPerBatch files. This is the same floor
	// SplitCandidateIntoBatches clamps to, so a configured batch size can never
	// land below it and fail here on the first attempt.
	const minBatchSize = MinFilesPerBatch

	// Check context cancellation
	if ctx.Err() != nil {
		return ctx.Err()
	}

	// Safety check: too deep or too few files
	if depth > maxDepth {
		return fmt.Errorf("compaction failed: exceeded max retry depth %d", maxDepth)
	}
	// A settled day's one hour-level file compacts alone (#1774); a split
	// never yields one file (it needs 2*minBatchSize), so this is only ever
	// the candidate as discovered and filtered.
	if len(files) < minBatchSize && !singleFileJob(candidate, files) {
		return fmt.Errorf("compaction failed: batch size %d below minimum %d", len(files), minBatchSize)
	}

	// Create candidate for this batch
	batchCandidate := candidate
	batchCandidate.Files = files

	// Log retry attempts
	if depth > 0 {
		m.logger.Info().
			Int("depth", depth).
			Int("file_count", len(files)).
			Str("partition", candidate.PartitionPath).
			Msg("Retrying compaction with reduced batch size")
	}

	// Attempt compaction
	attemptStart := time.Now()
	var err error
	if m.attemptForTest != nil {
		err = m.attemptForTest(ctx, batchCandidate)
	} else {
		err = m.compactPartition(ctx, batchCandidate, jobAttribution{CycleID: cycleID, AttemptDepth: depth})
	}
	if err == nil {
		// Success!
		if depth > 0 {
			m.logger.Info().
				Int("depth", depth).
				Int("file_count", len(files)).
				Str("partition", candidate.PartitionPath).
				Msg("Compaction succeeded after batch size reduction")
		}
		return nil
	}

	// Cancellation is not a recoverable resource failure. Preserve the
	// cause without logging a failed batch or allocating split retries. An
	// attempt the cycle deadline cut off after it had nine tenths of the
	// budget is marked for the too-wide memo (too_wide.go): a partition that
	// spills instead of failing never reaches the smallest batch. One that
	// started late in the cycle had no fair chance and is not marked.
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		if ran := time.Since(attemptStart); errors.Is(err, context.DeadlineExceeded) && m.CycleTimeout > 0 && ran >= m.CycleTimeout*9/10 {
			return &errSlowAttempt{ran: ran, err: err}
		}
		return err
	}

	// Extract stderr from error message for classification
	// Error format from RunJobInSubprocess: "subprocess failed: %w (stderr: %s)"
	errStderr := stderr
	if errStr := err.Error(); strings.Contains(errStr, "(stderr:") {
		parts := strings.SplitN(errStr, "(stderr:", 2)
		if len(parts) > 1 {
			errStderr = strings.TrimSuffix(strings.TrimSpace(parts[1]), ")")
		}
	}

	// Classify the error
	recoverable, reason := ClassifySubprocessError(err, errStderr)

	if !recoverable {
		m.logger.Error().
			Err(err).
			Str("reason", reason).
			Str("partition", candidate.PartitionPath).
			Msg("Compaction failed with non-recoverable error")
		return err
	}

	// Check if we can split further. A half below minBatchSize is refused
	// unattempted, so a batch under twice the minimum, or one at the deepest
	// level, is as small as the splitter gets: its failure is the partition's
	// (too_wide.go).
	if len(files) < 2*minBatchSize || depth >= maxDepth {
		m.logger.Error().
			Err(err).
			Str("reason", reason).
			Int("batch_size", len(files)).
			Int("depth", depth).
			Str("partition", candidate.PartitionPath).
			Msg("Compaction failed at the smallest batch the splitter can make, cannot split further")
		return &errUnsplittable{reason: reason, err: err}
	}

	// Split batch in half and try each half (copy to independent backing arrays)
	mid := len(files) / 2
	firstHalf := make([]string, mid)
	copy(firstHalf, files[:mid])
	secondHalf := make([]string, len(files)-mid)
	copy(secondHalf, files[mid:])

	m.logger.Warn().
		Int("depth", depth).
		Int("original_size", len(files)).
		Int("first_half", len(firstHalf)).
		Int("second_half", len(secondHalf)).
		Str("reason", reason).
		Str("partition", candidate.PartitionPath).
		Msg("Splitting batch after recoverable failure")

	if m.stopping.Load() {
		return ErrCompactionStopping
	}

	// Try first half
	if err := m.compactFilesAdaptively(ctx, candidate, firstHalf, depth+1, errStderr, cycleID); err != nil {
		return fmt.Errorf("first half failed: %w", err)
	}

	// Shutdown stops a split between its halves (#1887); the first half's
	// output is committed, the second half's inputs stay for a later cycle.
	if m.stopping.Load() {
		return ErrCompactionStopping
	}

	// Try second half
	if err := m.compactFilesAdaptively(ctx, candidate, secondHalf, depth+1, errStderr, cycleID); err != nil {
		return fmt.Errorf("second half failed: %w", err)
	}

	return nil
}

// CycleClaim is the exclusive right to run one compaction cycle, with the id
// that cycle will report. Taking the claim and learning its id is one step, so
// a caller can answer an operator with the real id before the cycle body
// starts (#1153) -- the trigger endpoint used to answer with
// GetCurrentCycleID()+1, a guess made in the handler, while the id was
// actually assigned later inside the cycle goroutine.
//
// The holder MUST call Release, and must arrange for it before any path that
// can leave the claim behind -- a return OR a recovered panic. An unreleased
// claim leaves cycleRunning true forever, which stops compaction on the node
// until it is restarted. Further Release calls are no-ops.
type CycleClaim struct {
	// ID is the cycle id this claim will run under. Already published, so
	// RunningCycleID returns it the moment ClaimCycle returns.
	ID int64

	m        *Manager
	released atomic.Bool
}

// Release gives up the claim. Idempotent: a second call is a no-op rather
// than clearing cycleRunning under a cycle that claimed it later, which would
// be a worse bug than the one CycleClaim exists to fix.
func (c *CycleClaim) Release() {
	if c == nil || !c.released.CompareAndSwap(false, true) {
		return
	}
	c.m.claimMu.Lock()
	defer c.m.claimMu.Unlock()
	c.m.cycleRunning.Store(false)
	if c.m.cycleReleased != nil {
		close(c.m.cycleReleased)
		c.m.cycleReleased = nil
	}
}

// cycleReleaseSignal returns a channel closed by the next claim release. Take
// it before trying ClaimCycle, so a release right after a refused claim still
// closes the channel in hand.
func (m *Manager) cycleReleaseSignal() <-chan struct{} {
	m.claimMu.Lock()
	defer m.claimMu.Unlock()
	if m.cycleReleased == nil {
		m.cycleReleased = make(chan struct{})
	}
	return m.cycleReleased
}

// ClaimCycle takes the exclusive right to run one cycle and assigns its id.
// Returns ErrCycleAlreadyRunning when a cycle already holds the claim.
//
// Deliberately silent: the caller decides whether a refusal is worth a log
// line. runCycleInternalFiltered keeps its Warn, and the scheduler and the API
// handler log their own refusals, so moving a log in here would double them.
func (m *Manager) ClaimCycle() (*CycleClaim, error) {
	m.claimMu.Lock()
	defer m.claimMu.Unlock()

	if m.stopping.Load() {
		return nil, ErrCompactionStopping
	}
	if !m.cycleRunning.CompareAndSwap(false, true) {
		return nil, ErrCycleAlreadyRunning
	}
	return &CycleClaim{ID: m.cycleID.Add(1), m: m}, nil
}

// BeginShutdown stops compaction at its next boundary (#1887): no new cycle
// is claimed, and a running one stops before its next batch, measurement or
// split half, as for the cluster-wide pause. Batches already running finish.
// Call early in shutdown, so they have the HTTP drain's time to do so.
func (m *Manager) BeginShutdown() {
	m.claimMu.Lock()
	m.stopping.Store(true)
	m.claimMu.Unlock()
}

// Stopping reports whether BeginShutdown was called.
func (m *Manager) Stopping() bool { return m.stopping.Load() }

// KillCycles cancels every running cycle's context: their subprocesses are
// killed (exec.CommandContext). For shutdown's deadline only, after waiting:
// a kill between a job's two commit phases is a crash, which the next start
// recovers from the manifest. Call WaitIdle after it, so the cycle's own
// clean-up runs while storage is still open.
func (m *Manager) KillCycles() {
	if m.cycleKill != nil {
		m.cycleKill()
	}
}

// WaitIdle waits until no cycle holds the claim, or ctx is done; it reports
// whether the claim was free.
func (m *Manager) WaitIdle(ctx context.Context) bool {
	for {
		released := m.cycleReleaseSignal()
		if !m.cycleRunning.Load() {
			return true
		}
		select {
		case <-released:
		case <-ctx.Done():
			return !m.cycleRunning.Load()
		}
	}
}

// halt is why a cycle must stop at a boundary now: shutdown, the cluster
// pause, or nil.
func (m *Manager) halt() error {
	if m.stopping.Load() {
		return ErrCompactionStopping
	}
	if m.Paused() {
		return ErrCompactionPaused
	}
	return nil
}

// shutdownStop is ErrCompactionStopping once BeginShutdown was called. The
// pause does not stop recovery or a split: only shutdown does.
func (m *Manager) shutdownStop() error {
	if m.stopping.Load() {
		return ErrCompactionStopping
	}
	return nil
}

// haltWhy is the end of a log line for halt's error.
func haltWhy(err error) string {
	if errors.Is(err, ErrCompactionStopping) {
		return "the server is shutting down"
	}
	return "compaction is paused cluster-wide"
}

// RunningCycleID is the id of the cycle holding the claim, or of the most
// recent one when none is held. Takes claimMu, so it never observes the
// instant between a claim being taken and its id being assigned -- that is
// the whole point of the mutex, and the reason callers answering an operator
// should prefer this over GetCurrentCycleID.
func (m *Manager) RunningCycleID() int64 {
	m.claimMu.Lock()
	defer m.claimMu.Unlock()
	return m.cycleID.Load()
}

// errInvalidClaim rejects a claim that cannot safely run a cycle. Running on a
// released claim is the dangerous case: cycleRunning is false, so another
// cycle can claim and run concurrently -- exactly the exclusivity CycleClaim
// exists to provide. A claim from another Manager would run this manager's
// cycle under that one's exclusion.
var errInvalidClaim = errors.New("compaction: nil, already-released, or foreign cycle claim")

func (m *Manager) checkClaim(claim *CycleClaim) error {
	if claim == nil || claim.m != m || claim.released.Load() {
		return errInvalidClaim
	}
	return nil
}

// RunClaimedCycleForTiers runs a cycle the caller already claimed, for the
// given tiers across all databases. The caller owns the claim and releases
// it -- including when this returns an error; this never releases it.
func (m *Manager) RunClaimedCycleForTiers(ctx context.Context, claim *CycleClaim, tierNames []string) error {
	if err := m.checkClaim(claim); err != nil {
		return err
	}
	return m.runClaimed(ctx, claim.ID, cycleSourceAPI, nil, tierNames, "")
}

// RunClaimedCycleForDatabase is RunClaimedCycleForTiers scoped to one database.
func (m *Manager) RunClaimedCycleForDatabase(ctx context.Context, claim *CycleClaim, database string, tierNames []string) error {
	if err := m.checkClaim(claim); err != nil {
		return err
	}
	return m.runClaimed(ctx, claim.ID, cycleSourceAPI, []string{database}, tierNames, "")
}

// RunClaimedCycleForMeasurement is RunClaimedCycleForTiers scoped to one
// measurement of one database. Validates before touching the claim, matching
// RunCompactionCycleForMeasurement, which validates before claiming.
func (m *Manager) RunClaimedCycleForMeasurement(ctx context.Context, claim *CycleClaim, database, measurement string, tierNames []string) error {
	if database == "" || measurement == "" {
		return fmt.Errorf("database and measurement are required")
	}
	if err := m.checkClaim(claim); err != nil {
		return err
	}
	return m.runClaimed(ctx, claim.ID, cycleSourceAPI, []string{database}, tierNames, measurement)
}

// RunCompactionCycle runs one compaction cycle for all enabled tiers.
// Returns the cycle ID and an error if the cycle couldn't be started.
// Returns ErrCycleAlreadyRunning if a cycle is already in progress.
func (m *Manager) RunCompactionCycle(ctx context.Context) (int64, error) {
	// Collect all enabled tier names
	var tierNames []string
	for _, tier := range m.Tiers {
		if tier.IsEnabled() {
			tierNames = append(tierNames, tier.GetTierName())
		}
	}
	return m.RunCompactionCycleForTiers(ctx, tierNames)
}

// RunCompactionCycleForTiers runs a complete compaction cycle for specific tiers across all databases.
// tierNames must be non-empty - specify which tiers to run explicitly.
//
// Cycles started through this family are recorded with source "unspecified"
// (#1162). The scheduler passes cycleSourceScheduler to the cycle body directly,
// so labelling this family "scheduler" would mislabel whichever caller is added
// next -- today it has none in production.
func (m *Manager) RunCompactionCycleForTiers(ctx context.Context, tierNames []string) (int64, error) {
	return m.runCycleInternal(ctx, cycleSourceUnspecified, nil, tierNames)
}

// RunCompactionCycleForDatabase runs a compaction cycle for a single database.
// tierNames must be non-empty - specify which tiers to run explicitly.
func (m *Manager) RunCompactionCycleForDatabase(ctx context.Context, database string, tierNames []string) (int64, error) {
	return m.runCycleInternal(ctx, cycleSourceUnspecified, []string{database}, tierNames)
}

// RunCompactionCycleForMeasurement restricts discovery to one measurement.
func (m *Manager) RunCompactionCycleForMeasurement(ctx context.Context, database, measurement string, tierNames []string) (int64, error) {
	if database == "" || measurement == "" {
		return 0, fmt.Errorf("database and measurement are required")
	}
	return m.runCycleInternalFiltered(ctx, cycleSourceUnspecified, []string{database}, tierNames, measurement)
}

// runCycleInternal is the shared implementation for compaction cycles.
// If filterDatabases is non-nil, only those databases are compacted; otherwise all databases are discovered.
func (m *Manager) runCycleInternal(ctx context.Context, source string, filterDatabases []string, tierNames []string) (int64, error) {
	return m.runCycleInternalFiltered(ctx, source, filterDatabases, tierNames, "")
}

// runCycleInternalFiltered claims a cycle and runs it to completion. Every
// caller that wants the whole operation in one call -- the three
// RunCompactionCycleFor* entry points -- goes through here, so their behaviour
// is unchanged by the claim split: same loss Warn, same (0, error) on a lost
// claim, same release-after-the-finalizer ordering.
func (m *Manager) runCycleInternalFiltered(ctx context.Context, source string, filterDatabases []string, tierNames []string, filterMeasurement string) (int64, error) {
	claim, err := m.ClaimCycle()
	if err != nil {
		if errors.Is(err, ErrCompactionStopping) {
			m.logger.Info().Msg("Compaction cycle not started: the server is shutting down")
		} else {
			m.logger.Warn().Msg("Compaction cycle already running, skipping")
		}
		return 0, err
	}
	// Registered before runClaimed is called, and runClaimed's own finalizer
	// (which waits for active workers) completes before it returns -- so the
	// release still happens strictly after the last worker, exactly as the
	// previous defer ordering guaranteed. No worker can outlive the claim.
	defer claim.Release()

	return claim.ID, m.runClaimed(ctx, claim.ID, source, filterDatabases, tierNames, filterMeasurement)
}

// runClaimed is the cycle body. The caller holds the claim and owns its
// release; runErr is named because the finalizer mutates it.
func (m *Manager) runClaimed(ctx context.Context, cycleID int64, source string, filterDatabases []string, tierNames []string, filterMeasurement string) (runErr error) {
	// Shutdown's last resort (KillCycles) cancels this cycle too (#1887).
	if m.cycleKillCtx != nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithCancel(ctx)
		defer cancel()
		defer context.AfterFunc(m.cycleKillCtx, cancel)()
	}
	var active sync.WaitGroup
	progress := &cycleProgress{}
	discovered := &progress.discovered
	started := &progress.started
	succeeded := &progress.succeeded
	failed := &progress.failed
	interrupted := &progress.interrupted
	discoveryErrors := &progress.discoveryErrors
	// pausedSkipped is set by a partition goroutine that stopped between two
	// of its batches because compaction was paused (#1087). The goroutine
	// cannot set runErr, and the dispatch loop may already be waiting at the
	// end of the tier, so it is checked there.
	var pausedSkipped atomic.Bool
	// stoppedSkipped is pausedSkipped for shutdown (#1887).
	var stoppedSkipped atomic.Bool
	// tooWideSeen is every (tier, partition) this cycle discovered, for
	// pruning the too-wide memo after a full-scope cycle.
	tooWideSeen := map[string]bool{}
	tooWideSettings := m.TooWideSettings()
	tooWideTiers := map[string]bool{}

	// The cycle is recorded as "running" before it starts, carrying its scope
	// and a pointer to the live counters (#1162). Recording only at completion
	// would make the endpoint 404 in exactly the window it exists for: the
	// operator triggers, is handed a cycle id, and asks about it immediately.
	// Nothing can return between here and the finalizer below -- only variable
	// declarations sit in between -- so the finalizer always finds this entry.
	startRecord := CycleRecord{
		CycleID:     cycleID,
		Status:      "running",
		Source:      source,
		Databases:   filterDatabases,
		Measurement: filterMeasurement,
		Tiers:       tierNames,
		StartedAt:   time.Now().UTC(),
		progress:    progress,
	}
	m.mu.Lock()
	m.cycleHistory = appendCycleHistory(m.cycleHistory, startRecord.clone())
	m.mu.Unlock()

	// This finalizer also covers every early return. Active workers finish
	// before the cycle is recorded and before cycleRunning is released.
	defer func() {
		active.Wait()

		if cause := ctx.Err(); cause != nil && !errors.Is(runErr, cause) {
			if runErr == nil {
				runErr = cause
			} else {
				runErr = errors.Join(runErr, cause)
			}
		}

		if runErr == nil && (failed.Load() > 0 || discoveryErrors.Load() > 0) {
			runErr = fmt.Errorf(
				"compaction cycle: %d batch failures, %d discovery failures",
				failed.Load(), discoveryErrors.Load(),
			)
		}

		status := "completed"
		switch {
		case errors.Is(ctx.Err(), context.DeadlineExceeded):
			status = "timed_out"
		case errors.Is(ctx.Err(), context.Canceled):
			status = "cancelled"
		case errors.Is(runErr, ErrCompactionPaused):
			status = "paused"
		case errors.Is(runErr, ErrCompactionStopping):
			status = "stopped"
		case runErr != nil:
			status = "failed"
		}

		outcome := CycleRecord{
			CycleID:         cycleID,
			Status:          status,
			Source:          source,
			Databases:       filterDatabases,
			Measurement:     filterMeasurement,
			Tiers:           tierNames,
			StartedAt:       startRecord.StartedAt,
			FinishedAt:      time.Now().UTC(),
			Discovered:      discovered.Load(),
			Started:         started.Load(),
			Succeeded:       succeeded.Load(),
			Failed:          failed.Load(),
			Interrupted:     interrupted.Load(),
			DiscoveryErrors: discoveryErrors.Load(),
			SkippedTooWide:  progress.skippedTooWide.Load(),
		}
		outcome.FailedPartitions, outcome.FailedPartitionsTruncated = progress.snapshotFailedPartitions()
		outcome.Unstarted = outcome.Discovered - outcome.Started
		if runErr != nil {
			outcome.Err = truncateCycleError(runErr.Error())
		}

		m.mu.Lock()
		m.lastCycle = outcome
		// Replace the "running" entry this cycle appended at its start.
		//
		// Searched for by id rather than assumed to be the newest entry. It IS
		// the newest one for every path that goes through ClaimCycle, whose CAS
		// admits one cycle at a time. But RunClaimedCycleFor* is exported and
		// checkClaim does not stop one claim from driving two concurrent
		// runClaimed calls, and under that shape assuming the last index would
		// strand an entry at "running" forever, holding a live progress pointer
		// and serving a duration that grows without bound.
		replaced := false
		for i := len(m.cycleHistory) - 1; i >= 0; i-- {
			if m.cycleHistory[i].CycleID == cycleID && m.cycleHistory[i].FinishedAt.IsZero() {
				m.cycleHistory[i] = outcome.clone()
				replaced = true
				break
			}
		}
		if !replaced {
			m.cycleHistory = appendCycleHistory(m.cycleHistory, outcome.clone())
			m.logger.Warn().
				Int64("cycle_id", cycleID).
				Msg("Compaction cycle history lost its running entry; appended the outcome instead")
		}
		m.mu.Unlock()

		event := m.logger.Info()
		if runErr != nil {
			event = m.logger.Warn()
		}
		event.Err(runErr).
			Int64("cycle_id", cycleID).
			Str("status", status).
			Int64("discovered_batches", outcome.Discovered).
			Int64("started_batches", outcome.Started).
			Int64("succeeded_batches", outcome.Succeeded).
			Int64("failed_batches", outcome.Failed).
			Int64("interrupted_batches", outcome.Interrupted).
			Int64("unstarted_batches", outcome.Unstarted).
			Int64("discovery_errors", outcome.DiscoveryErrors).
			Int64("skipped_too_wide", outcome.SkippedTooWide).
			Msg("Compaction cycle finished")
	}()
	if err := ctx.Err(); err != nil {
		return err
	}
	// The cluster-wide compaction pause (#1087): a cycle that starts while a
	// restore holds it would stop at its first batch boundary anyway, so it
	// does not start. Recorded as a "paused" cycle so Stats shows why.
	if herr := m.halt(); herr != nil {
		m.logger.Info().Int64("cycle_id", cycleID).Msg("Compaction cycle not started: " + haltWhy(herr))
		return herr
	}

	// Require explicit tier names
	if len(tierNames) == 0 {
		m.logger.Debug().Int64("cycle_id", cycleID).Msg("No tiers specified, skipping cycle")
		return nil
	}

	logEvent := m.logger.Info().
		Int64("cycle_id", cycleID).
		Strs("tiers", tierNames)
	if filterDatabases != nil {
		logEvent = logEvent.Strs("databases", filterDatabases)
	}
	logEvent.Msg("Starting compaction cycle")

	// Build tier filter map for quick lookup
	tierFilter := make(map[string]bool)
	for _, name := range tierNames {
		tierFilter[name] = true
	}

	// Determine databases to compact. Namespace expansion applies to BOTH
	// arms: a scheduled cycle expands what listDatabases found, and an
	// operator triggering ?database=<spoke-id> gets that spoke's children
	// expanded the same way (#619 review F4).
	var databases []string
	if filterDatabases != nil {
		databases = filterDatabases
	} else {
		// Pre-discover databases ONCE before processing tiers
		// This avoids redundant storage API calls when multiple tiers are enabled
		var err error
		databases, err = m.listDatabases(ctx)
		if err != nil {
			m.logger.Error().Err(err).Msg("Failed to list databases for compaction cycle")
			return err
		}
		// The exclusion list applies to unscoped discovery only — an
		// explicit filterDatabases scope is operator intent and bypasses
		// it. Filtering here, before expansion, drops excluded real
		// databases and whole spoke namespaces without listing their
		// children; the post-expansion pass below catches individual
		// pseudo-databases ("spoke1/telemetry").
		databases = m.filterExcludedDatabases(databases)
	}

	databases, namespacesComplete := m.expandNamespacesChecked(ctx, databases)
	if filterDatabases == nil {
		databases = m.filterExcludedDatabases(databases)
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	recoveryDatabases := databases
	if filterDatabases == nil {
		recoveryDatabases = nil
	}
	// Run manifest recovery before starting new compactions. This ensures
	// interrupted compactions from previous cycles are completed. Recovery
	// honors the manual database/measurement scope but spans every tier: see
	// recoveryScope for why a tier-scoped recovery is wrong for the
	// single-tier schedulers.
	if m.ManifestManager != nil {
		recovered, err := m.recoverOrphanedManifests(ctx, recoveryScope{Databases: recoveryDatabases, Measurement: filterMeasurement})
		// After recovery deleted what it could: a finished job whose
		// manifest is gone is over.
		m.OpenJobs.pruneFinished(ctx)
		if recovered > 0 {
			m.mu.Lock()
			m.totalManifestsRecov += recovered
			m.mu.Unlock()
			m.logger.Info().Int("recovered", recovered).Msg("Recovered orphaned compaction manifests")
		}
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			// Shutdown stopped recovery between two manifests (#1887).
			if errors.Is(err, ErrCompactionStopping) {
				m.logger.Info().Int64("cycle_id", cycleID).Msg("Manifest recovery stopped between manifests: the server is shutting down; the rest recover in a later cycle")
				return ErrCompactionStopping
			}
			discoveryErrors.Add(1)
			m.logger.Warn().Err(err).Msg("Manifest recovery encountered errors")
		}
	}

	// Build database -> measurements map to avoid repeated lookups
	dbMeasurements := make(map[string][]string)
	for _, database := range databases {
		if err := ctx.Err(); err != nil {
			return err
		}
		// Listing every database of a large store can take a while: shutdown
		// (#1887) and the pause stop it between databases.
		if herr := m.halt(); herr != nil {
			return herr
		}
		if filterMeasurement != "" {
			dbMeasurements[database] = []string{filterMeasurement}
			continue
		}
		measurements, err := m.listMeasurements(ctx, database)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			discoveryErrors.Add(1)
			m.logger.Error().Err(err).
				Str("database", database).
				Msg("Failed to list measurements")
			continue
		}
		dbMeasurements[database] = measurements
	}

	// Process tiers sequentially to maintain hierarchy (hourly -> daily)
	// This ensures lower tiers complete before higher tiers run
	// Listings are deliberately NOT shared across tiers here, unlike in
	// FindCandidates: hourly jobs delete their inputs and write their
	// `_compacted` outputs, and the cycle waits for the whole tier before
	// daily starts, so a listing taken for hourly is stale by the time daily
	// would read it. Each tier lists the measurement itself (#316).
	for _, tier := range m.Tiers {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !tier.IsEnabled() {
			continue
		}

		tierName := tier.GetTierName()

		// Skip tier if not in filter
		if !tierFilter[tierName] {
			m.logger.Debug().
				Int64("cycle_id", cycleID).
				Str("tier", tierName).
				Msg("Skipping tier (not in filter)")
			continue
		}
		m.logger.Info().
			Int64("cycle_id", cycleID).
			Str("tier", tierName).
			Msg("Processing tier")
		tooWideTiers[tierName] = true

		// MEMORY OPTIMIZATION: Process candidates as they're found instead of accumulating all.
		// This prevents unbounded memory growth when there are millions of files.
		// Each measurement's candidates are processed and then eligible for GC.
		sem := make(chan struct{}, m.MaxConcurrent)
		var wg sync.WaitGroup
		var tierCandidateCount int
		tierStartStarted := started.Load()
		tierStartSucceeded := succeeded.Load()
		tierStartFailed := failed.Load()
		tierStartInterrupted := interrupted.Load()

		// processCandidate runs one discovered candidate through the filters
		// and dispatches its batches. A non-nil error ends the cycle; the
		// caller returns it as is (every such path has already waited for the
		// running workers).
		processCandidate := func(candidate Candidate) error {
			if err := ctx.Err(); err != nil {
				wg.Wait()
				return err
			}
			tooWideSeen[tooWideKey(tierName, candidate.PartitionPath)] = true
			// A slash-carrying database is by construction a
			// pseudo-database from the namespace expander — received
			// data the delivery gate must not defer (#619 F2).
			if strings.ContainsRune(candidate.Database, '/') {
				candidate.SyncExempt = true
			}

			// Filter out files that are tracked by manifests (pending compaction)
			filteredCandidate, shouldProcess, manifestErr := m.filterCandidateFilesWithError(ctx, candidate)
			if err := ctx.Err(); err != nil {
				wg.Wait()
				return err
			}
			if manifestErr != nil {
				// The candidate stays excluded. Record genuine manifest
				// failures without counting expired-context errors.
				discoveryErrors.Add(1)
			}
			if !shouldProcess {
				m.logger.Debug().
					Str("partition", candidate.PartitionPath).
					Msg("Skipping candidate: all files are tracked by manifests")
				return nil
			}

			// A file a DELETE rewrote whose old copy is still in
			// storage is not compacted: the output
			// would hold its rows twice.
			filteredCandidate, shouldProcess = m.filterRewriteLeftovers(filteredCandidate, tier)
			if !shouldProcess {
				return nil
			}

			// A file an earlier job found rows of another hour or day in
			// is left alone (misfiled.go); the rest compacts without it.
			filteredCandidate, shouldProcess = m.filterMisfiled(filteredCandidate, tier)
			if !shouldProcess {
				return nil
			}

			// Files still pending cluster registration wait a cycle
			// (#1212); minFilesFor is re-checked on the rest.
			filteredCandidate, shouldProcess = m.filterPending(filteredCandidate, tier)
			if !shouldProcess {
				return nil
			}

			// Edge sync delivery gate (issue #610): drop files the
			// sync ledger has not confirmed delivered and re-check
			// minFilesFor on what remains. Deferring here is
			// the design, not a failure — the partition compacts
			// once its files have synced.
			filteredCandidate, shouldProcess, eligibilityErr := m.filterSyncEligibilityWithError(ctx, filteredCandidate, tier)
			if eligibilityErr != nil && ctx.Err() == nil {
				discoveryErrors.Add(1)
			}
			if err := ctx.Err(); err != nil {
				wg.Wait()
				return err
			}
			if !shouldProcess {
				return nil
			}

			// A partition that failed at the smallest batch is left
			// alone while its files and the job sizing stay the same
			// (too_wide.go): retrying downloads it and fails again.
			if m.tooWide.skip(tier, filteredCandidate.PartitionPath, filteredCandidate.Files, tooWideSettings) {
				progress.skippedTooWide.Add(1)
				metrics.Get().IncCompactionPartitionsSkippedTooWide()
				m.logger.Debug().
					Str("partition", filteredCandidate.PartitionPath).
					Str("tier", tierName).
					Msg("Skipping candidate: remembered as too wide to compact")
				return nil
			}

			// Split large candidates into batches to prevent DuckDB segfaults
			// when processing too many files in a single read_parquet() call
			batches := SplitCandidateIntoBatches(filteredCandidate, m.MaxFilesPerBatch)
			if len(batches) > 1 {
				m.logger.Info().
					Str("partition", filteredCandidate.PartitionPath).
					Int("total_files", len(filteredCandidate.Files)).
					Int("batches", len(batches)).
					Msg("Splitting large candidate into batches")
			}

			tierCandidateCount += len(batches)
			discovered.Add(int64(len(batches)))

			// Capacity acquisition must not outlive the cycle budget.
			select {
			case sem <- struct{}{}:
			case <-ctx.Done():
				wg.Wait()
				return ctx.Err()
			}
			// If both select arms were ready, cancellation still wins
			// before a new worker can be launched.
			if err := ctx.Err(); err != nil {
				<-sem
				wg.Wait()
				return err
			}
			// The cluster-wide compaction pause (#1087): no new worker
			// while a restore holds it. Checked here, with capacity in
			// hand, because the pause lands while this waits behind a
			// running batch. Workers already running finish their
			// current batch (a subprocess is never killed for the
			// pause: a kill between its two commit phases leaves the
			// manifest and storage disagreeing), so the cycle waits for
			// them and ends "paused"; the batch just discovered counts
			// as unstarted. Sub-batch splitting inside
			// compactFilesAdaptively does not see the pause: those are
			// one job's inputs and splitting them is part of running it.
			// Shutdown does stop a split between its halves (#1887).
			if herr := m.halt(); herr != nil {
				<-sem
				m.logger.Info().
					Int64("cycle_id", cycleID).
					Str("tier", tierName).
					Str("partition", candidate.PartitionPath).
					Msg("Compaction cycle stopping at a batch boundary: " + haltWhy(herr))
				wg.Wait()
				return herr
			}
			wg.Add(1)
			active.Add(1)

			// Run all batches for the same partition sequentially within a single goroutine.
			// This prevents race conditions where batch N tries to compact files that were
			// already deleted by batch N-1. Different partitions can still run in parallel.
			go func(partitionBatches []Candidate, partition string, partitionFiles []string) {
				defer wg.Done()
				defer active.Done()
				defer func() { <-sem }() // Release semaphore

				// One strike per partition per cycle: its batches fail
				// for the same reason, and a blip must not count twice.
				// Cleared only when no batch struck: a batch that
				// returned without compacting (the lock was busy, too
				// few staged inputs) is no evidence it fits.
				struck, compacted := false, false
				defer func() {
					if compacted && !struck {
						m.tooWide.clear(tierName, partition)
					}
				}()
				for _, batch := range partitionBatches {
					if ctx.Err() != nil {
						return
					}
					// Between two batches of one partition the pause
					// (#1087) applies too; the remaining batches stay
					// unstarted and the tier end turns this into
					// ErrCompactionPaused.
					if herr := m.halt(); herr != nil {
						if errors.Is(herr, ErrCompactionStopping) {
							stoppedSkipped.Store(true)
						} else {
							pausedSkipped.Store(true)
						}
						return
					}
					// Count a batch only when its execution actually starts.
					started.Add(1)

					var err error
					if m.compactBatchForTest != nil {
						err = m.compactBatchForTest(ctx, batch)
					} else {
						err = m.compactFilesAdaptively(ctx, batch, batch.Files, 0, "", cycleID)
					}

					if err != nil {
						// A split stopped between its halves for shutdown
						// (#1887): not a failure, and no evidence the
						// partition is too wide.
						if errors.Is(err, ErrCompactionStopping) {
							stoppedSkipped.Store(true)
							return
						}
						// Before the interrupted check: errSlowAttempt
						// wraps the cycle's context error.
						if !struck && tooWideReason(err) != "" {
							struck = true
							m.tooWideStrike(tierName, partition, partitionFiles, err)
						}
						if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
							interrupted.Add(1)
							return
						}
						failed.Add(1)
						progress.recordFailure(batch.PartitionPath)
						m.logger.Error().Err(err).
							Str("partition", batch.PartitionPath).
							Str("tier", tierName).
							Int("batch", batch.BatchNumber).
							Int("total_batches", batch.TotalBatches).
							Int64("cycle_id", cycleID).
							Msg("Compaction failed")
						// Continue after genuine failures, preserving existing
						// per-partition batch behavior.
					} else {
						succeeded.Add(1)
						// A job that refused its inputs as misfiled read
						// their times and compacted nothing: no evidence
						// that the partition fits.
						if _, refused := m.refusedJobs.LoadAndDelete(refusedJobKey(tierName, partition)); !refused {
							compacted = true
						}
					}
				}
			}(batches, candidate.PartitionPath, filteredCandidate.Files)
			return nil
		}
		// Settled days (#1774, #1775) run after every regular candidate of the
		// tier, and at most maxSettledCandidatesPerCycle of them, so a backlog
		// of them cannot spend the cycle budget the regular days need.
		var settled []Candidate
		settledOverCap := 0

		for _, database := range databases {
			measurements := dbMeasurements[database]

			for _, meas := range measurements {
				// Check for cancellation between measurements
				select {
				case <-ctx.Done():
					m.logger.Info().
						Int64("cycle_id", cycleID).
						Str("tier", tierName).
						Msg("Tier processing cancelled")
					wg.Wait()
					return ctx.Err()
				default:
				}
				// The cluster-wide compaction pause (#1087) also ends
				// discovery: the node acks the pause only once this cycle
				// has ended, and listing every remaining measurement of a
				// large store first would hold that ack for minutes.
				if herr := m.halt(); herr != nil {
					m.logger.Info().
						Int64("cycle_id", cycleID).
						Str("tier", tierName).
						Str("database", database).
						Msg("Compaction cycle stopping between measurements: " + haltWhy(herr))
					wg.Wait()
					return herr
				}

				candidates, err := tier.FindCandidates(ctx, database, meas)
				if err != nil {
					if ctx.Err() != nil {
						wg.Wait()
						return ctx.Err()
					}
					discoveryErrors.Add(1)
					m.logger.Error().Err(err).
						Str("database", database).
						Str("measurement", meas).
						Str("tier", tierName).
						Msg("Failed to find candidates")
					continue
				}

				// Process this measurement's candidates immediately
				for _, candidate := range candidates {
					if candidate.Settled {
						tooWideSeen[tooWideKey(tierName, candidate.PartitionPath)] = true
						// Before the skip and the collection: a day whose
						// hour-level files are all left alone as misfiled
						// must not take a slot of the cycle's settled days,
						// every cycle.
						if kept, dropped := m.misfiled.without(tierName, candidate.Files); dropped > 0 {
							if len(kept) == 0 {
								continue
							}
							candidate.Files, candidate.FileCount = kept, len(kept)
						}
						if m.settled.skip(candidate.Tier, candidate.PartitionPath, candidate.Files) {
							continue
						}
						if len(settled) < maxSettledCandidatesCollected {
							settled = append(settled, candidate)
						} else {
							settledOverCap++
						}
						continue
					}
					if err := processCandidate(candidate); err != nil {
						return err
					}
				}
				// candidates slice is now eligible for GC after this iteration
			}
		}
		// Only candidates that start a job count toward the cap: one the
		// filters defer, or the too-wide memo skips, does not use a slot.
		dispatchedSettled := 0
		for i, candidate := range settled {
			if dispatchedSettled >= maxSettledCandidatesPerCycle {
				settledOverCap += len(settled) - i
				break
			}
			before := tierCandidateCount
			if err := processCandidate(candidate); err != nil {
				return err
			}
			if tierCandidateCount > before {
				dispatchedSettled++
			}
		}
		if settledOverCap > 0 {
			m.logger.Info().
				Int64("cycle_id", cycleID).
				Str("tier", tierName).
				Int("deferred", settledOverCap).
				Int("limit", maxSettledCandidatesPerCycle).
				Msg("More settled days than one cycle takes; the rest compact in later cycles")
		}

		// Wait for all jobs in this tier to complete before moving to next tier
		wg.Wait()
		if err := ctx.Err(); err != nil {
			return err
		}
		if stoppedSkipped.Load() {
			m.logger.Info().
				Int64("cycle_id", cycleID).
				Str("tier", tierName).
				Msg("Compaction cycle ended at a batch boundary: the server is shutting down")
			return ErrCompactionStopping
		}
		if pausedSkipped.Load() {
			m.logger.Info().
				Int64("cycle_id", cycleID).
				Str("tier", tierName).
				Msg("Compaction cycle ended at a batch boundary: compaction is paused cluster-wide")
			return ErrCompactionPaused
		}

		if tierCandidateCount == 0 {
			m.logger.Info().
				Int64("cycle_id", cycleID).
				Str("tier", tierName).
				Msg("No candidates found for tier")
			continue
		}

		tierStarted := started.Load() - tierStartStarted

		m.logger.Info().
			Int64("cycle_id", cycleID).
			Str("tier", tierName).
			Int("discovered", tierCandidateCount).
			Int64("started", tierStarted).
			Int64("succeeded", succeeded.Load()-tierStartSucceeded).
			Int64("failed", failed.Load()-tierStartFailed).
			Int64("interrupted", interrupted.Load()-tierStartInterrupted).
			Int64("unstarted", int64(tierCandidateCount)-tierStarted).
			Msg("Tier processing complete")
	}

	// A cycle over every database and measurement that discovered without
	// error saw every partition that still has candidates: the memo forgets
	// the others (their files are gone).
	if filterDatabases == nil && filterMeasurement == "" && discoveryErrors.Load() == 0 && namespacesComplete {
		m.tooWide.prune(tooWideTiers, tooWideSeen)
		metrics.Get().SetCompactionPartitionsTooWide(int64(m.tooWide.memoized(m.TooWideSettings())))
	}
	m.pruneMisfiled(ctx)

	// The finalizer records the terminal outcome and complete counters.
	return nil
}

// tooWideStrike records a batch failure that counts toward the too-wide memo.
func (m *Manager) tooWideStrike(tier, partition string, files []string, err error) {
	reason := tooWideReason(err)
	if reason == "" {
		return
	}
	if m.tooWide.strike(tier, partition, files, reason, m.TooWideSettings()) {
		metrics.Get().SetCompactionPartitionsTooWide(int64(m.tooWide.memoized(m.TooWideSettings())))
		m.logger.Warn().
			Str("tier", tier).
			Str("partition", partition).
			Int("files", len(files)).
			Str("reason", reason).
			Str("settings", m.TooWideSettings()).
			Msg("Partition is too wide to compact in a job's memory: it fails at the smallest batch; left uncompacted until its files or the job sizing change (more memory per job: compaction.memory_limit or a lower compaction.max_concurrent). Uncompacted files are not moved to cold storage")
	}
}

// IsCycleRunning returns true if a compaction cycle is currently in progress
func (m *Manager) IsCycleRunning() bool {
	return m.cycleRunning.Load()
}

// GetCurrentCycleID returns the current or most recent cycle ID.
//
// Takes claimMu, so it is identical to RunningCycleID -- kept as the older
// name because callers outside this package may use it, and deliberately NOT
// left as a bare atomic load: a caller that picked this one over
// RunningCycleID would silently reintroduce the window the mutex exists to
// close (#1153).
func (m *Manager) GetCurrentCycleID() int64 {
	return m.RunningCycleID()
}

// listDatabases discovers all databases in storage
func (m *Manager) listDatabases(ctx context.Context) ([]string, error) {
	// MEMORY OPTIMIZATION: Use ListDirectories instead of List to avoid loading all file paths.
	// ListDirectories only reads top-level directory entries, not all files recursively.
	// This reduces memory from O(millions of files) to O(number of databases).
	if dirLister, ok := m.StorageBackend.(storage.DirectoryLister); ok {
		dirs, err := dirLister.ListDirectories(ctx, "")
		if err != nil {
			return nil, err
		}

		// Filter out hidden directories and special directories
		databases := make([]string, 0, len(dirs))
		for _, dir := range dirs {
			// Reserved root directories (_compaction_state, _schema, dot
			// prefixed) are Arc's own state, never databases.
			if dir != "" && !storage.IsReservedRootDir(dir) && dir != "compaction" {
				databases = append(databases, dir)
			}
		}
		return databases, nil
	}

	// Fallback for backends that don't implement DirectoryLister
	objects, err := m.StorageBackend.List(ctx, "")
	if err != nil {
		return nil, err
	}

	// Extract unique database names from paths
	databaseSet := make(map[string]struct{})
	for _, obj := range objects {
		// Path format: database/measurement/year/month/day/hour/file.parquet
		parts := strings.Split(obj, "/")
		if len(parts) >= 2 {
			database := parts[0]
			// Skip hidden directories and special files
			if database != "" && !storage.IsReservedRootDir(database) && database != "compaction" {
				databaseSet[database] = struct{}{}
			}
		}
	}

	// Convert to slice
	databases := make([]string, 0, len(databaseSet))
	for db := range databaseSet {
		databases = append(databases, db)
	}

	return databases, nil
}

// listMeasurements lists all measurements in storage for a given database
func (m *Manager) listMeasurements(ctx context.Context, database string) ([]string, error) {
	// MEMORY OPTIMIZATION: Use ListDirectories instead of List to avoid loading all file paths.
	// ListDirectories only reads directory entries at one level, not all files recursively.
	// This reduces memory from O(files in database) to O(number of measurements).
	if dirLister, ok := m.StorageBackend.(storage.DirectoryLister); ok {
		measurements, err := dirLister.ListDirectories(ctx, database+"/")
		if err != nil {
			return nil, err
		}

		m.logger.Debug().
			Str("database", database).
			Strs("measurements", measurements).
			Msg("Found measurements")

		return measurements, nil
	}

	// Fallback for backends that don't implement DirectoryLister
	prefix := database + "/"
	objects, err := m.StorageBackend.List(ctx, prefix)
	if err != nil {
		return nil, err
	}

	// Extract unique measurement names from paths — PREFIX-RELATIVE, like
	// the tier scanners: parts[1] would be wrong for a slash-carrying
	// pseudo-database ("rocket-01/telemetry"), silently no-oping the whole
	// #619 feature on a non-DirectoryLister backend (review M1).
	measurementSet := make(map[string]struct{})
	for _, obj := range objects {
		rel, ok := strings.CutPrefix(obj, prefix)
		if !ok {
			continue
		}
		if i := strings.IndexByte(rel, '/'); i > 0 {
			measurement := rel[:i]
			if measurement != "" && measurement != "." {
				measurementSet[measurement] = struct{}{}
			}
		}
	}

	// Convert to slice
	measurements := make([]string, 0, len(measurementSet))
	for meas := range measurementSet {
		measurements = append(measurements, meas)
	}

	m.logger.Debug().
		Str("database", database).
		Strs("measurements", measurements).
		Msg("Found measurements")

	return measurements, nil
}

// GetSortKeys returns sort keys for a measurement.
// Checks measurement-specific config first, then falls back to default.
// Always ensures "time" is the last sort key, mirroring the ingest path's
// getSortKeys in arrow_writer.go, so compacted files keep the same time
// ordering within each sort group that ingest established.
func (m *Manager) GetSortKeys(measurement string) []string {
	// Check measurement-specific config
	var keys []string
	if measurementKeys, exists := m.SortKeysConfig[measurement]; exists {
		keys = measurementKeys
	} else {
		keys = m.DefaultSortKeys
	}

	// Always ensure "time" is the last sort key.
	// Skip adding if already present (legacy configs may include it explicitly).
	for _, k := range keys {
		if k == "time" {
			return keys
		}
	}

	// Append "time" - users configure ADDITIONAL sort keys only. Into a new
	// slice: keys is the shared config slice, and appending to it in place
	// would write into its spare capacity from concurrent callers.
	out := make([]string, len(keys), len(keys)+1)
	copy(out, keys)
	return append(out, "time")
}

// hasMeasurementSortKeys reports whether ingest.sort_keys configures this
// measurement, rather than ingest.default_sort_keys applying to it.
func (m *Manager) hasMeasurementSortKeys(measurement string) bool {
	_, ok := m.SortKeysConfig[measurement]
	return ok
}

// filterCandidateFiles removes files that are tracked by manifests from a candidate.
// Returns the filtered candidate and whether it should still be processed.
// filterCandidateFiles preserves the existing two-value helper API.
func (m *Manager) filterCandidateFiles(
	ctx context.Context, candidate Candidate,
) (Candidate, bool) {
	filtered, ok, _ := m.filterCandidateFilesWithError(ctx, candidate)
	return filtered, ok
}

func (m *Manager) filterCandidateFilesWithError(ctx context.Context, candidate Candidate) (Candidate, bool, error) {
	if ctx.Err() != nil {
		return candidate, false, ctx.Err()
	}
	if m.ManifestManager == nil {
		return candidate, len(candidate.Files) > 0, nil
	}

	filesInManifests, err := m.ManifestManager.GetFilesInManifests(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return candidate, false, ctx.Err()
		}
		m.logger.Warn().Err(err).Msg("Failed to get files in manifests, skipping partition to avoid re-compaction")
		return candidate, false, err
	}

	if len(filesInManifests) == 0 {
		return candidate, len(candidate.Files) > 0, nil
	}

	// Filter out files that are in manifests
	filteredFiles := make([]string, 0, len(candidate.Files))
	var skipped int
	for _, f := range candidate.Files {
		if _, inManifest := filesInManifests[f]; inManifest {
			skipped++
			continue
		}
		filteredFiles = append(filteredFiles, f)
	}

	if skipped > 0 {
		m.logger.Debug().
			Str("partition", candidate.PartitionPath).
			Int("skipped", skipped).
			Int("remaining", len(filteredFiles)).
			Msg("Filtered files tracked by manifests")
	}

	candidate.Files = filteredFiles
	candidate.FileCount = len(filteredFiles)

	return candidate, len(filteredFiles) > 0, nil
}

// ActiveJobs returns the number of compaction attempts in flight.
//
// The unit is attempts, matching total_jobs_* and the /history records: a
// batch the adaptive splitter rescues is several attempts inside one batch,
// so this is not a batch count and must not be labelled as one.
//
// Typed on purpose. The same number is in Stats() under "active_jobs" for
// JSON consumers, but reading it from there means asserting a type out of an
// interface{}, and an assertion that guesses wrong yields a silent zero --
// which is exactly how /jobs came to report 0 forever (#1168). Callers that
// need the value use this; the map entry is for marshalling only.
func (m *Manager) ActiveJobs() int64 {
	return m.activeJobs.Load()
}

// Stats returns compaction statistics
func (m *Manager) Stats() map[string]interface{} {
	m.mu.Lock()
	defer m.mu.Unlock()

	// A copy, coerced so JSON consumers always see an array (the nil slice
	// would marshal as null), matching the trigger-response echo surface.
	excluded := m.ExcludedDatabases()
	if excluded == nil {
		excluded = []string{}
	}

	stats := map[string]interface{}{
		"total_jobs_completed":    m.totalJobsCompleted,
		"total_jobs_failed":       m.totalJobsFailed,
		"total_jobs_interrupted":  m.totalJobsInterrupted,
		"total_files_compacted":   m.totalFilesCompacted,
		"total_bytes_saved":       m.totalBytesSaved,
		"total_bytes_saved_mb":    float64(m.totalBytesSaved) / 1024 / 1024,
		"total_manifests_recover": m.totalManifestsRecov,
		"active_jobs":             m.activeJobs.Load(),
		"cycle_running":           m.cycleRunning.Load(),
		"current_cycle_id":        m.cycleID.Load(),
		"boot_id":                 m.bootID,
		"exclude_databases":       excluded,
		"paused":                  m.Paused(),
		"last_cycle": map[string]interface{}{
			"cycle_id":            m.lastCycle.CycleID,
			"status":              m.lastCycle.Status,
			"discovered_batches":  m.lastCycle.Discovered,
			"started_batches":     m.lastCycle.Started,
			"succeeded_batches":   m.lastCycle.Succeeded,
			"failed_batches":      m.lastCycle.Failed,
			"interrupted_batches": m.lastCycle.Interrupted,
			"unstarted_batches":   m.lastCycle.Unstarted,
			"discovery_errors":    m.lastCycle.DiscoveryErrors,
			"skipped_too_wide":    m.lastCycle.SkippedTooWide,
		},
		"partitions_too_wide": m.tooWide.memoized(m.TooWideSettings()),
	}
	// The staged backlog (#2011): staged jobs on this node, and those waiting
	// for a slot in the cluster. Atomic loads in the watcher; no lock there.
	if m.stagedBacklog != nil {
		stats["staged_backlog"] = m.stagedBacklog()
	}
	if m.stagedWaiting != nil {
		stats["staged_waiting_slot"] = m.stagedWaiting()
	}
	if m.stagedDeadDropped != nil {
		stats["staged_dead_dropped"] = m.stagedDeadDropped()
	}

	// Add recent jobs (last 10). Copied into fresh storage rather than handed
	// out as a slice of the live ring: the maps are shared by reference either
	// way, but a caller holding a slice of m.jobHistory's backing array reads
	// it with no lock, which is one in-place mutation away from a real race.
	// The 10 here is the /status and dashboard view; GET /compaction/history
	// serves up to JobHistoryLimit through JobHistory.
	recentJobs := m.jobHistory
	if len(recentJobs) > 10 {
		recentJobs = recentJobs[len(recentJobs)-10:]
	}
	recentCopy := make([]map[string]interface{}, len(recentJobs))
	copy(recentCopy, recentJobs)
	stats["recent_jobs"] = recentCopy

	// Add tier stats
	if len(m.Tiers) > 0 {
		tierStats := make([]map[string]interface{}, len(m.Tiers))
		for i, tier := range m.Tiers {
			tierStats[i] = tier.GetStats()
		}
		stats["tiers"] = tierStats
	}

	return stats
}

// reservedTempSubdirs are subdirectory names under TempDirectory that
// CleanupOrphanedTempDirs must NOT delete. Phase 4 reserves ".completion"
// for the local-disk CompletionManifest handoff: if the pod crashes
// between a successful compaction and the watcher's Raft apply, the
// completion manifest is the ONLY record that ties the compacted output
// to the sources it replaced. Nuking it on restart would leak manifest
// entries in the Raft FSM until operator intervention.
var reservedTempSubdirs = map[string]struct{}{
	".completion": {},
}

// CleanupOrphanedTempDirs removes orphaned temp directories from previous runs.
// This handles cleanup after pod crashes where the defer cleanup didn't run.
// Call this on startup before running compaction cycles.
//
// Phase 4: skips reserved subdirectories (see reservedTempSubdirs). Those are
// managed by their own cleanup paths (e.g. CleanupOrphanedCompletionManifests)
// and must not be treated as stale temp dirs.
func (m *Manager) CleanupOrphanedTempDirs() error {
	entries, err := os.ReadDir(m.TempDirectory)
	if err != nil {
		if os.IsNotExist(err) {
			return nil // Directory doesn't exist yet
		}
		return fmt.Errorf("failed to read temp directory: %w", err)
	}

	var cleaned int
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		if _, reserved := reservedTempSubdirs[entry.Name()]; reserved {
			continue
		}
		path := filepath.Join(m.TempDirectory, entry.Name())
		if err := os.RemoveAll(path); err != nil {
			m.logger.Warn().Err(err).Str("dir", entry.Name()).Msg("Failed to cleanup orphaned temp directory")
		} else {
			m.logger.Info().Str("dir", entry.Name()).Msg("Cleaned up orphaned temp directory")
			cleaned++
		}
	}

	if cleaned > 0 {
		m.logger.Info().Int("count", cleaned).Msg("Orphaned temp directories cleaned")
	}
	return nil
}

// CleanupOrphanedCompletionManifests sweeps the Phase 4 completion-manifest
// directory for entries in state "writing_output" that are older than
// orphanTimeout. These represent compaction subprocesses that started
// writing a manifest but crashed before advancing to output_written — the
// watcher will never pick them up (they're still in the initial state),
// and leaving them on disk would cause confusing "stuck in writing_output"
// log noise on every startup.
//
// Manifests in state output_written or sources_deleted are left alone no
// matter how old they are — those are valid pending work that the watcher
// needs to process, and aging them out would silently drop Raft manifest
// updates the cluster needs.
//
// A zero or negative orphanTimeout means "use 10 minutes" so tests and
// production agree on a safe default unless the operator explicitly tunes it.
//
// Safe to call multiple times. Safe when CompletionDir is empty (no-op).
func (m *Manager) CleanupOrphanedCompletionManifests(orphanTimeout time.Duration) error {
	if m.CompletionDir == "" {
		return nil
	}
	if orphanTimeout <= 0 {
		orphanTimeout = 10 * time.Minute
	}

	paths, err := listPendingCompletionManifests(m.CompletionDir)
	if err != nil {
		return fmt.Errorf("list pending completion manifests: %w", err)
	}

	cutoff := time.Now().Add(-orphanTimeout)
	var swept, kept int
	for _, path := range paths {
		manifest, err := readCompletionManifest(path)
		if err != nil {
			// Unreadable manifests are suspicious but not this function's
			// problem — log and leave them for operator inspection.
			m.logger.Warn().Err(err).Str("path", path).Msg("Unreadable completion manifest during orphan sweep")
			kept++
			continue
		}
		// Only sweep manifests that are BOTH still in writing_output AND
		// stale. Manifests in later states are pending watcher work.
		if manifest.State != CompletionStateWritingOutput {
			kept++
			continue
		}
		if manifest.UpdatedAt.After(cutoff) {
			kept++
			continue
		}
		if err := deleteCompletionManifest(path); err != nil {
			m.logger.Warn().Err(err).Str("path", path).Msg("Failed to delete orphaned completion manifest")
			kept++
			continue
		}
		m.logger.Info().
			Str("job_id", manifest.JobID).
			Time("updated_at", manifest.UpdatedAt).
			Dur("age", time.Since(manifest.UpdatedAt)).
			Msg("Swept orphaned completion manifest (stuck in writing_output)")
		swept++
	}

	if swept > 0 {
		m.logger.Info().
			Int("swept", swept).
			Int("kept", kept).
			Msg("Orphaned completion manifest sweep completed")
	}
	return nil
}

// LockManager manages locks for compaction partitions
type LockManager struct {
	locks map[string]bool
	mu    sync.Mutex
}

// NewLockManager creates a new lock manager
func NewLockManager() *LockManager {
	return &LockManager{
		locks: make(map[string]bool),
	}
}

// AcquireLock attempts to acquire a lock for a partition
func (l *LockManager) AcquireLock(key string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.locks[key] {
		return false // Already locked
	}

	l.locks[key] = true
	return true
}

// ReleaseLock releases a lock for a partition
func (l *LockManager) ReleaseLock(key string) {
	l.mu.Lock()
	defer l.mu.Unlock()

	delete(l.locks, key)
}

// IsLocked checks if a partition is locked
func (l *LockManager) IsLocked(key string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()

	return l.locks[key]
}

// enabledTiers returns the enabled tiers, in order.
func enabledTiers(tiers []Tier) []Tier {
	var out []Tier
	for _, tier := range tiers {
		if tier.IsEnabled() {
			out = append(out, tier)
		}
	}
	return out
}

// truncateCycleError bounds a retained cycle error. The history holds up to
// CycleHistoryLimit entries, so an unbounded error string is an unbounded
// retention cost.
func truncateCycleError(msg string) string {
	const limit = 512
	if len(msg) <= limit {
		return msg
	}
	return msg[:limit] + "... (truncated)"
}

// CycleHistoryPage is a consistent snapshot of the retained cycle history:
// the page, the window it sits in, and which cycle is still open. Assembled
// under one lock acquisition so the fields cannot disagree -- reading them
// through separate accessors allowed a page that listed no running cycle
// beside a RunningCycleID naming one that had just started, and vice versa.
type CycleHistoryPage struct {
	Cycles   []CycleRecord
	Retained int

	// Oldest and Newest are meaningless unless HasRange; callers must not
	// report 0/0 as a range, because ids start at 1.
	Oldest   int64
	Newest   int64
	HasRange bool

	// RunningCycleID is the cycle whose record is still open, if any.
	RunningCycleID int64
	HasRunning     bool
}

// CyclePage returns up to limit retained cycles, newest first, together with
// the window and running-cycle facts that describe them.
func (m *Manager) CyclePage(limit int) CycleHistoryPage {
	m.mu.Lock()
	defer m.mu.Unlock()

	page := CycleHistoryPage{Retained: len(m.cycleHistory)}
	if len(m.cycleHistory) == 0 {
		return page
	}

	page.Oldest = m.cycleHistory[0].CycleID
	page.Newest = m.cycleHistory[len(m.cycleHistory)-1].CycleID
	page.HasRange = true

	if newest := m.cycleHistory[len(m.cycleHistory)-1]; newest.FinishedAt.IsZero() {
		page.RunningCycleID = newest.CycleID
		page.HasRunning = true
	}

	if limit < 1 {
		return page
	}
	if limit > len(m.cycleHistory) {
		limit = len(m.cycleHistory)
	}
	page.Cycles = make([]CycleRecord, 0, limit)
	for i := len(m.cycleHistory) - 1; i >= len(m.cycleHistory)-limit; i-- {
		page.Cycles = append(page.Cycles, m.cycleHistory[i].counters().clone())
	}
	return page
}

// CycleLookup resolves a cycle id and, when nothing is retained for it, the
// window that absence sits in -- both under a single lock acquisition, so the
// range reported in a 404 is the same snapshot that produced the miss.
//
// Deliberately does not consult the claim: that needs claimMu, and nothing in
// this package establishes an m.mu -> claimMu order. The caller checks the
// claim after this returns, holding no lock.
func (m *Manager) CycleLookup(id int64) (rec CycleRecord, found bool, oldest int64, newest int64, hasRange bool) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if len(m.cycleHistory) > 0 {
		oldest = m.cycleHistory[0].CycleID
		newest = m.cycleHistory[len(m.cycleHistory)-1].CycleID
		hasRange = true
	}
	for i := len(m.cycleHistory) - 1; i >= 0; i-- {
		if m.cycleHistory[i].CycleID == id {
			return m.cycleHistory[i].counters().clone(), true, oldest, newest, hasRange
		}
	}
	return CycleRecord{}, false, oldest, newest, hasRange
}

// JobHistoryPage is a consistent view of retained job records: the page, how
// much matched, and -- when filtered to a cycle -- that cycle's authoritative
// counters. Assembled under ONE lock acquisition, following the precedent
// CycleHistoryPage set, so no field can disagree with another. Both rings are
// guarded by the same mutex, so the cross-check costs nothing extra.
type JobHistoryPage struct {
	Jobs    []map[string]interface{}
	Matched int
	// Retained is how many job records exist at all. Matched == Retained means
	// the filter matched everything retained, which for a cycle filter is a
	// warning: earlier records of that cycle may have been evicted.
	Retained int
	RingFull bool
	// Truncated means "there is more than this page shows", and is decided
	// here rather than by the caller because only this layer can be tested
	// against a full ring: nothing outside this package can seed job history,
	// so a handler-side computation was unverifiable -- a mutation dropping
	// the eviction half of it passed the whole suite.
	//
	// It is NOT simply Matched > len(Jobs). Matched is counted over the ring,
	// so once the ring is full it is a floor rather than a total: for a
	// cycle-filtered read, earlier attempts of that cycle may already have
	// been evicted, and reporting only the page comparison would answer "you
	// have everything" at exactly that moment.
	Truncated bool
	// MayHaveEvicted is the hedged half of Truncated: the ring is full and the
	// filtered cycle's earliest records may already be gone.
	MayHaveEvicted     bool
	TotalJobsCompleted int

	// Cycle cross-check, populated when a cycle filter was applied. The job
	// ring holds attempts and can be evicted; the cycle record holds the
	// authoritative outer-level counts and is retained far longer, so it is
	// the ground truth a page should be compared against.
	CycleFound                  bool
	CycleStatus                 string
	CycleFailedBatches          int64
	CycleStartedBatches         int64
	CycleFailedPartitions       map[string]int
	CycleFailedPartitionsCapped bool
	OldestRetainedCycle         int64
	NewestRetainedCycle         int64
	HasCycleRange               bool
}

// JobHistory returns retained compaction job records, oldest first within the
// window, limited to the newest limit entries.
//
// cycleID filters to one cycle's jobs; 0 returns every retained job. A limit
// below 1 is clamped to 1 rather than returning nothing, so Matched always
// reports the true match count -- a zero Matched must mean "nothing matched",
// never "you asked wrong".
//
// Each record is copied, so the retained ring never escapes the lock. The
// values are scalars, so a per-map shallow copy is a complete copy.
// The return is NAMED because the truncation decision is made in a defer:
// with an unnamed return, `return page` copies the value before the defer runs
// and the flag is silently dropped.
func (m *Manager) JobHistory(limit int, cycleID int64) (page JobHistoryPage) {
	if limit < 1 {
		limit = 1
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	page = JobHistoryPage{
		Retained:           len(m.jobHistory),
		RingFull:           len(m.jobHistory) >= JobHistoryLimit,
		TotalJobsCompleted: m.totalJobsCompleted,
	}

	// Oldest retained job record that carries a cycle id. Records are appended
	// in cycle order, so the first one that has an id has the smallest.
	var oldestJobCycleID int64
	for _, job := range m.jobHistory {
		if id, ok := job["cycle_id"].(int64); ok {
			oldestJobCycleID = id
			break
		}
	}

	matches := func(job map[string]interface{}) bool {
		if cycleID <= 0 {
			return true
		}
		id, ok := job["cycle_id"].(int64)
		return ok && id == cycleID
	}

	for _, job := range m.jobHistory {
		if matches(job) {
			page.Matched++
		}
	}

	if cycleID > 0 {
		if len(m.cycleHistory) > 0 {
			page.OldestRetainedCycle = m.cycleHistory[0].CycleID
			page.NewestRetainedCycle = m.cycleHistory[len(m.cycleHistory)-1].CycleID
			page.HasCycleRange = true
		}
		for i := len(m.cycleHistory) - 1; i >= 0; i-- {
			if m.cycleHistory[i].CycleID != cycleID {
				continue
			}
			rec := m.cycleHistory[i].counters()
			page.CycleFound = true
			page.CycleStatus = rec.Status
			page.CycleFailedBatches = rec.Failed
			page.CycleStartedBatches = rec.Started
			page.CycleFailedPartitionsCapped = rec.FailedPartitionsTruncated
			page.CycleFailedPartitions = copyCounts(rec.FailedPartitions)
			break
		}
	}

	// Decided before the early return so an evicted, fully-matched page is
	// still flagged.
	//
	// The eviction term is NOT simply "the ring is full". A busy node's ring is
	// permanently full, so that would make this flag constant-true for every
	// cycle-filtered read and therefore carry no information at all. Cycles are
	// strictly serialized (cycleRunning CAS) with monotonically increasing ids,
	// so one cycle's records are contiguous in the ring and the oldest retained
	// cycle id decides it: strictly older than the filter means nothing of the
	// filtered cycle was evicted.
	defer func() {
		evicted := page.RingFull && cycleID > 0 && oldestJobCycleID > 0 && oldestJobCycleID >= cycleID
		page.Truncated = page.Matched > len(page.Jobs) || evicted
		page.MayHaveEvicted = evicted
	}()

	if page.Matched == 0 {
		return page
	}

	// Walk forward so the result stays chronological -- the order this history
	// has always been served in -- skipping all but the newest `limit`.
	skip := page.Matched - limit
	if skip < 0 {
		skip = 0
	}
	page.Jobs = make([]map[string]interface{}, 0, page.Matched-skip)
	for _, job := range m.jobHistory {
		if !matches(job) {
			continue
		}
		if skip > 0 {
			skip--
			continue
		}
		copied := make(map[string]interface{}, len(job))
		for k, v := range job {
			copied[k] = v
		}
		page.Jobs = append(page.Jobs, copied)
	}
	return page
}

// SyncOpenJobs makes OpenJobs agree with the crash-recovery manifests in
// storage: a job whose manifest survived (a failed delete, a crash, an
// earlier process) still has inputs beside its output; a finished one whose
// manifest is gone is over. Called at startup, before queries are served;
// each cycle then drops finished jobs whose manifest recovery removed
// (OpenJobs.pruneFinished).
func (m *Manager) SyncOpenJobs(ctx context.Context) {
	if m == nil || m.ManifestManager == nil {
		return
	}
	paths, err := m.ManifestManager.ListManifests(ctx)
	if err != nil {
		m.logger.Warn().Err(err).Msg("Could not list compaction manifests; in-progress compaction outputs are not reconciled this time")
		return
	}
	manifests := make(map[string]*Manifest, len(paths))
	for _, p := range paths {
		man, err := m.ManifestManager.ReadManifest(ctx, p)
		if err != nil {
			continue
		}
		manifests[p] = man
	}
	m.OpenJobs.sync(manifests)
}

// jobOver reports a subprocess result after which a job's output and inputs
// cannot both be in storage: its inputs were deleted, or it succeeded without
// writing an output (nothing to compact). A failure keeps the entry until its
// manifest is gone.
func jobOver(result *SubprocessJobResult) bool {
	if result == nil {
		return false
	}
	return result.SourcesDeleted || (result.Success && result.OutputFile == "")
}

// registerOpenJob records a legacy job before its subprocess can write the
// output, and returns the output's storage key.
func (m *Manager) registerOpenJob(candidate Candidate, jobID, outputName string) string {
	output := path.Join(filepath.ToSlash(candidate.PartitionPath), outputName)
	manifestPath := ""
	if m.ManifestManager != nil {
		// The database as the job writes it (Job.Run's Manifest.Database),
		// spoke prefix included on an edge-sync hub.
		manifestPath = m.ManifestManager.GenerateManifestPath(candidate.Tier, candidate.Database, candidate.PartitionPath, jobID)
	}
	m.OpenJobs.register(output, manifestPath, candidate.Files)
	return output
}

// countJobOutcome counts one compaction attempt in this process's metrics
// (#1343): the job ran in a subprocess, whose own registry nothing scrapes.
// Attempts, as in Stats: a batch retried at half size is two. A staged job
// counts as succeeded once its output is staged, before the cluster commits
// it. A subprocess that died without a result (crash, OOM, kill) is failed
// (or interrupted, with the cycle cancelled), which the subprocess itself
// could never count.
func countJobOutcome(result *SubprocessJobResult, succeeded, interrupted bool) {
	mt := metrics.Get()
	mt.IncCompactionJobs()
	switch {
	case succeeded:
		mt.IncCompactionSuccess()
		mt.IncCompactionFilesCompacted(int64(result.FilesCompacted))
		mt.IncCompactionBytesRead(result.BytesBefore)
		mt.IncCompactionBytesWritten(result.BytesAfter)
	case interrupted:
		mt.IncCompactionInterrupted()
	default:
		mt.IncCompactionFailed()
	}
	if result != nil {
		mt.AddChildCounters(result.Metrics)
	}
}

// completionRecordCheckTimeout bounds the storage check dropDeadCompletionRecord
// makes, on a context that outlives the (possibly cancelled) cycle.
const completionRecordCheckTimeout = 10 * time.Second

// dropDeadCompletionRecord removes the completion record of an attempt that
// ended without getting past writing_output (#1343). The subprocess writes
// the record first (Job.Run) and moves it on as it gets further; a failed or
// killed attempt left it in place until a restart, read by the watcher on
// every poll and, on a staged node, keeping the job's staged directory "in
// use" (HasStagedJob) so nothing swept a failed job's output.
//
// It runs after runJobInSubprocess returned, so the subprocess has exited,
// and only drops a record that re-reads as this job's writing_output.
// Another state belongs to the watcher. A legacy job's record is kept while
// its crash-recovery manifest exists: recovery advances that record (though
// it rebuilds one if it is missing, as the startup sweep relies on). A staged
// job writes no such manifest. Any doubt keeps the record; nothing here
// changes how the attempt is counted or what compactPartition returns.
func (m *Manager) dropDeadCompletionRecord(ctx context.Context, candidate Candidate, config *SubprocessJobConfig) {
	if config == nil || config.CompletionDir == "" {
		return
	}
	path := filepath.Join(config.CompletionDir, config.JobID+".json")
	// A subprocess killed inside writeCompletionManifest's rename leaves its
	// temporary file, which nothing else removes. Nothing else can be
	// writing it: the job id is unique and the subprocess has exited.
	_ = os.Remove(path + ".tmp")
	rec, err := readCompletionManifest(path)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			m.logger.Debug().Err(err).Str("path", path).Msg("Completion record unreadable after the job; left for the startup sweep")
		}
		return
	}
	if rec.JobID != config.JobID || rec.State != CompletionStateWritingOutput {
		return
	}
	if !config.Staged {
		if m.ManifestManager == nil {
			return
		}
		manifestPath := m.ManifestManager.GenerateManifestPath(candidate.Tier, candidate.Database, candidate.PartitionPath, config.JobID)
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), completionRecordCheckTimeout)
		exists, err := m.ManifestManager.backend.Exists(cctx, manifestPath)
		cancel()
		if err != nil || exists {
			return // recovery owns the record, or we cannot tell
		}
	}
	if err := deleteCompletionManifest(path); err != nil {
		m.logger.Debug().Err(err).Str("path", path).Msg("Could not remove a finished job's completion record; left for the startup sweep")
		return
	}
	m.logger.Debug().Str("job_id", config.JobID).Msg("Removed the completion record of a job that ended before writing its output")
}

// TooWideSettings is the job sizing a too-wide failure is remembered under.
// Any change retries the memoized partitions: the operator's remedy for one is
// more memory per job or fewer files per batch.
func (m *Manager) TooWideSettings() string {
	return fmt.Sprintf("memory_limit=%s threads=%d max_concurrent=%d max_files_per_batch=%d cycle_timeout=%s",
		m.MemoryLimit, m.Threads, m.MaxConcurrent, m.MaxFilesPerBatch, m.CycleTimeout)
}

// TooWideSkipped reports whether the next cycle leaves a partition alone as
// too wide (files aside: a new input file would still retry it).
func (m *Manager) TooWideSkipped(e TooWideEntry) bool {
	return e.Skips(m.TooWideSettings(), time.Now())
}

func refusedJobKey(tier, partition string) string { return tier + "\x00" + partition }

// rememberMisfiled records the inputs a job refused, logs them, and counts
// them. It reports whether the tier now leaves every one of them alone:
// false when the list is full.
func (m *Manager) rememberMisfiled(candidate Candidate, files []MisfiledInput) bool {
	added := m.misfiled.record(candidate.Tier, candidate.PartitionPath, files, time.Now())
	remembered := true
	for _, f := range files {
		if !m.misfiled.has(candidate.Tier, f.Path) {
			remembered = false
			break
		}
	}
	if !remembered {
		m.logger.Warn().
			Str("partition", candidate.PartitionPath).
			Str("tier", candidate.Tier).
			Int("limit", maxMisfiledEntries).
			Msg("The list of files compaction leaves alone as misfiled is full: this job's files are not remembered, and a job that holds them is refused again each time it runs. Removing or moving the listed files makes room")
	}
	metrics.Get().AddCompactionInputsMisfiled(int64(len(files)))
	metrics.Get().SetCompactionFilesMisfiled(int64(m.misfiled.files()))
	sample := make([]string, 0, 3)
	for _, f := range files[:min(3, len(files))] {
		sample = append(sample, fmt.Sprintf("%s (%s to %s)", f.Path, f.MinTime.Format(time.RFC3339), f.MaxTime.Format(time.RFC3339)))
	}
	start, end, _ := partitionWindow(candidate.Tier, candidate.PartitionTime)
	m.logger.Error().
		Str("database", candidate.Database).
		Str("measurement", candidate.Measurement).
		Str("partition", candidate.PartitionPath).
		Str("tier", candidate.Tier).
		Time("partition_start", start).
		Time("partition_end", end).
		Int("files", len(files)).
		Int("newly_remembered", added).
		Strs("sample", sample).
		Msg("Compaction found files holding rows outside the partition they sit in and compacted nothing this time. They are left where they are and out of this tier's later jobs. A file whose rows are of another day is never compacted, so it never reaches a daily file or the cold tier, and queries that filter by time do not read its rows; one in the wrong hour of the right day is taken by the daily tier. GET /api/v1/compaction/misfiled lists them")
	return remembered
}

// filterMisfiled drops the files the tier leaves alone as misfiled from a
// candidate. What is left must still be a job: minFilesFor, and the
// two-file floor of a job that is not a settled day's single file.
func (m *Manager) filterMisfiled(candidate Candidate, tier Tier) (Candidate, bool) {
	kept, dropped := m.misfiled.without(candidate.Tier, candidate.Files)
	if dropped == 0 {
		return candidate, true
	}
	if len(kept) < minFilesFor(candidate, tier) || (len(kept) < MinFilesPerBatch && !singleFileJob(candidate, kept)) {
		return candidate, false
	}
	candidate.Files = kept
	candidate.FileCount = len(kept)
	return candidate, true
}

// misfiledPrunePerCycle bounds the files one cycle checks against storage.
const misfiledPrunePerCycle = 500

// pruneMisfiled forgets remembered files that are gone from storage
// (retention, a DELETE, an operator), and writes the list if it changed. It
// asks storage for each file, a bounded number per cycle: a remembered file
// is in no candidate, and a partition holding only remembered files and its
// own output is not listed as one, so "not seen this cycle" says nothing
// about it.
func (m *Manager) pruneMisfiled(ctx context.Context) {
	defer m.misfiled.flush()
	paths := m.misfiled.paths()
	if len(paths) == 0 {
		return
	}
	m.mu.Lock()
	from := m.misfiledPruneFrom
	m.mu.Unlock()
	if from >= len(paths) {
		from = 0
	}
	var gone []string
	next := from
	for _, p := range paths[from:min(from+misfiledPrunePerCycle, len(paths))] {
		if ctx.Err() != nil {
			break
		}
		// StatFile reports a missing file as size -1 with no error; a backend
		// that returns a not-found error means the same. Any other error
		// keeps the entry.
		if size, err := m.StorageBackend.StatFile(ctx, p); (err == nil && size < 0) || storage.IsNotFound(err) {
			gone = append(gone, p)
		}
		next++
	}
	m.mu.Lock()
	// The files forgotten leave the list, so the next window starts where
	// this one would have ended in the shorter list.
	m.misfiledPruneFrom = next - len(gone)
	m.mu.Unlock()
	if m.misfiled.forgetPaths(gone) > 0 {
		metrics.Get().SetCompactionFilesMisfiled(int64(m.misfiled.files()))
	}
}

// MisfiledFiles lists the files compaction leaves alone because a job found
// rows in them outside the partition they sit in.
func (m *Manager) MisfiledFiles() []MisfiledEntry {
	return m.misfiled.list()
}

// ClearMisfiled forgets remembered files (all, or one tier and/or path), so
// the next cycle reads them again; it returns how many entries it removed.
func (m *Manager) ClearMisfiled(tier, path string) int {
	n := m.misfiled.forget(tier, path)
	metrics.Get().SetCompactionFilesMisfiled(int64(m.misfiled.files()))
	return n
}

// TooWidePartitions lists the partitions remembered as too wide to compact,
// with the ones still collecting strikes.
func (m *Manager) TooWidePartitions() []TooWideEntry {
	if m.tooWide == nil {
		return nil
	}
	return m.tooWide.list()
}

// ClearTooWide forgets remembered partitions (all, or one tier and partition
// path), so the next cycle tries them again; it returns how many it removed.
func (m *Manager) ClearTooWide(tier, partition string) int {
	if m.tooWide == nil {
		return 0
	}
	n := m.tooWide.clearAll(tier, partition)
	metrics.Get().SetCompactionPartitionsTooWide(int64(m.tooWide.memoized(m.TooWideSettings())))
	return n
}

// newBootID is a random 16-hex-digit process id for BootID.
func newBootID() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		// crypto/rand does not fail on supported platforms; a time-based id
		// still tells two processes apart.
		return fmt.Sprintf("%016x", time.Now().UnixNano())
	}
	return hex.EncodeToString(b[:])
}

// BootID identifies this process's cycle ids (#1884). A client that keeps a
// cycle id across requests keeps this beside it: an id from another process
// (a restart, or another node behind a load balancer) is another cycle even
// when the number matches.
func (m *Manager) BootID() string { return m.bootID }
