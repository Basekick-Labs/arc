package tiering

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/basekick-labs/arc/internal/config"
	"github.com/basekick-labs/arc/internal/license"
	"github.com/basekick-labs/arc/internal/storage"
	"github.com/rs/zerolog"
)

// Manager orchestrates tiered storage operations
type Manager struct {
	// Storage backends
	hotBackend  storage.Backend
	coldBackend storage.Backend

	// afterColdFallbackRow is a test seam: when set, syncColdTierMetadata calls it
	// after each row the per-row fallback writes (after a batch failed). Nil in
	// production. It lets a test cancel at an exact point inside the fallback
	// instead of polling for a row that a fast runner may finish past.
	afterColdFallbackRow func()
	// beforeReaderColdRetire is a test seam: when set, a reader's retirement
	// pass calls it between its check of a cold row and the delete (#1563).
	beforeReaderColdRetire func(path string)

	// onMigrationComplete, when set, runs after a migration cycle that moved
	// or deleted at least one tier file. The query layer uses it to invalidate
	// pruner and SQL transform caches, whose cached partition paths go stale
	// the moment a file changes tier (a cached hot hour glob that no longer
	// matches any file makes DuckDB error on the next query within the cache
	// TTL). Guarded by callbackMu: it is wired from main after the scheduler
	// goroutine already runs.
	callbackMu          sync.Mutex
	onMigrationComplete func()
	// onReadCachesStale clears the query paths' caches without the cycle-end
	// log line: the migrator calls it around every released chunk, so a
	// cached cold listing from before the copy, or a cached hot glob emptied
	// by the release, is not served for a TTL.
	onReadCachesStale func()

	// claims keeps a migration and a DELETE off the same hot file.
	claims moveClaims
	// coldMarked: the replication drainer recorded a pulled file's move to
	// cold since its last batch ended.
	coldMarked atomic.Bool

	// onHotFilesRemoved, when set, runs with the storage paths of hot files
	// the tiering subsystem is about to permanently remove (migration source
	// deletes, orphan reconciliation). The edge-sync hub wires it to receipt
	// marking (#687): a spoke-synced file's receipt must be marked before its
	// hot copy disappears, or confirmPresent forgets the receipt and the
	// spoke re-uploads a duplicate. An error return means the caller MUST NOT
	// delete the files. Guarded by callbackMu.
	onHotFilesRemoved func(paths []string) error

	// onPathsChanged, when set, is told the hot paths a migration batch moved
	// to the cold tier (main.go: the Iceberg scheduler's
	// RequestReconcilePaths, #1727). Guarded by callbackMu.
	onPathsChanged func(keys []string)

	// onColdRemoved, when set, is told the cold-tier keys this node removed
	// or found gone (main.go, in a cluster: a Raft notice for the Iceberg
	// exporter, #1728). Guarded by callbackMu.
	onColdRemoved func(keys []string)

	// scanRunning serializes ScanTiers across its exported callers: the
	// startup scan and POST /api/v1/tiering/scan. The endpoint has no
	// handler deadline and fasthttp does not cancel a request when the
	// client disconnects, so an operator who gives up on a slow scan and
	// retries would otherwise start a second full one over the same
	// storage root, against the same SQLite handle, each invalidating the
	// tier cache the query path reads (#1154).
	//
	// Deliberately NOT on the unexported scanTiers: a migration cycle that
	// lands on a running API scan must still run its own pre-migration
	// scan, or it would migrate from stale hot rows.
	scanRunning atomic.Bool

	// sweepColdRows loads the cold rows the manifest sweep works from. Nil
	// in production, which reads them from the metadata store; a test sets
	// it to see where and how often the cycle loads them.
	sweepColdRows func(context.Context) ([]FileMetadata, error)

	// lastScan is a copy of the most recent scan result and when it
	// finished, written by scanTiers on every path including truncation.
	// The startup scan has no HTTP response to carry its result, and a
	// health check cannot ask the scan endpoint without starting a scan, so
	// this is the only way a partial startup scan is observable after the
	// fact. Guarded by scanStateMu: scanRunning serializes the startup and
	// API scans and cycleRunning serializes the cycle and migrate paths, so
	// two scans can still be in flight at once while the status handler
	// reads.
	scanStateMu sync.RWMutex
	lastScan    *ScanResult
	lastScanAt  time.Time

	// Data stores
	metadata *MetadataStore
	policies *PolicyStore

	// Configuration
	config *config.TieredStorageConfig

	// License client for feature gating
	licenseClient *license.Client

	// clusterGate, when non-nil, limits storage mutation to the primary
	// writer. It does NOT gate the cold-tier metadata sync: every node with a
	// usable cold tier syncs, standalone included (#1179), because the query
	// layer routes from that metadata. See ManagerConfig.
	clusterGate ClusterGate

	// coldWriteBlocked, when set, is why migration to cold is off on this
	// node: the cold store failed the startup write check (#2079), so a
	// migration could leave files where Arc cannot write or read them.
	// Metadata sync still runs; nothing moves.
	coldWriteBlocked atomic.Pointer[string]

	// manifest, when non-nil, is told about every hot copy tiering removes,
	// before it is removed. See ManagerConfig. manifestMu serializes
	// proposals and guards lastManifestProposal, which paces them.
	manifest ManifestCoordinator
	// owned reports a file a re-home job owns (SetOwnedFilter); nil: none.
	owned                func(path string) bool
	manifestMu           sync.Mutex
	lastManifestProposal time.Time

	// coldAuth: whether cold tier rows may be missing files the cold store
	// holds (#1550). See cold_authority.go.
	coldAuth coldAuthority

	// coldMissing is the last check of cold rows whose object is gone;
	// coldRemovals/coldRemovalGen track cold DELETE and retention runs that
	// check must not overlap (#1551). See cold_missing.go.
	coldMissing        atomic.Pointer[ColdMissingObjectsStatus]
	coldMissingMu      sync.Mutex // orders publishes; guards coldMissingStarted
	coldMissingStarted time.Time
	coldRemovals       atomic.Int32
	coldRemovalGen     atomic.Uint64
	// coldRemovalEndedAt is when the last such run ended (unix nanoseconds),
	// for ColdRemovalRecent.
	coldRemovalEndedAt atomic.Int64
	// coldRetired is the cold rows retired lately, by path, with when: what
	// a cold sync must not record again from a listing taken before the
	// removal (noteColdRetired, dropRetiredSince).
	coldRetiredMu sync.Mutex
	coldRetired   map[string]time.Time

	// tierEvent* carry the registration reports the cluster layer makes for
	// files this node did not write itself — pulled from a peer, or unlinked
	// because another node migrated them. One drainer applies them so a
	// catch-up burst cannot pile writers onto the single shared SQLite
	// connection; see internal/tiering/replicated.go for why.
	//
	// The queue and the goroutine are created by NewManager, not Start, so
	// the seam is live for the whole life of the manager, and tierEventWG
	// lets Stop join the drainer before the shared handle can be closed.
	tierEvents        *tierEventQueue
	tierEventStop     chan struct{}
	tierEventWG       sync.WaitGroup
	tierEventStopOnce sync.Once
	// draining is set once Stop has signalled the drainer: its chunks then
	// share what is left of tierEventStopDeadline (unix nanos) and start no
	// cold-tier existence probe, because Stop is on the shared shutdown
	// budget.
	draining              atomic.Bool
	tierEventStopDeadline atomic.Int64
	// tierEventsProcessed counts events the drainer has finished with,
	// whatever the outcome — the barrier a test waits on, since an event that
	// correctly writes nothing moves none of the three counters below.
	tierEventsProcessed atomic.Int64
	tierEventsApplied   atomic.Int64
	tierEventsDropped   atomic.Int64
	tierEventsFailed    atomic.Int64

	// Components
	migrator  *Migrator
	scheduler *Scheduler
	router    *Router

	// State
	running atomic.Bool
	// cycleRunning serializes runCycle: a scheduled tick and a manual
	// trigger must not overlap (see ErrMigrationCycleRunning).
	cycleRunning atomic.Bool
	stopCh       chan struct{}
	// apiOps counts API-triggered migrations and reconciliations in
	// flight, so Stop waits for them before the metadata DB can close under
	// them (#1830). The scheduled cycle is waited on by scheduler.Stop.
	apiOps sync.WaitGroup

	logger zerolog.Logger
	mu     sync.RWMutex
}

// ManagerConfig holds configuration for creating a tiering manager
type ManagerConfig struct {
	// Storage backends
	HotBackend  storage.Backend // Required: local storage for hot tier
	ColdBackend storage.Backend // Optional: S3/Azure for cold tier

	// Database connection for metadata
	DB *sql.DB

	// Configuration
	Config *config.TieredStorageConfig

	// License client
	LicenseClient *license.Client

	// ClusterGate, when non-nil, restricts storage mutation (migrate, delete,
	// orphan reconciliation) to the primary writer. main.go wires it where
	// nodes share data — a hot bucket (with or without
	// cluster.shared_storage_mode, #1603), and per-node storage with file
	// replication: there the primary's manifest deletes unlink every
	// replica, so only one node may migrate. In a local-storage cluster
	// without replication, which is neither supported pattern, only its
	// readers and compactors are gated (#1599): each writer migrates the hot
	// files on its own disk.
	//
	// It does NOT switch the cold-tier metadata sync on or off. That used to
	// be written here and was the one place in the package claiming it; the
	// sync is gated on coldTierUsable alone, so a standalone node rebuilds
	// cold rows from the bucket too (#1179). Recovery is the case that needs
	// it — a restored or lost arc.db leaves cold objects that no row claims,
	// and the query layer then omits the cold glob entirely, so the data is
	// invisible rather than merely mis-tiered. Nothing else re-derives those
	// rows.
	ClusterGate ClusterGate

	// Manifest, when non-nil, keeps the cluster file manifest in step with
	// the hot tier: every hot copy tiering removes is first removed from the
	// manifest (one batched proposal per chunk), which is what stops peer
	// replication from pulling the file back. main.go wires it whenever the
	// cluster coordinator exists.
	Manifest ManifestCoordinator

	// ColdMetadataMarkerPath is where this node records that its cold tier
	// rows may be missing files the cold store holds (a metadata restore, a
	// restore writing to cold, a sync that could not record every object);
	// "" keeps that in memory only. See cold_authority.go (#1550).
	ColdMetadataMarkerPath string

	// ClusteredDeployment is set when the node is configured as part of a
	// cluster (cluster.enabled or cluster.shared_storage_mode), whether or
	// not a coordinator is running: other nodes may then write the cold store
	// this node reads, so its cold rows are never treated as a complete
	// record of it (#1550). Manifest alone is not that signal: it is nil
	// whenever the coordinator is, including a cluster node whose
	// coordinator failed to start or whose licence lacks clustering.
	ClusteredDeployment bool

	// Logger
	Logger zerolog.Logger
}

// NewManager creates a new tiering manager
func NewManager(cfg *ManagerConfig) (*Manager, error) {
	logger := cfg.Logger.With().Str("component", "tiering-manager").Logger()

	// Validate configuration
	if cfg.HotBackend == nil {
		return nil, fmt.Errorf("hot backend is required")
	}
	if cfg.DB == nil {
		return nil, fmt.Errorf("database connection is required")
	}
	if cfg.Config == nil {
		return nil, fmt.Errorf("configuration is required")
	}
	if mt, st := cfg.Config.MigrationTimeout, cfg.Config.ScanTimeout; mt > 0 && st > mt {
		// The pre-migration scan runs inside the cycle's context, so it gets
		// the shorter of the two. Not an error: an operator may want a short
		// cycle and accept that the in-cycle scan is cut (#1112).
		logger.Warn().Dur("migration_timeout", mt).Dur("scan_timeout", st).
			Msg("tiered_storage.migration_timeout is shorter than scan_timeout: the scan inside each migration cycle is cut at migration_timeout, and a scan that never finishes never retires stale hot rows")
	}

	// Validate license
	if cfg.LicenseClient == nil {
		return nil, fmt.Errorf("license client is required for tiered storage")
	}
	if !cfg.LicenseClient.CanUseTieredStorage() {
		return nil, fmt.Errorf("valid license with tiered_storage feature required")
	}

	// Create metadata store
	metadata, err := NewMetadataStore(cfg.DB, logger)
	if err != nil {
		return nil, fmt.Errorf("failed to create metadata store: %w", err)
	}

	// Create policy store
	policies, err := NewPolicyStore(cfg.DB, cfg.Config, logger)
	if err != nil {
		return nil, fmt.Errorf("failed to create policy store: %w", err)
	}

	m := &Manager{
		hotBackend:    cfg.HotBackend,
		coldBackend:   cfg.ColdBackend,
		metadata:      metadata,
		policies:      policies,
		config:        cfg.Config,
		licenseClient: cfg.LicenseClient,
		clusterGate:   cfg.ClusterGate,
		manifest:      cfg.Manifest,
		stopCh:        make(chan struct{}),
		tierEvents:    newTierEventQueue(),
		tierEventStop: make(chan struct{}),
		logger:        logger,
	}

	m.initColdAuthority(cfg)

	// Started here rather than in Start so the cluster layer can report pulls
	// and unlinks from the moment the manager exists, and so a manager whose
	// Start is refused still has a drainer that Stop can join.
	m.tierEventWG.Add(1)
	go m.tierEventLoop()

	// Create migrator
	m.migrator = NewMigrator(&MigratorConfig{
		Manager:       m,
		MaxConcurrent: cfg.Config.MigrationMaxConcurrent,
		BatchSize:     cfg.Config.MigrationBatchSize,
		Logger:        logger,
	})

	// Create scheduler
	m.scheduler = NewScheduler(&SchedulerConfig{
		Manager:  m,
		Schedule: cfg.Config.MigrationSchedule,
		Logger:   logger,
	})

	// Create router for query routing across tiers
	m.router = NewRouter(m, logger)

	logger.Info().
		Bool("cold_enabled", cfg.ColdBackend != nil && cfg.Config.Cold.Enabled).
		Str("schedule", cfg.Config.MigrationSchedule).
		Msg("Tiering manager created")

	return m, nil
}

// Start starts the tiering manager and scheduler
func (m *Manager) Start() error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.running.Load() {
		return fmt.Errorf("tiering manager already running")
	}

	// Verify license before starting
	if !m.licenseClient.CanUseTieredStorage() {
		m.logger.Warn().Msg("Valid license required for tiered storage - not starting scheduler")
		return nil
	}

	// Start scheduler
	if err := m.scheduler.Start(); err != nil {
		return fmt.Errorf("failed to start scheduler: %w", err)
	}

	m.running.Store(true)
	m.logger.Info().Msg("Tiering manager started")
	return nil
}

// Stop stops the tiering manager and scheduler.
//
// The tier-event drainer is joined FIRST and outside m.mu: its batches write
// through the shared SQLite handle, which the caller closes once Stop returns,
// and holding an application mutex across that I/O is the deadlock this
// codebase has been bitten by before — anything the drainer ever comes to call
// that takes m.mu would wedge here. The join also happens before the
// not-running early return, so a manager whose Start was refused (an expired
// license, an unparseable migration schedule) still has its goroutine
// collected rather than leaked against a closed handle.
func (m *Manager) Stop() error {
	// Nil only on a Manager built by hand rather than by NewManager, which
	// the package's own tests do because NewManager needs a real license
	// client. Closing a nil channel panics, and a Stop that panics on a test
	// double is a trap for the next person, not a caught bug.
	if m.tierEventStop != nil {
		m.tierEventStopOnce.Do(func() { close(m.tierEventStop) })
	}
	m.tierEventWG.Wait()

	m.mu.Lock()
	if !m.running.Load() {
		m.mu.Unlock()
		return nil
	}

	close(m.stopCh)
	m.scheduler.Stop()
	m.running.Store(false)
	m.mu.Unlock()

	// stopCh ends their release contexts and stops new copies; their HTTP
	// request contexts were cancelled by the server's shutdown. Wait,
	// outside m.mu, so they do not touch the metadata DB after the caller
	// closes it — bounded, so a stuck object store cannot hold shutdown.
	done := make(chan struct{})
	go func() { m.apiOps.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(apiOpsStopWait):
		m.logger.Warn().Dur("waited", apiOpsStopWait).Msg("A migration or reconciliation requested through the API was still running when tiering stopped")
	}

	m.logger.Info().Msg("Tiering manager stopped")
	return nil
}

// apiOpsStopWait bounds how long Stop waits for API-triggered work.
const apiOpsStopWait = 60 * time.Second

// stopping reports whether Stop has begun. Nil-safe for hand-built managers.
func (m *Manager) stopping() bool {
	if m == nil || m.stopCh == nil {
		return false
	}
	select {
	case <-m.stopCh:
		return true
	default:
		return false
	}
}

// IsRunning returns true if the manager is running
func (m *Manager) IsRunning() bool {
	return m.running.Load()
}

// ErrColdWriteBlocked is returned by a migration on a node whose cold store
// failed the startup write check (#2079).
var ErrColdWriteBlocked = errors.New("tiering: migration to cold is off on this node: the cold store failed the startup write check")

// BlockColdWrites turns migration to cold off for the life of the process,
// recording why (the failed startup write check, #2079). Files stay hot.
func (m *Manager) BlockColdWrites(reason string) {
	m.coldWriteBlocked.Store(&reason)
}

// ColdWritesBlocked is why migration to cold is off, or "".
func (m *Manager) ColdWritesBlocked() string {
	if r := m.coldWriteBlocked.Load(); r != nil {
		return *r
	}
	return ""
}

// RunMigrationCycle runs a single migration cycle. On a node a cluster gate
// excludes it syncs tier metadata and returns ErrMigrationRoleGated.
func (m *Manager) RunMigrationCycle(ctx context.Context) error {
	// Check license before each cycle
	if !m.licenseClient.CanUseTieredStorage() {
		m.logger.Warn().Msg("Valid license required - skipping migration cycle")
		return nil
	}
	return m.runCycle(ctx)
}

// runCycle is RunMigrationCycle after the license check. Every node brings
// its tier metadata in line with storage; only the primary writer (or an
// ungated node) goes on to move and delete files.
func (m *Manager) runCycle(ctx context.Context) error {
	if !m.cycleRunning.CompareAndSwap(false, true) {
		return ErrMigrationCycleRunning
	}
	defer m.cycleRunning.Store(false)

	if m.roleGated() {
		m.logger.Debug().Msg("Starting tiering cycle: metadata sync only, node is not the primary writer")
	} else {
		m.logger.Info().Msg("Starting migration cycle")
	}
	startTime := time.Now()

	// Scan and register any new files before migration. The result is never
	// nil: a cold sync that succeeded before the hot scan failed still
	// changed what this node reads.
	// The scan gets its own budget, derived from the cycle's rather than
	// replacing it: whichever is shorter bounds the scan, and migration — the
	// step that actually moves files — keeps the remainder of the cycle. A
	// scan_timeout larger than the cycle budget is capped by this parent.
	scanResult, err := func() (*ScanResult, error) {
		scanCtx, cancelScan := context.WithTimeout(ctx, m.scanBudget())
		defer cancelScan()
		return m.scanTiers(scanCtx)
	}()
	switch {
	case err != nil && errors.Is(ctx.Err(), context.Canceled):
		// The cycle was cancelled rather than timed out — a shutdown, or the
		// request context behind TriggerMigration. Neither budget is at
		// fault, so name neither.
		m.logger.Warn().Err(err).
			Msg("File scan stopped because the migration cycle was cancelled, continuing with existing metadata")
	case err != nil && ctx.Err() != nil:
		// The CYCLE ran out, not the scan. Say which, so an operator does
		// not raise tiered_storage.scan_timeout at a cycle that was already
		// out of time.
		m.logger.Warn().Err(err).
			Msg("File scan stopped because the migration cycle ran out of time, continuing with existing metadata")
	case err != nil:
		m.logger.Warn().Err(err).
			Dur("scan_timeout", m.scanBudget()).
			Bool("truncated", scanResult.Truncated).
			Int("scanned", scanResult.FilesScanned).
			Msg("File scan failed, continuing with existing metadata")
	case scanResult.Truncated:
		m.logger.Warn().
			Dur("scan_timeout", m.scanBudget()).
			Int("scanned", scanResult.FilesScanned).
			Int("registered", scanResult.FilesRegistered).
			Msg("Pre-migration scan ran out of budget and stopped part way; stale hot rows were not all retired this cycle (none if the walk itself stopped). Raise tiered_storage.scan_timeout above the time a full scan takes")
	default:
		m.logger.Info().
			Int("scanned", scanResult.FilesScanned).
			Int("registered", scanResult.FilesRegistered).
			Int("hot_retired", scanResult.HotRetired).
			Int("cold_synced", scanResult.ColdSynced).
			Msg("Pre-migration scan completed")
	}

	// Checked every cycle, not at Start: a leader change must take effect
	// without a restart. A gated node stops here — the sync above is its
	// whole job — but a sync that flipped rows changed which tiers this
	// node reads for a measurement, so the query caches need the same
	// invalidation a migration would trigger (#662).
	if m.roleGated() {
		// Hot rows the scan wrote count too: a measurement this node had
		// only cold rows for may have just gained its first hot one.
		m.notifyMigrationComplete(scanResult.ColdSynced+scanResult.HotRowsWritten, 0)
		return ErrMigrationRoleGated
	}
	if reason := m.ColdWritesBlocked(); reason != "" {
		m.notifyMigrationComplete(scanResult.ColdSynced+scanResult.HotRowsWritten, 0)
		m.logger.Warn().Str("reason", reason).Msg("Migration cycle stopped after the metadata sync: migration to cold is off on this node because the cold store failed the startup write check; files stay hot")
		return ErrColdWriteBlocked
	}

	var totalMigrated int
	var totalErrors int
	var orphansFound, orphansDeleted, orphanErrors int

	// If the cold listing failed, the hot rows may be stale for files already
	// moved to cold. Do not migrate or reconcile from that incomplete view;
	// both wait for a cycle whose listing succeeds.
	//
	// This is a HALT, not a slow path, and on a node with no cluster gate it
	// is reachable where it never was before #1179 — so the Warn has to name
	// the cause. A cold bucket the node may read and write but not LIST is
	// the likely one: nothing listed cold storage on a standalone node until
	// the sync ran there, so a least-privilege policy had no reason to grant
	// it. The other is a cold listing that does not fit in
	// tiered_storage.scan_timeout, which the sync spends before the hot walk
	// gets any of it.
	if scanResult.ColdSyncFailed {
		m.logger.Warn().
			Dur("scan_timeout", m.scanBudget()).
			Msg("Cold tier could not be listed, so migration and orphan reconciliation are skipped this cycle and hot storage will keep growing until a listing succeeds. Check that the cold credentials allow listing the bucket or container, and that tiered_storage.scan_timeout covers a full cold listing as well as the hot scan")
		totalErrors++
	} else {
		// Hot -> Cold migrations (2-tier system)
		if m.coldTierUsable() {
			migrated, errors := m.migrator.MigrateTier(ctx, TierHot, TierCold)
			totalMigrated += migrated
			totalErrors += errors
		}

		// Reconcile orphaned hot files (files tracked as cold but still in
		// hot storage) — and ONLY with a usable cold tier (#1143).
		//
		// Both of these verify a cold copy before acting, so without one
		// there is nothing they can soundly do: GetBackendForTier answers
		// nil, the orphan sweep keeps every hot copy it examines and the
		// manifest sweep returns before doing any work at all. Skipped
		// rather than left to those branches because the orphan sweep logs
		// an error and counts a failure per orphan, so a node with cold off
		// reports errors every cycle for work it was never going to do.
		// (For the manifest sweep the gate is a pure no-op; it already
		// returned early on a nil cold backend.)
		//
		// This is the gate whose absence was #1143. Its cost was noise
		// rather than data: a disabled cold tier has no backend (main.go
		// builds one only when the flag is on), so the sweep took its
		// keep-the-file branch — but it took it per ORPHAN, every cycle,
		// with an Error line and a counted failure each time. Per orphan,
		// not per cold row: a row whose hot copy is gone costs one silent
		// existence check and never reaches the cold step.
		if !m.coldTierUsable() {
			// One line per cycle, not one per row. Named because skipping
			// costs something besides the noise: the sweep quarantines a
			// permanently unusable storage key (#758) BEFORE it looks at the
			// cold tier, so that mark is now deferred on such a node until
			// cold comes back — and the rows age out of the 48-hour window
			// meanwhile, so in practice it is not taken at all. Harmless
			// while the sweep itself is not running (the mark exists to stop
			// the sweep retrying that key), and worth saying out loud.
			m.logger.Debug().Msg("Cold tier is not usable on this node; orphan and manifest reconciliation are skipped this cycle")
		} else {
			rr := m.reconcileSweeps(ctx, orphanReconcileWindow)
			orphansFound, orphansDeleted, orphanErrors = rr.OrphansFound, rr.OrphansDeleted, rr.OrphanErrors
			totalErrors += rr.Errors
		}
	}
	if orphansFound > 0 || orphanErrors > 0 {
		m.logger.Info().
			Int("found", orphansFound).
			Int("deleted", orphansDeleted).
			Int("errors", orphanErrors).
			Msg("Orphaned hot file reconciliation completed")
	}
	return m.finishCycle(ctx, startTime, totalMigrated, totalErrors, orphansDeleted, scanResult)
}

// ReconcileResult is what the reconcile sweeps did.
type ReconcileResult struct {
	ColdSynced             int `json:"cold_synced"`
	OrphansFound           int `json:"orphans_found"`
	OrphansDeleted         int `json:"orphans_deleted"`
	OrphanErrors           int `json:"-"`
	ManifestEntriesRemoved int `json:"manifest_entries_removed"`
	Errors                 int `json:"errors"`
}

// reconcileSweeps runs the cycle's two reconciliation sweeps: hot copies of
// files migrated within window whose rows say cold (verified against the cold
// object, manifest first), then manifest entries of settled cold files.
func (m *Manager) reconcileSweeps(ctx context.Context, window time.Duration) ReconcileResult {
	var r ReconcileResult
	r.OrphansFound, r.OrphansDeleted, r.OrphanErrors = m.migrator.reconcileOrphanedFiles(ctx, window)
	r.Errors += r.OrphanErrors
	// Manifest entries for files already in cold — migrated before the
	// manifest was kept in step, or whose manifest step failed — keep
	// peer replication pulling their replicas back.
	//
	// The rows are read here, once, on the only node and the only path
	// that sweeps (#1188). The cold sync used to hand them over, which
	// made every sync — on readers, at startup, from the API, and on
	// cycles that never get this far — load every cold row a second
	// time. Read after this cycle's migration and orphan sweep, so the
	// set can differ from what the sync saw; every difference is one
	// ReconcileManifest's own guards decide (tier still cold, not
	// quarantined, migrated_at settled, cold object stat'd against the
	// manifest size). A row this cycle migrated is stamped now and is
	// unsettled, unless MigrateTier ran past manifestSettle; the sweep
	// then still sends its receipts first and stats the cold object.
	coldRows, err := m.loadSweepColdRows(ctx)
	if err != nil {
		m.logger.Warn().Err(err).Msg("Manifest reconciliation skipped: could not load the cold rows; retried next cycle")
		r.Errors++
	} else if n, err := m.migrator.ReconcileManifest(ctx, coldRows); err != nil {
		r.ManifestEntriesRemoved = n
		m.logger.Warn().Err(err).Msg("Manifest reconciliation stopped; remaining entries are retried next cycle")
		r.Errors++
	} else {
		r.ManifestEntriesRemoved = n
	}
	return r
}

// finishCycle is the tail of runCycle: history cleanup, the summary line and
// the cache invalidation.
func (m *Manager) finishCycle(ctx context.Context, startTime time.Time, totalMigrated, totalErrors, orphansDeleted int, scanResult *ScanResult) error {
	// Cleanup old migration history records. Reached only past the gate, so
	// a node that never leads keeps whatever history it wrote before it was
	// gated until it next leads; bounded by that history's size.
	if err := m.cleanupOldMigrations(ctx); err != nil {
		m.logger.Warn().Err(err).Msg("Migration history cleanup failed")
	}

	duration := time.Since(startTime)
	m.logger.Info().
		Int("migrated", totalMigrated).
		Int("errors", totalErrors).
		Dur("duration", duration).
		Msg("Migration cycle completed")

	// Cold rows the sync added or redundant cold objects it removed, together
	// with hot rows the scan wrote, count as changes for query cache invalidation.
	m.notifyMigrationComplete(totalMigrated+scanResult.ColdSynced+scanResult.HotRowsWritten, orphansDeleted)

	return nil
}

// deleteFromManifest removes hot paths from the cluster manifest, when there
// is one; a nil manifest — no cluster — is a no-op. Callers chunk to
// manifestChunk; this paces: no two proposals from this node, whatever
// their source, are closer than manifestChunkPause, so every peer's unlink
// queue drains between them. The pause therefore never applies where there
// is nothing to pace.
func (m *Manager) deleteFromManifest(ctx context.Context, paths []string, reason string) error {
	if m.manifest == nil || len(paths) == 0 {
		return nil
	}
	m.manifestMu.Lock()
	defer m.manifestMu.Unlock()
	if wait := manifestChunkPause - time.Since(m.lastManifestProposal); wait > 0 {
		if err := sleepCtx(ctx, wait); err != nil {
			return err
		}
	}
	err := m.manifest.DeleteFilesFromManifest(ctx, paths, reason)
	m.lastManifestProposal = time.Now()
	return err
}

// roleGated reports whether a cluster gate is wired and denies this node.
func (m *Manager) roleGated() bool {
	return m.clusterGate != nil && !m.clusterGate.IsPrimaryWriter()
}

// MigrationGate reports whether migration is role-gated on this node right
// now and, when a gate is wired, the node's role for messages.
func (m *Manager) MigrationGate() (gated bool, role string) {
	if m.clusterGate == nil {
		return false, ""
	}
	return !m.clusterGate.IsPrimaryWriter(), m.clusterGate.Role()
}

// SetOnPathsChanged sets onPathsChanged.
func (m *Manager) SetOnPathsChanged(fn func(keys []string)) {
	m.callbackMu.Lock()
	defer m.callbackMu.Unlock()
	m.onPathsChanged = fn
}

// SetOnColdRemoved sets onColdRemoved.
func (m *Manager) SetOnColdRemoved(fn func(keys []string)) {
	m.callbackMu.Lock()
	defer m.callbackMu.Unlock()
	m.onColdRemoved = fn
}

// reportColdRemoved tells onColdRemoved which cold objects are gone. Called
// after the deletes.
func (m *Manager) reportColdRemoved(paths []string) {
	if m == nil || len(paths) == 0 {
		return
	}
	m.callbackMu.Lock()
	fn := m.onColdRemoved
	m.callbackMu.Unlock()
	if fn != nil {
		fn(paths)
	}
}

// notifyPathsChanged tells onPathsChanged which hot paths moved.
func (m *Manager) notifyPathsChanged(paths []string) {
	if len(paths) == 0 {
		return
	}
	m.callbackMu.Lock()
	fn := m.onPathsChanged
	m.callbackMu.Unlock()
	if fn != nil {
		fn(paths)
	}
}

// notifyMigrationComplete fires the registered callback when a cycle changed
// which files live on which tier. Orphan deletions count: crash-recovery
// reconciliation can delete hot files in a cycle that migrated nothing, and a
// cached pruned hot glob matching zero files makes DuckDB error until TTL.
func (m *Manager) notifyMigrationComplete(migrated, orphansDeleted int) {
	if migrated <= 0 && orphansDeleted <= 0 {
		return
	}
	m.callbackMu.Lock()
	fn := m.onMigrationComplete
	m.callbackMu.Unlock()
	if fn != nil {
		fn()
	}
}

// SetOnHotFilesRemoved registers a callback invoked BEFORE tiering deletes
// hot files (see the field comment). Safe to call after Start.
func (m *Manager) SetOnHotFilesRemoved(fn func(paths []string) error) {
	m.callbackMu.Lock()
	m.onHotFilesRemoved = fn
	m.callbackMu.Unlock()
}

// notifyHotFilesRemoved invokes the removal callback; a nil callback allows
// the removal (non-hub deployments have no receipts to protect).
func (m *Manager) notifyHotFilesRemoved(paths []string) error {
	m.callbackMu.Lock()
	fn := m.onHotFilesRemoved
	m.callbackMu.Unlock()
	if fn == nil {
		return nil
	}
	return fn(paths)
}

// hasHotFileRemovalHook reports whether a removal callback is wired; the
// migrator only admits spoke-namespace candidates when it is (#687).
func (m *Manager) hasHotFileRemovalHook() bool {
	m.callbackMu.Lock()
	defer m.callbackMu.Unlock()
	return m.onHotFilesRemoved != nil
}

// SetOnMigrationComplete registers a callback invoked after any migration
// cycle that moved or deleted tier files. See the field comment for why the
// query caches need it. Safe to call after Start: the scheduler goroutine
// reads the callback under the same lock.
func (m *Manager) SetOnMigrationComplete(fn func()) {
	m.callbackMu.Lock()
	m.onMigrationComplete = fn
	m.callbackMu.Unlock()
}

// SetOnReadCachesStale registers the callback the migrator calls around
// every chunk of hot copies it releases. Safe to call after Start.
func (m *Manager) SetOnReadCachesStale(fn func()) {
	m.callbackMu.Lock()
	m.onReadCachesStale = fn
	m.callbackMu.Unlock()
}

func (m *Manager) notifyReadCachesStale() {
	m.callbackMu.Lock()
	fn := m.onReadCachesStale
	m.callbackMu.Unlock()
	if fn != nil {
		fn()
	}
}

// cleanupOldMigrations deletes migration history records older than the configured retention.
//
// This layer owns retention *policy*: a value of 0 (unset) defaults to 90 days,
// and a negative value explicitly disables cleanup. MetadataStore.CleanupOldMigrations
// applies its own <= 0 guard as a defensive contract, but by the time we call it here
// retentionDays is always > 0.
func (m *Manager) cleanupOldMigrations(ctx context.Context) error {
	retentionDays := m.config.MigrationHistoryRetentionDays
	if retentionDays == 0 {
		retentionDays = 90 // Default: keep 90 days of migration history
	} else if retentionDays < 0 {
		return nil // Negative value explicitly disables cleanup
	}

	deleted, err := m.metadata.CleanupOldMigrations(ctx, retentionDays)
	if err != nil {
		return err
	}

	if deleted > 0 {
		m.logger.Debug().
			Int64("deleted", deleted).
			Int("retention_days", retentionDays).
			Msg("Migration history cleanup completed")
	}

	return nil
}

// TriggerMigration triggers a manual migration cycle. A gated node refuses
// up front rather than running the metadata sync and then declining: an
// operator who hit a non-primary wants the answer now, and the scheduled
// cycle already keeps every node's metadata converging.
func (m *Manager) TriggerMigration(ctx context.Context) error {
	if m.roleGated() {
		return ErrMigrationRoleGated
	}
	return m.RunMigrationCycle(ctx)
}

// coldTierUsable reports whether this node has a cold tier it may actually
// read or write: a backend was built AND the operator has it enabled.
//
// The single definition of that question (#1143). It used to be spelled out
// inline at every consumer — the migration gate, the stats, the cold-metadata
// sync, the query glob, two drainer paths — and orphan reconciliation was the
// one that forgot. A conjunction remembered at six call sites is not a design;
// there is now one predicate, and the only conjunction still spelled out is
// NewManager's own startup log line, which runs before there is an m to ask.
//
// What the omission did and did not cost, because the comment this replaces
// overstated it: the sweep confirms a cold copy before deleting a hot one, so
// taking an unflagged backend as proof would have had it delete the copy the
// query path was actually reading. But a disabled cold tier has no backend at
// all — cmd/arc/main.go builds one only inside "if cold.Enabled", nothing
// assigns the flag after load, and there is no reload — so the sweep met nil
// and already kept the file. The real cost was noise: it ran every cycle on
// such a node and logged an error per orphan row for work it could never do.
// The invariant is enforced here anyway, so moving construction out of that
// "if" cannot quietly turn a latent violation into a live one.
//
// config is a POINTER and is checked before Cold.Enabled is read: NewManager
// always sets it, but a partly-built manager is the shape a caller holding
// this as an interface can be handed. Nil-receiver safe for the same reason.
func (m *Manager) coldTierUsable() bool {
	return m != nil && m.coldBackend != nil && m.config != nil && m.config.Cold.Enabled
}

// PreviewMigration returns the currently indexed candidates for a manual
// filtered migration without copying, flipping metadata, or deleting files.
func (m *Manager) PreviewMigration(ctx context.Context, fromTier, toTier Tier, database, measurement string) ([]MigrationCandidate, error) {
	if m.roleGated() {
		return nil, ErrMigrationRoleGated
	}
	if m.licenseClient != nil && !m.licenseClient.CanUseTieredStorage() {
		return nil, fmt.Errorf("tiered storage license is not available")
	}
	if fromTier != TierHot || toTier != TierCold {
		return nil, fmt.Errorf("unsupported migration: %s -> %s (only hot -> cold supported)", fromTier, toTier)
	}
	if !m.coldTierUsable() {
		return nil, fmt.Errorf("cold tier is not enabled")
	}
	return m.migrator.FindCandidatesFiltered(ctx, fromTier, toTier, database, measurement)
}

// TriggerFilteredMigration runs a manual migration against an optional
// database/measurement filter. It shares the cycle guard with the scheduler
// so a manual request cannot race a scheduled migration.
func (m *Manager) TriggerFilteredMigration(ctx context.Context, fromTier, toTier Tier, database, measurement string) (MigrationResult, error) {
	if m.roleGated() {
		return MigrationResult{}, ErrMigrationRoleGated
	}
	if toTier == TierCold && m.ColdWritesBlocked() != "" {
		return MigrationResult{}, ErrColdWriteBlocked
	}
	if m.licenseClient != nil && !m.licenseClient.CanUseTieredStorage() {
		return MigrationResult{}, nil
	}
	if fromTier != TierHot || toTier != TierCold {
		return MigrationResult{}, fmt.Errorf("unsupported migration: %s -> %s (only hot -> cold supported)", fromTier, toTier)
	}
	if !m.coldTierUsable() {
		return MigrationResult{}, fmt.Errorf("cold tier is not enabled")
	}
	if !m.cycleRunning.CompareAndSwap(false, true) {
		return MigrationResult{}, ErrMigrationCycleRunning
	}
	defer m.cycleRunning.Store(false)
	m.apiOps.Add(1)
	defer m.apiOps.Done()

	return m.migrator.MigrateTierFilteredResult(ctx, fromTier, toTier, database, measurement), nil
}

// ErrColdSyncFailed reports a reconcile that did not run because the cold
// tier could not be listed: reconciling from an incomplete view could miss
// the files it exists for, and runCycle refuses for the same reason.
var ErrColdSyncFailed = errors.New("cold tier could not be listed; reconciliation did not run")

// ErrColdTierDisabled reports a reconcile on a node without a usable cold tier.
var ErrColdTierDisabled = errors.New("cold tier is not enabled on this node")

// maxReconcileWindow bounds the orphan sweep's look-back a caller may ask for.
const maxReconcileWindow = 365 * 24 * time.Hour

// Reconcile runs the migration cycle's reconciliation on demand (#1830): the
// cold metadata sync and hot scan, then the orphan sweep over files migrated
// within window (the cycle's 48 h when zero) and the manifest sweep. It
// finishes files an API-driven deployment migrated but could not release (a
// manifest update that failed), which before this only the scheduled cycle
// reached. Gated like a migration: the primary writer only, one at a time
// with any migration on this node, and only with a usable cold tier.
func (m *Manager) Reconcile(ctx context.Context, window time.Duration) (ReconcileResult, error) {
	if m.roleGated() {
		return ReconcileResult{}, ErrMigrationRoleGated
	}
	if m.ColdWritesBlocked() != "" {
		// The sweep confirms a cold copy by its metadata only, which a store
		// that will not decrypt it still answers: it must not release the
		// hot copy, the only readable one (#2079).
		return ReconcileResult{}, ErrColdWriteBlocked
	}
	if m.licenseClient != nil && !m.licenseClient.CanUseTieredStorage() {
		return ReconcileResult{}, nil
	}
	if !m.coldTierUsable() {
		return ReconcileResult{}, ErrColdTierDisabled
	}
	if window <= 0 {
		window = orphanReconcileWindow
	}
	if window > maxReconcileWindow {
		window = maxReconcileWindow
	}
	if !m.cycleRunning.CompareAndSwap(false, true) {
		return ReconcileResult{}, ErrMigrationCycleRunning
	}
	defer m.cycleRunning.Store(false)
	m.apiOps.Add(1)
	defer m.apiOps.Done()

	// The sync first: after a writer failover this node's rows for files the
	// old primary migrated still say hot until a listing flips them, and the
	// orphan sweep reads only rows that already say cold.
	scanResult, err := func() (*ScanResult, error) {
		scanCtx, cancel := context.WithTimeout(ctx, m.scanBudget())
		defer cancel()
		return m.scanTiers(scanCtx)
	}()
	if scanResult.ColdSyncFailed {
		m.logger.Warn().Err(err).Msg("Reconciliation did not run: the cold tier could not be listed")
		// What the partial sync and the scan did write still changes what
		// this node reads, as in runCycle.
		m.notifyMigrationComplete(scanResult.ColdSynced+scanResult.HotRowsWritten, 0)
		return ReconcileResult{}, ErrColdSyncFailed
	}
	if err != nil {
		m.logger.Warn().Err(err).Msg("Hot scan before reconciliation failed; reconciling with the rows the cold sync wrote")
	}
	r := m.reconcileSweeps(ctx, window)
	r.ColdSynced = scanResult.ColdSynced
	m.logger.Info().
		Int("cold_synced", r.ColdSynced).
		Int("orphans_found", r.OrphansFound).
		Int("orphans_deleted", r.OrphansDeleted).
		Int("manifest_entries_removed", r.ManifestEntriesRemoved).
		Int("errors", r.Errors).
		Dur("window", window).
		Msg("Reconciliation completed")
	m.notifyMigrationComplete(scanResult.ColdSynced+scanResult.HotRowsWritten, r.OrphansDeleted)
	return r, nil
}

// ColdTierMissing reports a cold tier that is configured on but has no
// backend on this node: its construction failed at startup (a bad endpoint,
// credentials that could not be resolved). Every cold accessor then answers
// "no cold tier", so a read would silently leave out every cold file and
// answer with the hot rows alone (#1105). The query path asks this to fail
// such a read instead.
func (m *Manager) ColdTierMissing() bool {
	return m != nil && m.config != nil && m.config.Cold.Enabled && m.coldBackend == nil
}

// HasColdFilesInRange reports whether the measurement has cold tier rows
// whose partition may hold data in [start, end]. A nil bound is open. Used
// only by the query path when ColdTierMissing, to fail exactly the reads
// that would have needed the cold tier.
func (m *Manager) HasColdFilesInRange(ctx context.Context, database, measurement string, start, end *time.Time) (bool, error) {
	return m.metadata.HasColdFilesInRange(ctx, database, measurement, start, end)
}

// HasAnyColdRowsInRange is HasColdFilesInRange counting quarantined cold rows
// too. The query path asks it before leaving out cold partitions the cold
// tier could not list (#1550).
func (m *Manager) HasAnyColdRowsInRange(ctx context.Context, database, measurement string, start, end *time.Time) (bool, error) {
	return m.metadata.HasAnyColdRowsInRange(ctx, database, measurement, start, end)
}

// GetBackendForTier returns the storage backend for a tier, or nil when this
// node has no usable one.
//
// The cold answer ANDs cold.enabled (#1143). It did not until that issue, and
// what that cost is narrower than it looks: a caller taking a non-nil answer
// as "cold is usable" WOULD have been wrong on a node that kept a cold backend
// with the flag off, but no such node exists — cmd/arc/main.go builds one only
// inside "if cold.Enabled", so disabling cold leaves this nil either way. The
// flag is ANDed here so the two cannot drift if construction ever moves.
//
// Callers that need the configured backend regardless of the flag do not
// exist; the one that looked like it did, the migration source cleanup, always
// asks for the HOT tier.
func (m *Manager) GetBackendForTier(tier Tier) storage.Backend {
	if m == nil {
		return nil
	}
	switch tier {
	case TierHot:
		return m.hotBackend
	case TierCold:
		if !m.coldTierUsable() {
			return nil
		}
		return m.coldBackend
	default:
		return m.hotBackend
	}
}

// GetMetadata returns the metadata store
func (m *Manager) GetMetadata() *MetadataStore {
	return m.metadata
}

// GetPolicies returns the policy store
func (m *Manager) GetPolicies() *PolicyStore {
	return m.policies
}

// GetConfig returns the tiered storage configuration
func (m *Manager) GetConfig() *config.TieredStorageConfig {
	return m.config
}

// GetRouter returns the tier router for query routing
func (m *Manager) GetRouter() *Router {
	return m.router
}

// RecordRewrittenFile updates tier metadata for an immutable rewrite.
// The old path is retired and the new path is recorded as hot. It is used by
// DELETE because rewritten files bypass the normal ingest/replication writers.
func (m *Manager) RecordRewrittenFile(ctx context.Context, oldPath, newPath string, sizeBytes int64) error {
	if m == nil || m.metadata == nil {
		return nil
	}
	info, err := m.parseFilePath(newPath)
	if err != nil {
		return fmt.Errorf("parse rewritten file path %q: %w", newPath, err)
	}
	if err := m.metadata.DeleteFile(ctx, oldPath); err != nil {
		return fmt.Errorf("retire rewritten source %q from tier metadata: %w", oldPath, err)
	}
	if err := m.RecordNewFile(ctx, &FileMetadata{
		Path:          newPath,
		Database:      info.Database,
		Measurement:   info.Measurement,
		PartitionTime: info.PartitionTime,
		SizeBytes:     sizeBytes,
		CreatedAt:     time.Now().UTC(),
	}); err != nil {
		return fmt.Errorf("record rewritten file %q in tier metadata: %w", newPath, err)
	}
	return nil
}

// RecordNewFile records a newly ingested file in the hot tier
func (m *Manager) RecordNewFile(ctx context.Context, file *FileMetadata) error {
	file.Tier = TierHot
	if file.CreatedAt.IsZero() {
		file.CreatedAt = time.Now().UTC()
	}
	return m.metadata.RecordFile(ctx, file)
}

// DeleteFile removes a file from tier metadata (called when file is deleted)
func (m *Manager) DeleteFile(ctx context.Context, path string) error {
	return m.metadata.DeleteFile(ctx, path)
}

// GetColdFilesForRetention returns the cold rows of one database whose
// partition starts before cutoff: every cold file that can hold a row older
// than cutoff, since a file's rows are never older than its partition start.
// The partition is only the index. Retention reads each file's max(time)
// before it deletes anything. Quarantined rows are included so retention can
// report them; it never acts on one (#758).
func (m *Manager) GetColdFilesForRetention(ctx context.Context, database string, cutoff time.Time) ([]FileMetadata, error) {
	if m == nil || m.metadata == nil {
		return nil, nil
	}
	return m.metadata.GetColdFilesForRetention(ctx, database, cutoff)
}

// RetireColdRows removes the cold rows of objects retention deleted or found
// already gone. A row that is no longer cold is left alone. Reports how many
// rows were removed; on error, how many were removed before it.
func (m *Manager) RetireColdRows(ctx context.Context, paths []string) (int, error) {
	if m == nil || m.metadata == nil {
		return 0, nil
	}
	removed := 0
	// Noted before the rows go, so a cold sync that is listing now does not
	// record them again from a listing that still shows the objects.
	m.noteColdRetired(paths)
	for _, path := range paths {
		ok, err := m.metadata.DeleteFileInTier(ctx, path, TierCold, time.Time{})
		if err != nil {
			return removed, err
		}
		if ok {
			removed++
		}
	}
	return removed, nil
}

// RevertColdRowToHot points a cold row whose cold object is gone back at the
// hot copy of the same file, as orphan reconciliation does. Deleting the row
// instead would unregister a hot file the query path still has to read.
func (m *Manager) RevertColdRowToHot(ctx context.Context, path string) error {
	if m == nil || m.metadata == nil {
		return nil
	}
	return m.metadata.UpdateTier(ctx, path, TierHot)
}

// NotifyColdFilesRemoved drops the query caches after retention or a DELETE
// removed cold objects (or retired rows whose object was already gone). A
// cached read can still name the cold tier's glob, and a glob that now matches
// nothing turns the whole read into "no files". The keys also go to
// onColdRemoved (#1728).
func (m *Manager) NotifyColdFilesRemoved(paths []string) {
	if m == nil || len(paths) == 0 {
		return
	}
	m.notifyMigrationComplete(len(paths), 0)
	m.reportColdRemoved(paths)
}

// GetStatus returns the current tiering status
func (m *Manager) GetStatus(ctx context.Context) (*StatusResponse, error) {
	status := &StatusResponse{
		Enabled:      m.config.Enabled,
		LicenseValid: m.licenseClient.CanUseTieredStorage(),
	}
	if last, at := m.LastScan(); last != nil {
		status.LastScan = last
		scannedAt := at
		status.LastScanAt = &scannedAt
	}

	if !status.LicenseValid {
		status.Reason = "license required"
		return status, nil
	}

	// Get tier stats
	tierStats, err := m.metadata.GetTierStats(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get tier stats: %w", err)
	}

	status.Tiers = make(map[string]TierStats)

	// Hot tier
	hotStats := tierStats[TierHot]
	hotStats.Enabled = true
	// The hot tier is whatever the primary storage backend is; in
	// shared-storage mode that is an object store, not local disk.
	hotStats.Backend = m.hotBackend.Type()
	status.Tiers["hot"] = hotStats

	// Cold tier
	coldStats := tierStats[TierCold]
	coldStats.Enabled = m.coldTierUsable()
	coldStats.Backend = m.config.Cold.Backend
	status.Tiers["cold"] = coldStats
	if m.config.Cold.Enabled {
		ok, reason := m.ColdMetadataAuthority()
		status.ColdMetadata = &ColdMetadataStatus{Authoritative: ok, Reason: reason}
		status.ColdMissingObjects = m.ColdMissingObjects()
	}

	quarantined, err := m.metadata.CountQuarantinedFiles(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to count quarantined files: %w", err)
	}
	status.QuarantinedFiles = quarantined

	// Scheduler status
	status.Scheduler = m.scheduler.Status()

	// Omitted entirely when nothing has ever been reported, so a standalone
	// node's status is not cluttered with three zeroes.
	if applied, dropped, failed := m.TierEventStats(); applied|dropped|failed != 0 {
		status.ReplicationEvents = &TierEventCounts{Applied: applied, Dropped: dropped, Failed: failed}
	}

	return status, nil
}

// GetEffectivePolicy returns the effective policy for a database
func (m *Manager) GetEffectivePolicy(ctx context.Context, database string) *EffectivePolicy {
	return m.policies.GetEffective(ctx, database)
}

// IsHotOnly returns true if the database should stay in hot tier only
func (m *Manager) IsHotOnly(ctx context.Context, database string) bool {
	return m.policies.IsHotOnly(ctx, database)
}

// ScanResult holds the results of a file scan operation
type ScanResult struct {
	FilesScanned    int `json:"files_scanned"`
	FilesRegistered int `json:"files_registered"`
	FilesSkipped    int `json:"files_skipped"`
	Errors          int `json:"errors"`
	// ColdSynced counts cold-tier metadata changes and redundant cold objects removed.
	// Always zero without a usable cold tier (see ScanTiers).
	ColdSynced int `json:"cold_synced"`
	// ColdSyncFailed is set when the cold sync did not finish: the cold tier
	// could not be listed, its rows could not be loaded, or the scan budget
	// ran out part way through. The hot scan still ran, but this node's tier
	// metadata may be stale until a sync completes.
	ColdSyncFailed bool `json:"cold_sync_failed,omitempty"`
	// HotRetired counts hot rows removed because their file is no longer
	// in hot storage.
	HotRetired int `json:"hot_retired"`
	// HotRowsWritten counts hot rows the walk actually inserted or changed.
	// FilesRegistered counts every hot file the walk accounted for, written
	// or not, so on a node whose rows already match its disk this is zero
	// while FilesRegistered is the file count.
	HotRowsWritten int `json:"hot_rows_written"`
	// Truncated reports that the scan ran out of budget and stopped part
	// way. The counts beside it are real but incomplete, and in particular
	// hot-row retirement runs only after the whole walk, so a scan truncated
	// in the walk has retired nothing, and one truncated in the retirement
	// itself has retired only part: stale rows for files that are gone from
	// hot storage survive to the next complete scan.
	//
	// Set on every path that can run out of budget — the cold sync, the hot
	// walk, and the retire tail, which returns no error of its own.
	Truncated bool `json:"truncated,omitempty"`
}

// ScanTiers brings this node's tier metadata in line with storage: the cold
// listing first (when a usable cold tier is configured — see
// syncColdTierMetadata), then the hot scan, whose never-downgrade guard
// (#683) must see the rows the cold pass flipped. The result is never nil,
// so a caller can act on a partial pass when the hot scan fails.
func (m *Manager) ScanTiers(ctx context.Context) (*ScanResult, error) {
	if !m.scanRunning.CompareAndSwap(false, true) {
		return &ScanResult{}, ErrScanRunning
	}
	defer m.scanRunning.Store(false)

	return m.scanTiers(ctx)
}

// defaultScanTimeout is the budget for one tier scan when no configuration
// supplies one. It matches the tiered_storage.scan_timeout default rather than
// restating it: a Manager built in a test, or the partly-built shape
// NewMetadataStore callers are handed, has no config at all, and a zero
// duration would make context.WithTimeout return an already-expired context
// that truncates every scan on its first object.
const defaultScanTimeout = 2 * time.Hour

// scanBudget is how long one scan may take. Read through here, never off the
// config struct: m.config is a pointer and nil is a supported shape.
func (m *Manager) scanBudget() time.Duration {
	if m.config != nil && m.config.ScanTimeout > 0 {
		return m.config.ScanTimeout
	}
	return defaultScanTimeout
}

// ScanBudget is scanBudget for callers outside the package: the API handler
// bounds its own scan with the same number the background paths use, read from
// the manager rather than plumbed through a constructor so a hand-built handler
// cannot carry a zero.
func (m *Manager) ScanBudget() time.Duration { return m.scanBudget() }

// defaultMigrationTimeout is the budget for one migration cycle when no
// configuration supplies one, matching the tiered_storage.migration_timeout
// default for the same reason defaultScanTimeout matches scan_timeout's.
const defaultMigrationTimeout = 2 * time.Hour

// MigrationBudget is how long one migration cycle may take, scheduled or
// triggered through the API (#1112). Read through here, never off the config
// struct, for the reason scanBudget gives; nil-safe for the same reason.
func (m *Manager) MigrationBudget() time.Duration {
	if m != nil && m.config != nil && m.config.MigrationTimeout > 0 {
		return m.config.MigrationTimeout
	}
	return defaultMigrationTimeout
}

// recordScan stores a COPY of the result. The caller keeps the pointer it
// passed and hands it to HTTP responses and callbacks; storing that pointer
// would let a later in-place annotation rewrite what this node reports as its
// last scan.
func (m *Manager) recordScan(result *ScanResult) {
	if result == nil {
		return
	}
	snapshot := *result
	m.scanStateMu.Lock()
	m.lastScan = &snapshot
	m.lastScanAt = time.Now().UTC()
	m.scanStateMu.Unlock()
}

// LastScan returns a copy of the most recent scan result and when it finished,
// or nil if this node has not scanned since it started.
func (m *Manager) LastScan() (*ScanResult, time.Time) {
	m.scanStateMu.RLock()
	defer m.scanStateMu.RUnlock()
	if m.lastScan == nil {
		return nil, time.Time{}
	}
	snapshot := *m.lastScan
	return &snapshot, m.lastScanAt
}

// loadSweepColdRows is the manifest sweep's row set; see sweepColdRows.
func (m *Manager) loadSweepColdRows(ctx context.Context) ([]FileMetadata, error) {
	if m.sweepColdRows != nil {
		return m.sweepColdRows(ctx)
	}
	return m.metadata.GetFilesInTier(ctx, TierCold)
}

// scanTiers is ScanTiers without the single-flight guard; runCycle holds its
// own. It no longer hands back cold rows: the manifest sweep loads its own,
// where it runs (#1188).
func (m *Manager) scanTiers(ctx context.Context) (*ScanResult, error) {
	result := &ScanResult{}
	var coldSyncErr error
	if m.coldTierUsable() {
		synced, err := m.syncColdTierMetadata(ctx)
		result.ColdSynced = synced
		coldSyncErr = err
		if err != nil {
			// The hot scan still matters on its own: the primary migrates
			// from hot rows and every node routes reads from them.
			result.ColdSyncFailed = true
			m.logger.Warn().Err(err).Msg("Cold tier metadata sync failed, continuing with hot scan")
		}
	}
	hot, err := m.ScanAndRegisterFiles(ctx)
	// Copy whatever the walk accounted for whether or not it finished. A
	// truncated walk returns real counts on a non-nil result, and dropping
	// them reported files_scanned 0 after a walk over tens of thousands of
	// files (#1154). HotRowsWritten was missing from this copy entirely, so
	// every consumer read zero: the cache invalidations keyed on it never
	// fired, including the one a standalone node needs on its first boot.
	if hot != nil {
		result.FilesScanned = hot.FilesScanned
		result.FilesRegistered = hot.FilesRegistered
		result.FilesSkipped = hot.FilesSkipped
		result.HotRetired = hot.HotRetired
		result.HotRowsWritten = hot.HotRowsWritten
		result.Errors = hot.Errors
		if hot.Truncated {
			result.Truncated = true
		}
	}
	// A budget that expired anywhere in the scan is a truncation, including
	// in the cold sync above, whose error this function deliberately folds
	// into ColdSyncFailed so the hot scan still runs.
	if isBudgetExpiry(err) || isBudgetExpiry(coldSyncErr) {
		result.Truncated = true
	}
	m.recordScan(result)
	if err != nil {
		return result, err
	}
	return result, nil
}

// isBudgetExpiry reports whether err is a scan that ran out of time or was
// cancelled, rather than a scan that failed on its own terms.
func isBudgetExpiry(err error) bool {
	return errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled)
}

const coldTierMetadataBatchSize = 1000

// syncColdTierMetadata makes this node's metadata reflect what is in cold
// storage. In a gated cluster — shared storage, or per-node storage with
// file replication — only the primary writer migrates, but the query layer
// routes each node from its OWN SQLite (buildMultiTierReadParquet includes
// the cold tier only for measurements with a cold row here), so a node that
// never migrated would never read the cold tier. Listing cold and recording
// what is there is how every node — readers included — learns about the
// primary's moves, and how a newly elected primary stops treating
// already-migrated files as candidates.
//
// Rows are normally only added or flipped to cold. A cold row whose object is
// gone is left to the primary on a standalone node or the primary writer,
// whose DELETE and retention runs retire it, and is reported there (#1551).
// On a cluster reader, nothing else ever would: it is pointed back at a hot
// copy that the manifest still lists, or retired when neither copy exists
// (#1563, cold_retire_reader.go). Neither can act on an object that is
// mid-move, because every cold writer writes the object before the row and
// both re-check the object at the moment they act. Redundant cold objects are
// removed only when this node is the primary and the metadata row is still
// hot.
// Returns how many rows changed.
//
// Rows are written in transactions of coldTierMetadataBatchSize, and the tier
// cache is invalidated once per database/measurement per committed batch
// (#1188). One write — and one invalidation — per object was a burst on
// exactly the case this sync exists for, a restored or lost arc.db, where
// every object in the bucket is unseen: each invalidation bumps the
// process-wide generation and discards every concurrent tier-cache fill.
func (m *Manager) syncColdTierMetadata(ctx context.Context) (int, error) {
	// Read before the listing: a marking after this point may concern objects
	// the listing snapshot does not hold (#1550).
	authGen := m.coldAuth.gen.Load()
	// notRecorded counts listed objects this sync left without a row: a row
	// write that failed, or a hot-only object whose hot copy could not be
	// checked. Either keeps cold rows marked incomplete.
	notRecorded := 0
	var notRecordedSample []string
	noteNotRecorded := func(path string) {
		notRecorded++
		if len(notRecordedSample) < 5 {
			notRecordedSample = append(notRecordedSample, path)
		}
	}
	lister, ok := m.coldBackend.(storage.ObjectLister)
	if !ok {
		return 0, fmt.Errorf("cold backend does not support ListObjects")
	}
	// Decided before the listing: only a listing that started after the
	// cold mark's fence may seed it (#1552).
	seed := m.beginColdMarkSeed()
	// Taken before the listing: a cold removal that overlaps this sync (a
	// DELETE, retention, a re-home job) deletes an object this listing may
	// still show, and retires its row before the rows are read below. The
	// object would look like "listed, no row" and be recorded again, as a
	// cold row with no object: reported lost, though nothing was (#1825).
	// Rows retired from here on are not recorded by this sync
	// (dropRetiredSince).
	listingStarted := time.Now()
	objects, err := lister.ListObjects(ctx, "")
	if err != nil {
		return 0, fmt.Errorf("failed to list cold objects: %w", err)
	}
	if seed != nil {
		for _, obj := range objects {
			if first, _, _ := strings.Cut(obj.Path, "/"); !storage.IsReservedRootDir(first) {
				seed.note(m, obj.Path)
			}
		}
	}

	// One query for the cold row set, as the hot scan does. Skipping rows
	// that are already cold is what keeps this pass from writing at all in
	// steady state: every write invalidates the tier cache a query-serving
	// node is using. Paths and sizes only, and without quarantined rows: a
	// quarantined row's key is one no backend will list (#758), so it would
	// show up as "missing" on every node, every cycle.
	unseen, err := m.metadata.ColdFilePathsAndSizes(ctx, TierCold)
	if err != nil {
		return 0, fmt.Errorf("failed to load cold tier paths: %w", err)
	}
	// The measurements this node holds cold rows for, taken before unseen is
	// whittled down: a query reads their cold tier through the glob
	// db/measurement/**/*.parquet, so an object under one of them that this
	// sync cannot parse is cold data with no row (#1550).
	coldScopes := make(map[string]struct{})
	// Cold rows per scope, for the share a reader's retirement takes (#1563).
	coldRowsByScope := make(map[string]int)
	for path := range unseen {
		if scope, ok := measurementScope(path); ok {
			coldScopes[scope] = struct{}{}
			coldRowsByScope[scope]++
		}
	}
	cleaned := m.cleanupHotOnlyColdCopies(ctx, objects, unseen)
	for path := range cleaned {
		delete(unseen, path)
	}

	synced := 0
	quarantined := 0
	batch := make([]FileMetadata, 0, coldTierMetadataBatchSize)
	// flushBatch writes the staged rows in one transaction and invalidates
	// the tier cache for what it wrote before returning, on every path —
	// including a context error part way through the per-row fallback.
	// Per flush rather than once at the end: a query whose tier-cache fill
	// read before this batch committed and stored after it would otherwise
	// keep the pre-sync tier set until the whole walk finished.
	flushBatch := func() error {
		if len(batch) == 0 {
			return nil
		}
		touched := make(map[tierCacheScope]struct{})
		defer m.metadata.invalidateTierCacheScopes(touched)
		defer func() { batch = batch[:0] }()

		// A file whose cold row was retired since the listing began was
		// removed under it (a DELETE, retention, a re-home job): the listing
		// may still show it, and it must not be recorded again.
		if kept := m.dropRetiredSince(batch, listingStarted); len(kept) != len(batch) {
			batch = kept
			if len(batch) == 0 {
				return nil
			}
		}

		notWritten, batchScopes, err := m.metadata.recordColdFilesBatch(ctx, batch, time.Time{})
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}
			// Preserve the former per-file error handling if one bad row makes
			// an atomic batch fail: record the rest and report only that row.
			// A failed row is logged and skipped, as before batching; it does
			// not fail the sync, which would halt this cycle's migration.
			m.logger.Warn().Int("files", len(batch)).Err(err).Msg("Failed to record cold file batch, retrying files individually")
			for _, file := range batch {
				if err := ctx.Err(); err != nil {
					return err
				}
				migratedAt := time.Time{}
				if file.MigratedAt != nil {
					migratedAt = *file.MigratedAt
				}
				wrote, err := m.metadata.recordColdFile(ctx, &file, migratedAt)
				if err != nil {
					if ctxErr := ctx.Err(); ctxErr != nil {
						return ctxErr
					}
					m.logger.Warn().Str("path", file.Path).Err(err).Msg("Failed to record cold file, skipping")
					noteNotRecorded(file.Path)
					continue
				}
				if !wrote {
					quarantined++
					continue
				}
				touched[tierCacheScope{database: file.Database, measurement: file.Measurement}] = struct{}{}
				synced++
				if m.afterColdFallbackRow != nil {
					m.afterColdFallbackRow()
				}
			}
			return nil
		}
		for scope := range batchScopes {
			touched[scope] = struct{}{}
		}
		var quarantinedPaths map[string]struct{}
		if len(notWritten) > 0 {
			quarantinedPaths = make(map[string]struct{}, len(notWritten))
			for _, path := range notWritten {
				quarantinedPaths[path] = struct{}{}
			}
		}
		for _, file := range batch {
			if _, ok := quarantinedPaths[file.Path]; ok {
				// Quarantined (#1086 stage C added that guard). The row is
				// already the record that this key is unusable, and before the
				// guard every cycle re-upserted it for as long as the listing
				// kept returning the object. Not counted as synced.
				quarantined++
				continue
			}
			synced++
		}
		return nil
	}

	unparseable := 0
	var unparsedScoped []string
	for _, obj := range objects {
		// Past the deadline every remaining upsert would fail; stop with what
		// was recorded — at most one staged batch is dropped, and the next
		// cycle re-discovers it.
		if err := ctx.Err(); err != nil {
			return synced, err
		}
		if _, ok := cleaned[obj.Path]; ok {
			synced++
			continue
		}
		if !strings.HasSuffix(obj.Path, ".parquet") {
			continue
		}
		if first, _, _ := strings.Cut(obj.Path, "/"); storage.IsReservedRootDir(first) {
			continue
		}
		if _, ok := unseen[obj.Path]; ok {
			delete(unseen, obj.Path)
			continue
		}
		info, err := m.parseFilePath(obj.Path)
		if err == nil {
			coldScopes[info.Database+"/"+info.Measurement] = struct{}{}
		}
		if err != nil {
			// Counted, not logged per file: a cold bucket shared with
			// something else (an Iceberg warehouse, say) would fire on
			// every object, every cycle.
			unparseable++
			// Under a measurement with cold rows, though, the glob a read
			// falls back to (no range, end-only, path cap) matches it, and
			// the rows cannot vouch for it. Decided after the loop, once
			// this sync's own rows are in coldScopes too.
			if _, ok := measurementScope(obj.Path); ok {
				unparsedScoped = append(unparsedScoped, obj.Path)
			}
			continue
		}
		// A cold object for a hot-only database is queryable only when its
		// hot copy is absent. Preserve the current behavior for unregistered
		// objects too: cold sync runs before the hot scan, so this row may not
		// exist yet even when the hot copy is present.
		if m.IsHotOnly(ctx, info.Database) {
			if present, existsErr := m.hotBackend.Exists(ctx, obj.Path); existsErr != nil || present {
				if existsErr != nil {
					m.logger.Warn().Err(existsErr).Str("path", obj.Path).Msg("Could not verify local hot copy for a hot-only cold object; preserving it")
					noteNotRecorded(obj.Path)
				}
				delete(unseen, obj.Path)
				continue
			}
		}
		file := &FileMetadata{
			Path:          obj.Path,
			Database:      info.Database,
			Measurement:   info.Measurement,
			PartitionTime: info.PartitionTime,
			SizeBytes:     obj.Size,
			CreatedAt:     obj.LastModified,
		}
		migratedAt := obj.LastModified
		if migratedAt.IsZero() {
			migratedAt = time.Now()
		}
		file.Tier = TierCold
		file.MigratedAt = &migratedAt
		batch = append(batch, *file)
		if len(batch) == coldTierMetadataBatchSize {
			if err := flushBatch(); err != nil {
				return synced, err
			}
		}
	}
	if err := flushBatch(); err != nil {
		return synced, err
	}
	// Arc's reserved roots (the startup write check's probe, #2079) are not
	// cold data: a listing holding only those is an empty store to the
	// reader-retire guard, which reads "empty" as "the wrong store".
	objectCount := 0
	for _, o := range objects {
		if root, _, _ := strings.Cut(o.Path, "/"); !storage.IsReservedRootDir(root) {
			objectCount++
		}
	}
	objects = nil
	cleaned = nil

	for _, path := range unparsedScoped {
		scope, _ := measurementScope(path)
		if _, tiered := coldScopes[scope]; tiered {
			noteNotRecorded(path)
		}
	}

	// A reader may have recorded a listed cold object before the primary
	// removed it. Revert that stale row only after this node has the hot copy;
	// checking only missing cold objects avoids HEADs for steady-state rows.
	// unseen now holds exactly those: every listed path was deleted from it
	// above, and it never held a quarantined row. The database is the key's
	// first segment, as every writer of a tier row lays it out.
	//
	// For every database on a cluster reader, not only hot-only ones (#1563).
	// A row lands here with its hot path still in the manifest when the
	// primary rolled a move back before unlinking the hot copy: a compaction
	// took the file over (dropTakenOver), a copy failed and was cleaned up,
	// or it stopped between the flip and the unlink. Nothing tells a reader,
	// which then refused its own hot registration over the cold row, and a
	// measurement whose only hot file it was lost its hot glob there. During
	// a migration the cold object exists, so the row is not in unseen; after
	// a completed one the manifest entry is gone, so the size match below
	// fails and the row is left to retirement.
	for path, size := range unseen {
		database, _, _ := strings.Cut(path, "/")
		if !m.roleGated() && !m.IsHotOnly(ctx, database) {
			continue
		}
		if m.manifest != nil {
			if want, ok := m.manifest.ManifestEntry(path); !ok || want != size {
				continue
			}
		}
		hotExists, err := m.hotBackend.Exists(ctx, path)
		if err != nil {
			m.logger.Warn().Err(err).Str("path", path).Msg("Could not verify hot replica for missing hot-only cold object")
			continue
		}
		if !hotExists {
			continue
		}
		updated, err := m.metadata.UpdateTierIfCurrent(ctx, path, TierCold, TierHot)
		if err != nil {
			m.logger.Warn().Err(err).Str("path", path).Msg("Could not restore hot-only metadata for replicated file")
			continue
		}
		if updated {
			delete(unseen, path)
			synced++
		}
	}

	// A cluster reader retires what the primary removed (#1563).
	if len(unseen) > 0 && m.roleGated() {
		if ok, why := m.readerRetireAllowed(authGen, objectCount); !ok {
			m.logger.Warn().Int("rows", len(unseen)).Str("reason", why).
				Msg("Cold tier rows have no object in cold storage; not retiring them on this reader")
		} else {
			res := m.retireUnseenColdRows(ctx, unseen)
			synced += res.retired
			switch {
			case res.retired > 0:
				m.logger.Info().Int("retired", res.retired).Strs("sample", res.sample).
					Int("left", len(unseen)).Int("unchecked", res.unchecked).Int("failed", res.failed).
					Msg("Retired cold tier rows whose cold object and hot copy are both gone (removed by the primary, or outside Arc); rows left are retried by the next cold sync")
			case res.unchecked > 0 || res.failed > 0:
				m.logger.Warn().Int("unchecked", res.unchecked).Int("failed", res.failed).
					Msg("Could not check or retire cold tier rows whose object is gone; the next cold sync tries again")
			}
			for scope, n := range res.byScope {
				if total := coldRowsByScope[scope]; total > 0 && 2*n > total {
					m.logger.Warn().Str("scope", scope).Int("retired", n).Int("cold_rows", total).
						Msg("This sync retired more than half of a measurement's cold rows. Expected after a large DELETE or retention run on the primary; otherwise check for a bucket lifecycle/expiry rule or deletes outside Arc on the cold prefix")
				}
			}
		}
	}
	if len(unseen) > 0 {
		sample := make([]string, 0, 5)
		for p := range unseen {
			if len(sample) == cap(sample) {
				break
			}
			sample = append(sample, p)
		}
		m.logger.Warn().
			Int("count", len(unseen)).
			Strs("sample", sample).
			Msg("Cold tier rows have no object in cold storage; left as-is (a hot copy, if any, is still read). A cluster reader retires those with no hot copy once it can confirm both are gone")
	}
	m.checkMissingColdObjects(ctx, unseen)
	seed.finish(ctx, m)

	// Debug: the cycle summary already reports cold_synced.
	m.logger.Debug().
		Int("objects", objectCount).
		Int("synced", synced).
		Int("unparseable", unparseable).
		Int("quarantined_skipped", quarantined).
		Int("not_recorded", notRecorded).
		Msg("Cold tier metadata sync completed")
	m.coldSyncCompleted(authGen, notRecorded, notRecordedSample)
	return synced, nil
}

// cleanupHotOnlyColdCopies removes cold objects only when the primary still
// has a hot metadata row and copy. It uses the already-fetched cold listing,
// so recovery does not depend on migration history surviving a failover.
func (m *Manager) cleanupHotOnlyColdCopies(ctx context.Context, objects []storage.ObjectInfo, coldRows map[string]int64) map[string]struct{} {
	cleaned := make(map[string]struct{})
	if m.roleGated() || m.coldBackend == nil {
		return cleaned
	}
	for _, object := range objects {
		if err := ctx.Err(); err != nil {
			break
		}
		if first, _, _ := strings.Cut(object.Path, "/"); storage.IsReservedRootDir(first) {
			continue
		}
		// A cold row belongs to the orphan/reconciliation paths. Avoid a hot
		// store HEAD for it; only the failed-flip state is eligible here.
		if _, exists := coldRows[object.Path]; exists || !strings.HasSuffix(object.Path, ".parquet") {
			continue
		}
		info, err := m.parseFilePath(object.Path)
		if err != nil || !m.IsHotOnly(ctx, info.Database) {
			continue
		}
		file, err := m.metadata.GetFile(ctx, object.Path)
		if err != nil {
			m.logger.Warn().Err(err).Str("path", object.Path).Msg("Could not inspect hot-only migration copy; preserving it")
			continue
		}
		if file == nil || file.Tier != TierHot || file.Database != info.Database || file.QuarantinedAt != nil || file.SizeBytes != object.Size || m.heldElsewhere(file.Path) {
			continue
		}
		if m.manifest != nil {
			if size, ok := m.manifest.ManifestEntry(file.Path); !ok || size != file.SizeBytes {
				continue
			}
		}
		hotExists, err := m.hotBackend.Exists(ctx, file.Path)
		if err != nil {
			m.logger.Warn().Err(err).Str("path", file.Path).Msg("Could not verify hot copy for hot-only cold object; preserving it")
			continue
		}
		if !hotExists || !m.IsHotOnly(ctx, info.Database) || m.roleGated() || m.heldElsewhere(file.Path) {
			continue
		}
		// runCycle holds cycleRunning across this pass, so migration cannot
		// change the hot metadata row between this check and the cold delete.
		if err := m.coldBackend.Delete(ctx, object.Path); err != nil {
			m.logger.Warn().Err(err).Str("path", object.Path).Msg("Could not remove redundant hot-only cold object; retrying next cycle")
			continue
		}
		if size, err := m.coldBackend.StatFile(ctx, object.Path); err != nil || size >= 0 {
			m.logger.Warn().Err(err).Str("path", object.Path).Msg("Could not verify removal of redundant hot-only cold object; retrying next cycle")
			continue
		}
		cleaned[object.Path] = struct{}{}
		m.logger.Info().Str("path", object.Path).Str("database", info.Database).Msg("Removed redundant cold copy for a hot-only database")
	}
	return cleaned
}

// ScanAndRegisterFiles scans the hot tier storage and registers all existing parquet files
// Path format: {database}/{measurement}/{year}/{month}/{day}/{hour}/{filename}.parquet
func (m *Manager) ScanAndRegisterFiles(ctx context.Context) (*ScanResult, error) {
	result := &ScanResult{}

	// Check if hot backend supports ListObjects
	objectLister, ok := m.hotBackend.(storage.ObjectLister)
	if !ok {
		return nil, fmt.Errorf("hot backend does not support ListObjects")
	}

	m.logger.Info().Msg("Starting file scan for tiering registration")

	// List all objects in the storage root
	listStart := time.Now()
	objects, err := objectLister.ListObjects(ctx, "")
	if err != nil {
		return nil, fmt.Errorf("failed to list objects: %w", err)
	}

	// One query for the cold path set instead of a point lookup per scanned
	// file: the scan walks every hot file, while the cold set holds only
	// migrated daily files. Fail the scan on error rather than risk the
	// downgrade the check exists to prevent.
	coldFiles, err := m.metadata.GetFilesInTier(ctx, TierCold)
	if err != nil {
		return nil, fmt.Errorf("failed to load cold tier paths: %w", err)
	}
	// Measurements whose rows this walk actually changed. Invalidating the
	// tier cache per file would bump the process-wide generation once per
	// file, and every bump makes concurrent GetTiersForMeasurement fills
	// discard their result — so a first scan of a large node would leave the
	// query path re-running SELECT DISTINCT tier for its whole duration.
	touched := make(map[string][2]string)

	coldPaths := make(map[string]bool, len(coldFiles))
	for _, f := range coldFiles {
		coldPaths[f.Path] = true
	}

	for _, obj := range objects {
		// Only process parquet files
		if !strings.HasSuffix(obj.Path, ".parquet") {
			continue
		}
		// Reserved roots hold Arc's own state (_schema anchors are Parquet
		// but never tiered data); not a parse error.
		if first, _, _ := strings.Cut(obj.Path, "/"); storage.IsReservedRootDir(first) {
			continue
		}

		if err := ctx.Err(); err != nil {
			// Cancelled — the shutdown hook, or the scan's own deadline.
			// Every write from here on would fail and log once per remaining
			// file, and a partial walk must not reach retireVanishedHotRows.
			//
			// Returning from inside the loop skips the batched invalidation
			// below, so do it here: the rows written before this point are
			// real, and leaving the tier cache on its pre-scan answer makes
			// the query path contradict the database it just wrote (#1154).
			result.Truncated = true
			for _, dm := range touched {
				m.metadata.invalidateTierCache(dm[0], dm[1])
			}
			return result, err
		}

		result.FilesScanned++

		// Parse the path to extract database, measurement, and partition time
		// Format: {database}/{measurement}/{year}/{month}/{day}/{hour}/{filename}.parquet
		fileInfo, err := m.parseFilePath(obj.Path)
		if err != nil {
			m.logger.Warn().
				Str("path", obj.Path).
				Err(err).
				Msg("Failed to parse file path, skipping")
			result.Errors++
			continue
		}

		// Never downgrade a cold row back to hot (#683): the scan lists the
		// HOT backend, and a hot file whose row already says cold is exactly
		// the orphan that ReconcileOrphanedFiles deletes after a failed
		// post-migration cleanup. Re-registering it as hot would reset
		// migrated_at, hide it from reconciliation, and re-upload it to cold
		// every cycle.
		//
		// coldPaths is a snapshot taken before the walk, so it answers for
		// the rows that existed when the scan started. The write below is
		// conditional on the stored tier for the rest: the replication
		// drainer flips rows to cold while this walk is in progress, and an
		// unconditional upsert would undo those — permanently, since nothing
		// reverts a cold row and retireVanishedHotRows skips any path in this
		// same stale listing.
		if coldPaths[obj.Path] {
			result.FilesSkipped++
			continue
		}

		// Create file metadata
		file := &FileMetadata{
			Path:          obj.Path,
			Database:      fileInfo.Database,
			Measurement:   fileInfo.Measurement,
			PartitionTime: fileInfo.PartitionTime,
			Tier:          TierHot,
			SizeBytes:     obj.Size,
			CreatedAt:     obj.LastModified,
		}

		// Conditional on the stored row still being hot, and silent when the
		// row is already what it would write — so a steady-state rescan does
		// no writes at all, and invalidates no cache entries.
		wrote, err := m.metadata.recordHotFileIfNotCold(ctx, file)
		if err != nil {
			m.logger.Warn().
				Str("path", obj.Path).
				Err(err).
				Msg("Failed to record file, skipping")
			result.Errors++
			continue
		}
		if wrote {
			touched[fileInfo.Database+"\x00"+fileInfo.Measurement] = [2]string{fileInfo.Database, fileInfo.Measurement}
			result.HotRowsWritten++
		}

		result.FilesRegistered++

		// Log progress every 100 files
		if result.FilesScanned%100 == 0 {
			m.logger.Info().
				Int("scanned", result.FilesScanned).
				Int("registered", result.FilesRegistered).
				Msg("Scan progress")
		}
	}

	// One invalidation per measurement the walk changed, after the walk.
	for _, dm := range touched {
		m.metadata.invalidateTierCache(dm[0], dm[1])
	}

	result.HotRetired = m.retireVanishedHotRows(ctx, objects, listStart, result)

	m.logScanOutcome(result)
	return result, nil
}

// logScanOutcome reports a finished walk. Split out because the decision it
// makes is the testable part: the retirement pass returns a count and no
// error, so a truncation in its tail arrives here with err nil, and calling
// that "completed" is the success-with-the-wrong-answer shape #1154 is about
// — the walk ran, but stale hot rows were left behind.
func (m *Manager) logScanOutcome(result *ScanResult) {
	event := m.logger.Info()
	msg := "File scan completed"
	if result.Truncated {
		event = m.logger.Warn()
		msg = "File scan ran out of budget and stopped part way; stale hot rows were not all retired"
	}
	event.
		Int("scanned", result.FilesScanned).
		Int("registered", result.FilesRegistered).
		Int("skipped", result.FilesSkipped).
		Int("retired", result.HotRetired).
		Int("errors", result.Errors).
		Msg(msg)
}

// retireVanishedHotRowMargin is how recently a hot row may have been created
// and still be judged by a listing: a file flushed just before the listing
// began may not be visible to it yet, and one flushed during the scan
// registers after it. Neither is stale.
const retireVanishedHotRowMargin = 5 * time.Minute

// retireVanishedHotRows removes hot rows whose file the listing did not
// return — compaction consumed it, retention or an operator removed it. A
// stale hot row keeps the hot tier in every multi-tier read of its
// measurement, and once the tier's glob matches nothing the whole read
// comes back empty; it also keeps the tier counts wrong and lets
// FindCandidates select a file that is not there. Cold rows are never
// touched (#683) and quarantined rows keep their record (#758). Returns
// how many rows were retired.
//
// The hot rows are read a page at a time (hotRowsPage). Afterwards a WAL file
// far larger than the autocheckpoint keeps it (one an earlier version grew)
// is truncated (truncateTierWAL).
func (m *Manager) retireVanishedHotRows(ctx context.Context, objects []storage.ObjectInfo, listStart time.Time, result *ScanResult) int {
	seen := make(map[string]bool, len(objects))
	for _, obj := range objects {
		seen[obj.Path] = true
	}
	cutoff := listStart.Add(-retireVanishedHotRowMargin)
	retired := 0
	defer m.truncateTierWAL(&retired)
	var afterID int64
	for {
		page, err := m.metadata.hotRowsPage(ctx, afterID, retireHotRowsPage)
		if err != nil {
			// A budget that expired here is a truncation, not a database
			// failure: without the flag the scan reports Errors++ and still
			// returns a nil error, so it reads as a complete scan that had a
			// hiccup rather than one that never retired anything (#1154).
			if isBudgetExpiry(err) {
				result.Truncated = true
			}
			m.logger.Warn().Err(err).Msg("Failed to load hot rows; stale rows are retried next scan")
			result.Errors++
			return retired
		}
		if len(page) == 0 {
			return retired
		}
		afterID = page[len(page)-1].ID
		if done := m.retireStaleInPage(ctx, page, seen, cutoff, result, &retired); done {
			return retired
		}
	}
}

// retireHotRowsPage is how many hot rows the stale-row walk reads at a time.
var retireHotRowsPage = 10000 // a var for tests only

// truncateWALAboveBytes is the WAL file size above which the stale-row walk
// truncates it. SQLite's autocheckpoint keeps the file near 4 MB, so only a
// WAL an earlier version grew (deleteReturningScope) is ever this large.
var truncateWALAboveBytes int64 = 64 << 20 // a var for tests only

// truncateTierWAL truncates the tier store's WAL file when it is larger than
// truncateWALAboveBytes. Only logged: the walk already did its work, and a
// checkpoint a reader blocks (busy) is tried again after the next walk.
func (m *Manager) truncateTierWAL(retired *int) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	size, err := m.metadata.walFileBytes(ctx)
	if err != nil {
		m.logger.Debug().Err(err).Msg("Could not read the tier metadata WAL size")
		return
	}
	if size <= truncateWALAboveBytes {
		return
	}
	busy, logFrames, checkpointed, err := m.metadata.truncateWAL(ctx)
	if err != nil || busy != 0 {
		m.logger.Warn().Err(err).Int64("wal_bytes", size).Int("busy", busy).Int("log_frames", logFrames).
			Msg("Could not truncate the tier metadata WAL; tried again after the next tier scan")
		return
	}
	m.logger.Info().Int64("wal_bytes_before", size).Int("checkpointed_frames", checkpointed).Int("retired", *retired).
		Msg("Truncated the tier metadata WAL")
}

// retireStaleInPage retires the stale rows of one page. done reports that the
// walk must stop (the budget ran out).
func (m *Manager) retireStaleInPage(ctx context.Context, page []FileMetadata, seen map[string]bool, cutoff time.Time, result *ScanResult, retired *int) (done bool) {
	for _, row := range page {
		if seen[row.Path] || row.QuarantinedAt != nil || !row.CreatedAt.Before(cutoff) {
			continue
		}
		if err := ctx.Err(); err != nil {
			// This exit returns a count and no error, so without the flag
			// the caller logs "File scan completed" and the endpoint
			// answers 200 on a scan that retired only part of what it
			// should have (#1154). result is the same object the caller
			// reads.
			//
			// Reaching here needs the budget to expire BETWEEN this
			// page's load and this check, which no test can arrange without a
			// seam; the page-load failure path is the covered one. Kept
			// because a budget that expires mid-loop is the likelier case
			// on a node with many stale rows, one StatFile each.
			result.Truncated = true
			return true
		}
		// Tier-conditional: a row that changed tier since the listing is
		// not ours to remove.
		// Confirm the file really is gone, now, rather than trusting the
		// listing this decision came from. Between that listing and here the
		// replication drainer can have pulled the path back and re-registered
		// it — and re-registration keeps the row's original created_at, so
		// neither the margin above nor an age condition on the delete can
		// tell the refreshed row from the stale one. Retiring it anyway
		// leaves a file on disk with no hot row, which costs its measurement
		// the local glob entirely once its other rows are cold.
		//
		// One stat per row judged stale, not per file scanned: a steady-state
		// node reaches this loop with nothing to retire.
		n, statErr := m.hotBackend.StatFile(ctx, row.Path)
		if statErr != nil {
			// The stat confirmed nothing, so the listing is not enough on its
			// own. Keep the row: one kept a scan too long costs an empty glob,
			// one retired for a file still on disk costs the measurement its
			// local reads once its other rows are cold.
			m.logger.Warn().Err(statErr).Str("path", row.Path).Msg("Could not confirm a vanished hot file is gone; keeping its row for the next scan")
			result.Errors++
			continue
		}
		if n >= 0 {
			continue
		}

		// createdBefore as a second condition, for the case the stat cannot
		// see: a row the drainer deleted and a later pull re-INSERTED carries
		// a fresh created_at, and this decision was not taken about that row.
		removed, err := m.metadata.DeleteFileInTier(ctx, row.Path, TierHot, cutoff)
		if err != nil {
			m.logger.Warn().Err(err).Str("path", row.Path).Msg("Failed to retire hot row for a vanished file")
			result.Errors++
			continue
		}
		if removed {
			*retired++
		}
	}
	return false
}

// filePathInfo holds parsed information from a file path
type filePathInfo struct {
	Database      string
	Measurement   string
	PartitionTime time.Time
	// SpokeNamespaced marks a path with an extra edge-sync namespace level
	// ({spoke}/{db}/{meas}/...). Such files register for visibility but are
	// gated out of cold migration until receipt-aware handling exists (#687).
	SpokeNamespaced bool
}

// parseFilePath parses a storage path to extract database, measurement, and
// partition time. Accepted shapes (hour- and day-level, plain and
// spoke-namespaced): {db}/{meas}/Y/M/D[/H]/{file}.parquet and
// {spoke}/{db}/{meas}/Y/M/D[/H]/{file}.parquet.
func (m *Manager) parseFilePath(path string) (*filePathInfo, error) {
	// Normalize path separators
	path = filepath.ToSlash(path)
	parts := strings.Split(path, "/")

	// Parse by TAIL shape, not absolute segment counts (#619 precedent:
	// compaction's isHourLevelFile) — a spoke-namespace pseudo-database adds
	// a path level, so hour-level files have 7 parts plain and 8 under a
	// spoke, day-level 6 and 7. Validation thresholds mirror
	// internal/compaction/daily.go isHourLevelFile; keep them in sync.
	//   hour-level tail: {year}/{month}/{day}/{hour}/{file}.parquet
	//   day-level tail:  {year}/{month}/{day}/{file}.parquet
	validDate := func(y, mo, d string) (time.Time, bool) {
		yn, err := strconv.Atoi(y)
		if err != nil || len(y) != 4 || yn < 1970 {
			return time.Time{}, false
		}
		mn, err := strconv.Atoi(mo)
		if err != nil || mn < 1 || mn > 12 {
			return time.Time{}, false
		}
		dn, err := strconv.Atoi(d)
		if err != nil || dn < 1 || dn > 31 {
			return time.Time{}, false
		}
		return time.Date(yn, time.Month(mn), dn, 0, 0, 0, 0, time.UTC), true
	}

	var partitionTime time.Time
	var prefix []string
	n := len(parts)
	if n >= 7 {
		if day, ok := validDate(parts[n-5], parts[n-4], parts[n-3]); ok {
			if hn, err := strconv.Atoi(parts[n-2]); err == nil && hn >= 0 && hn <= 23 {
				partitionTime = day.Add(time.Duration(hn) * time.Hour)
				prefix = parts[:n-5]
			}
		}
	}
	if prefix == nil && n >= 6 {
		if day, ok := validDate(parts[n-4], parts[n-3], parts[n-2]); ok {
			// Day-level files carry no hour segment; their partition time is
			// the start of the day, matching hourly rows' hour-start convention.
			partitionTime = day
			prefix = parts[:n-4]
		}
	}
	if prefix == nil {
		return nil, fmt.Errorf("no year/month/day[/hour] partition tail in path: %s", path)
	}

	// The prefix is {database}/{measurement} (2 parts) or a spoke namespace
	// {spoke}/{db}/{measurement} (3 parts). For spoke files, register
	// (database=spoke, measurement=spoke-db): that is the split the QUERY
	// layer produces for spoke data (FROM "rocket-01".telemetry globs
	// rocket-01/telemetry/**), so tier metadata stays query-visible. Deeper
	// nesting is not a feature (edge-sync forbids relaying); reject it.
	var database, measurement string
	spokeNamespaced := false
	switch len(prefix) {
	case 2:
		database, measurement = prefix[0], prefix[1]
	case 3:
		database, measurement = prefix[0], prefix[1]
		spokeNamespaced = true
	default:
		return nil, fmt.Errorf("unsupported path depth (%d prefix segments): %s", len(prefix), path)
	}

	// Validate no path traversal in database or measurement names
	if strings.Contains(database, "..") || strings.ContainsAny(database, "\\") {
		return nil, fmt.Errorf("invalid database name in path: %s", database)
	}
	if strings.Contains(measurement, "..") || strings.ContainsAny(measurement, "\\") {
		return nil, fmt.Errorf("invalid measurement name in path: %s", measurement)
	}

	return &filePathInfo{
		Database:        database,
		Measurement:     measurement,
		PartitionTime:   partitionTime,
		SpokeNamespaced: spokeNamespaced,
	}, nil
}

// measurementScope is a storage key's "database/measurement" prefix, the
// first two path segments, when the key has more segments under them.
func measurementScope(path string) (string, bool) {
	db, rest, ok := strings.Cut(path, "/")
	if !ok || db == "" {
		return "", false
	}
	measurement, tail, ok := strings.Cut(rest, "/")
	if !ok || measurement == "" || tail == "" {
		return "", false
	}
	return db + "/" + measurement, true
}
