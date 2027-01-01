package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"github.com/google/uuid"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"

	"github.com/basekick-labs/arc/internal/api"
	"github.com/basekick-labs/arc/internal/audit"
	"github.com/basekick-labs/arc/internal/auth"
	"github.com/basekick-labs/arc/internal/backup"
	"github.com/basekick-labs/arc/internal/cluster"
	clusterraft "github.com/basekick-labs/arc/internal/cluster/raft"
	"github.com/basekick-labs/arc/internal/cluster/security"
	"github.com/basekick-labs/arc/internal/compaction"
	"github.com/basekick-labs/arc/internal/config"
	"github.com/basekick-labs/arc/internal/credscrub"
	"github.com/basekick-labs/arc/internal/database"
	"github.com/basekick-labs/arc/internal/edgesync"
	"github.com/basekick-labs/arc/internal/fieldschema"
	"github.com/basekick-labs/arc/internal/fips"
	"github.com/basekick-labs/arc/internal/governance"
	"github.com/basekick-labs/arc/internal/iceberg"
	"github.com/basekick-labs/arc/internal/ingest"
	"github.com/basekick-labs/arc/internal/license"
	"github.com/basekick-labs/arc/internal/logger"
	"github.com/basekick-labs/arc/internal/metrics"
	"github.com/basekick-labs/arc/internal/mqtt"
	"github.com/basekick-labs/arc/internal/queryregistry"
	"github.com/basekick-labs/arc/internal/reconciliation"
	"github.com/basekick-labs/arc/internal/rehome"
	"github.com/basekick-labs/arc/internal/scheduler"
	"github.com/basekick-labs/arc/internal/shutdown"
	"github.com/basekick-labs/arc/internal/storage"
	"github.com/basekick-labs/arc/internal/telemetry"
	"github.com/basekick-labs/arc/internal/tiering"
	"github.com/basekick-labs/arc/internal/wal"
	"github.com/gofiber/fiber/v2"
	_ "github.com/mattn/go-sqlite3"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
)

// Version is set at build time
var Version = "dev"

// uploadSubdirName is the fixed name of the multipart-upload directory Arc
// creates beneath cfg.Database.TempDirectory. cfg.Database.TempDirectory
// always resolves to a non-empty absolute path before this is used (the
// "./.tmp" fallback runs in main() before any consumer); the directory is
// NEVER created under os.TempDir, because os.TempDir is intentionally
// outside the DuckDB sandbox allowlist. MUST stay in sync with whatever
// path the DB layer adds to allowed_directories, otherwise reads of
// uploaded files fail with a permission error.
const uploadSubdirName = "arc-uploads"

// cacheInvalidateHMACTolerance is the freshness window for HMACs on the
// cluster cache-invalidate fan-out. Aliased to the package-wide
// security.HMACTimestampTolerance so a future change to the cluster's
// HMAC freshness window propagates here automatically — Gemini round 1
// on PR #449 flagged the hardcoded constants scattered across the
// codebase. Shared between the NonceCache TTL and the receiver-side
// ValidateCacheInvalidateHMAC call so a nonce expires from the cache
// at the same instant its MAC would be rejected as stale.
const cacheInvalidateHMACTolerance = security.HMACTimestampTolerance

// defaultShutdownTimeout is the fallback graceful-shutdown budget used when
// server.shutdown_timeout is missing or non-positive. It matches the key's
// own default (internal/config/config.go, setDefaults).
const defaultShutdownTimeout = 30 * time.Second

// shutdownComponentReserve is the part of the shutdown budget the components
// keep (shutdown.Coordinator.SetComponentReserve): half for the arrow
// buffer's Close, whose budget is also half, plus a tenth for the WAL's final
// sync and the closes after it (#1644). The Iceberg export's final drain
// (#1886) uses only what the buffer leaves of the half, less that tenth.
func shutdownComponentReserve(timeout time.Duration) time.Duration {
	return timeout/2 + timeout/10
}

// readyDrainGraceWithin bounds the cluster ready drain to half of what is
// left of the hooks' share, so the HTTP drain after it keeps a grace of its
// own (#1644).
func readyDrainGraceWithin(ctx context.Context, grace time.Duration) time.Duration {
	if deadline, ok := ctx.Deadline(); ok {
		if half := time.Until(deadline) / 2; half < grace {
			grace = half
		}
	}
	if grace < 0 {
		grace = 0
	}
	return grace
}

// Seams for applyLicenseCoreLimits' tests. CI runners cannot be given a CPU
// quota, and runtime.NumCPU() cannot be set at all, so without these the
// license-clamp tests silently lose their teeth on a runner whose core count
// differs from the developer's machine — which is how they were first written.
var (
	numCPUFn         = runtime.NumCPU
	effectiveCoresFn = config.EffectiveCores
)

// applyLicenseCoreLimitsIfValid applies the license's core limits unless it is
// already expired past its grace period, when the node runs as OSS.
func applyLicenseCoreLimitsIfValid(lic *license.License, cfg *config.Config) {
	if lic.IsValid() {
		applyLicenseCoreLimits(lic, cfg)
	}
}

// applyLicenseCoreLimits enforces lic.MaxCores on every execution surface —
// Go runtime (GOMAXPROCS), DuckDB native threads (cfg.Database.ThreadCount is
// the REAL DuckDB enforcement; GOMAXPROCS does not bound CGo threads), and
// ingestion flush workers. Shared by the online, cached and offline-file
// license paths so no path can partially enforce (a 4-core site license on a
// 64-core air-gapped box must not run DuckDB with 64 threads).
//
// Each knob is clamped INDEPENDENTLY and only ever downward. This used to gate
// all three behind `runtime.NumCPU() > lic.MaxCores` and then assign
// lic.MaxCores outright, which in a 2-CPU pod on a 64-core host with a 4-core
// license RAISED GOMAXPROCS from the quota's 2 to 4 and set DuckDB threads=4,
// overriding the container-correct value #1026 arranged (#1030). Gating on the
// effective core count instead would have been worse than either: it skips the
// flush-worker cap entirely and lets an explicitly configured thread_count
// escape, so a 4-core license would run 8 flush workers and whatever
// database.thread_count the operator wrote.
//
// Core-limit enforcement is boot-time: periodic validation does not reapply
// these resource limits. Feature entitlement gates check expiry at read time.
func applyLicenseCoreLimits(lic *license.License, cfg *config.Config) {
	machineCores, effective := numCPUFn(), effectiveCoresFn()
	// Non-positive MaxCores means unlimited.
	if lic.MaxCores <= 0 {
		return
	}

	// GOMAXPROCS, unconditionally. The call matters even when the value does not
	// change: passing n > 0 pins GOMAXPROCS and stops the runtime re-reading the
	// cgroup, so a quota raised later (an in-place pod resize, docker update
	// --cpus) cannot lift it above the licensed count afterwards.
	gomaxprocs := runtime.GOMAXPROCS(0)
	if lic.MaxCores < gomaxprocs {
		gomaxprocs = lic.MaxCores
	}
	previous := runtime.GOMAXPROCS(gomaxprocs)
	switch {
	case previous != gomaxprocs:
		log.Info().
			Int("machine_cores", machineCores).
			Int("effective_cores", effective).
			Int("licensed_cores", lic.MaxCores).
			Int("gomaxprocs_before", previous).
			Int("gomaxprocs_after", gomaxprocs).
			Msg("License core limit applied via GOMAXPROCS")
	default:
		// Nothing moved, but the call still pinned the value. Say so: an operator
		// wondering why GOMAXPROCS no longer follows a resized CPU quota has no
		// other breadcrumb, and the pin is the whole reason this runs
		// unconditionally.
		log.Info().
			Int("gomaxprocs", gomaxprocs).
			Int("licensed_cores", lic.MaxCores).
			Msg("GOMAXPROCS pinned at the license core limit; it no longer tracks CPU quota changes")
	}

	// DuckDB threads. Zero means "leave DuckDB's own value" (#1026), and the
	// bound on that value is the CPU quota, which DuckDB reads from cpu.max
	// itself — NOT GOMAXPROCS. So EffectiveCores is deliberately NOT used as the
	// gate here: it can sit below DuckDB's own count (a GOMAXPROCS env var below
	// the core count, or any divergence between Go's cgroup reading and DuckDB's)
	// and gating on it would leave the count unset while DuckDB ran with the
	// host's cores — weaker than the code this replaced. runtime.NumCPU() is the
	// one bound on DuckDB's choice that is knowable here without asking DuckDB,
	// so that is what decides whether to set a value at all.
	//
	// The value itself is then clamped by EffectiveCores too, so enforcing the
	// license cannot raise the count past what this process may use. One residual
	// survives: GOMAXPROCS set ABOVE a CPU quota inflates EffectiveCores, so the
	// clamp can exceed the quota there — bounded by the license, and only for an
	// operator who overrode their own runtime's container awareness.
	switch {
	case cfg.Database.ThreadCount <= 0:
		if lic.MaxCores < machineCores {
			threads := lic.MaxCores
			if effective < threads {
				threads = effective
			}
			cfg.Database.ThreadCount = threads
			log.Info().
				Int("machine_cores", machineCores).
				Int("effective_cores", effective).
				Int("duckdb_threads", cfg.Database.ThreadCount).
				Msg("License core limit applied to DuckDB threads")
		}
	case cfg.Database.ThreadCount > lic.MaxCores:
		log.Info().
			Int("configured_threads", cfg.Database.ThreadCount).
			Int("duckdb_threads", lic.MaxCores).
			Msg("License core limit applied to DuckDB threads")
		cfg.Database.ThreadCount = lic.MaxCores
	}

	// Each compaction subprocess is separate, so the main process's thread
	// limits cannot constrain its DuckDB threads. Match the other licensed
	// execution knobs: cap each positive subprocess setting at the license and
	// at the effective cores available to this process. Do not replace zero:
	// Config.Load resolves that automatic sentinel in production, while a
	// directly constructed Config must retain DuckDB's own CPU-aware default.
	licensedCompactionThreads := min(lic.MaxCores, effective)
	if cfg.Compaction.Threads > licensedCompactionThreads {
		log.Info().
			Int("licensed_cores", lic.MaxCores).
			Int("effective_cores", effective).
			Int("configured_threads", cfg.Compaction.Threads).
			Int("compaction_threads", licensedCompactionThreads).
			Msg("License/effective core limit applied to compaction subprocess threads")
		cfg.Compaction.Threads = licensedCompactionThreads
	}

	if cfg.Ingest.FlushWorkers > lic.MaxCores {
		cfg.Ingest.FlushWorkers = lic.MaxCores
		log.Info().
			Int("flush_workers", lic.MaxCores).
			Msg("License core limit applied to ingestion flush workers")
	}
}

func main() {
	// Check for subcommands before loading full config
	if len(os.Args) > 1 && os.Args[1] == "compact" {
		runCompactSubcommand(os.Args[2:])
		return
	}

	// Load configuration
	cfg, err := config.Load()
	if err != nil {
		fmt.Fprintf(os.Stderr, "Failed to load config: %v\n", err)
		os.Exit(1)
	}

	// The SQL length cap every SQL endpoint and continuous query enforces
	// (#1448). Set before anything can validate a statement.
	api.SetMaxSQLLength(cfg.Query.MaxSQLLength)

	// Validate TLS configuration before starting
	if err := cfg.Server.ValidateTLS(); err != nil {
		fmt.Fprintf(os.Stderr, "TLS configuration error: %v\n", err)
		os.Exit(1)
	}

	// Setup logger
	logger.Setup(cfg.Log.Level, cfg.Log.Format)
	log.Info().Str("version", Version).Bool("duckdb_arrow", database.ArrowEnabled).Bool("fips_mode", fips.Enabled()).Msg("Starting Arc...")

	// Load-time advisories about values Arc accepted and kept. config.Load has
	// no logger, so it collects them and this is the one place they are
	// emitted. Str fields rather than a formatted message: the value goes in a
	// structured field so installErrSanitizer cannot mask it.
	for _, w := range cfg.Warnings {
		log.Warn().Str("key", w.Key).Str("value", w.Value).Msg(w.Message)
	}

	// Fail closed: the arc-fips build (fips.BuildTagged) MUST run with the Go
	// Cryptographic Module actually in FIPS mode. The binary bakes in
	// GODEBUG=fips140=only (see cmd/arc/fips.go), but an operator could still
	// override it; refuse to start rather than silently run a "FIPS" binary
	// outside FIPS mode, which would defeat the posture and mislead an auditor.
	if fips.BuildTagged && !fips.Enabled() {
		log.Fatal().Msg("FIPS build started without the Go Cryptographic Module in FIPS mode (GODEBUG=fips140 disabled); refusing to start. Remove any GODEBUG=fips140=off override.")
	}

	// Fail closed: every artifact Arc ships (Makefile, Dockerfile, and all
	// release-build.yml targets) is compiled with -tags=duckdb_arrow. The tag
	// is a pass-through requirement of duckdb-go/v2, which puts its Arrow
	// interface — NewArrowFromConn, the whole query fast path — behind the
	// same tag. A binary built without it is not a lighter variant, it is a
	// strictly worse one: /api/v1/query serves the database/sql fallback at
	// roughly half the throughput, /api/v1/query/arrow is unrouted (405), and
	// /api/v1/query/msgpack returns 501. Refuse to start rather than serve a
	// silently degraded configuration nobody intends to run.
	if !database.ArrowEnabled {
		log.Fatal().Msg("Arc was built without -tags=duckdb_arrow; refusing to start. The Arrow query path is required: rebuild with `make build` (or `go build -tags=duckdb_arrow ./cmd/arc`).")
	}

	// The WAL reserve file (#676), before anything writes to the data volume
	// (the staged restores below, SQLite, the registration journal, the WAL
	// header): on a full volume it is released so this start has room, and
	// with the WAL or its disk gate turned off it is removed.
	prepareWALReserveAtBoot(cfg, logger.Get("wal"))

	// Apply staged metadata restores BEFORE anything opens the SQLite
	// databases (#635): the restore API only stages; the swap happens here,
	// where no connection, pool, or sidecar can be live. The same paths are
	// derived again for backup.NewManager later; keep the two in sync.
	{
		bootIcebergCatalog := ""
		if cfg.Iceberg.Enabled {
			bootIcebergCatalog = cfg.Iceberg.CatalogDBPath
			if bootIcebergCatalog == "" {
				bootIcebergCatalog = cfg.Auth.DBPath
			}
		}
		// A restored arc.db carries the backup's tier_files: files migrated
		// to cold since then have no row until a cold sync records them, so
		// those rows must not vouch for an empty cold range (#1550). Marked
		// before the swap; the marker is harmless if the swap then fails.
		bootTieringDB := cfg.Auth.DBPath
		backup.ApplyPendingRestoresWith(logger.Get("backup"), func(dbPath string) error {
			if dbPath != bootTieringDB {
				return nil
			}
			return tiering.MarkColdMetadataUnverified(dbPath, tiering.ColdMetadataReasonRestored)
		}, cfg.Auth.DBPath, bootIcebergCatalog)
	}

	// Validate Enterprise License early (before component initialization)
	// This allows us to apply core limits to DuckDB and ingestion workers
	var licenseClient *license.Client
	// The license clock's high-water mark lives beside the auth DB in both
	// license modes: setting the host clock back does not extend a license.
	if ahead := license.InitClock(filepath.Dir(cfg.Auth.DBPath)); ahead > 5*time.Minute {
		log.Warn().Dur("ahead", ahead).
			Msg("The host clock reads earlier than the license clock's saved mark; the license is judged by the mark (delete license_clock.json beside the auth database if the mark itself is wrong)")
	}
	if cfg.License.FilePath != "" {
		// Offline (air-gapped) license file: verified entirely from disk
		// against the pinned public key — no license-server dependency, no
		// activation, no periodic validation, no cache. WINS over license.key.
		// Fail-closed: any error falls through to OSS mode.
		log.Info().Str("file_path", cfg.License.FilePath).Msg("Loading offline enterprise license file")
		lc, err := license.NewOfflineClient(cfg.License.FilePath, logger.Get("license"))
		if err != nil {
			log.Warn().Err(err).Str("file_path", cfg.License.FilePath).
				Msg("Offline license file rejected - enterprise features disabled")
		} else {
			licenseClient = lc
			lic := lc.GetLicense()
			log.Info().
				Str("tier", string(lic.Tier)).
				Int("max_cores", lic.MaxCores).
				Time("expires_at", lic.ExpiresAt).
				Strs("features", lic.Features).
				Msg("Enterprise license loaded from offline file")
			applyLicenseCoreLimitsIfValid(lic, cfg)
		}
	} else if cfg.License.Key != "" {
		log.Info().
			Str("license_key", cfg.License.Key[:min(12, len(cfg.License.Key))]+"...").
			Str("server_url", license.LicenseServerURL).
			Msg("Validating enterprise license")

		var err error
		licenseClient, err = license.NewClient(&license.ClientConfig{
			LicenseKey: cfg.License.Key,
			// Cache lives next to the auth DB (per-pod volume): boot survives a
			// transient license-server outage on the last verified license,
			// honored until its cutoff (signed expiry plus grace). Deliberately inside the Key != ""
			// branch — removing the key must also stop cache consultation.
			CacheDir: filepath.Dir(cfg.Auth.DBPath),
			Logger:   logger.Get("license"),
		})
		if err != nil {
			log.Warn().Err(err).Msg("Failed to initialize license client - enterprise features disabled")
		} else {
			// Activate or verify at startup: bounded retries, then — for
			// transient failures only — the signature-verified cache. A
			// definitive server rejection still lands in OSS mode; a
			// deploy-window ingress 404 no longer crash-loops the cluster.
			lic, src, err := licenseClient.ActivateOrVerifyResilient(context.Background())
			if err != nil {
				log.Warn().
					Err(err).
					Str("license_key", cfg.License.Key[:min(12, len(cfg.License.Key))]+"...").
					Msg("License activation/verification failed - enterprise features disabled")
				licenseClient = nil
			} else {
				if src == license.SourceCache {
					log.Warn().
						Str("tier", string(lic.Tier)).
						Time("expires_at", lic.ExpiresAt).
						Msg("license server unreachable; running on the cached verified license until its grace cutoff or the server recovers (background re-verification continues)")
				} else if lic.IsValid() {
					h := licenseClient.HealthStatus()
					log.Info().
						Str("tier", string(lic.Tier)).
						Str("status", h.Status).
						Int("days_remaining", h.DaysRemaining).
						Int("max_cores", lic.MaxCores).
						Time("expires_at", lic.ExpiresAt).
						Strs("features", lic.Features).
						Msg("Enterprise license verified successfully")
				} else {
					// v1 still verifies a paid license for a while past Arc's
					// grace cutoff; Arc treats it as expired (grace.go). The
					// client stays, so a renewal takes effect at the next
					// periodic check without a restart.
					log.Warn().
						Str("tier", string(lic.Tier)).
						Time("expires_at", lic.ExpiresAt).
						Msg("License verified but expired past its grace period - enterprise features disabled until it is renewed")
				}

				// Apply core limits from license to config (shared with the
				// offline-file path).
				applyLicenseCoreLimitsIfValid(lic, cfg)
			}
		}
	} else {
		log.Warn().Msg("Enterprise license not configured - enterprise features disabled")
	}

	// If no working license — either none configured, or validation failed
	// above and licenseClient was reset to nil — surface a single invite
	// line so operators on the OSS edition see what they're missing.
	// Deliberately placed after both no-license branches so it fires
	// exactly once regardless of which path got us here.
	if licenseClient == nil {
		log.Info().
			Str("url", "https://basekick.net/enterprise").
			Msg("Running Arc OSS — try Arc Enterprise for tiering, clustering, RBAC, audit, and arcx")
	}

	// Initialize metrics collector
	metrics.Init(logger.Get("metrics"))

	// Initialize timeseries collector with config
	metrics.InitTimeSeriesCollector(
		cfg.Metrics.TimeseriesRetentionMinutes,
		cfg.Metrics.TimeseriesIntervalSeconds,
	)
	log.Info().
		Int("retention_minutes", cfg.Metrics.TimeseriesRetentionMinutes).
		Int("interval_seconds", cfg.Metrics.TimeseriesIntervalSeconds).
		Msg("Timeseries metrics collector initialized")

	// Initialize shutdown coordinator.
	//
	// The budget comes from server.shutdown_timeout (default 30s). It bounds
	// the whole graceful shutdown: when it expires, the coordinator skips the
	// remaining hooks and components, so a buffer flush that has not finished
	// is abandoned. Operators who raise terminationGracePeriodSeconds to give
	// a slow object store more room need this key to move with it — it was
	// previously parsed and then ignored in favour of a hardcoded 30s (#805).
	//
	// Guard against a non-positive value: viper returns 0 for an unset or
	// malformed key, and a zero budget would cancel the context immediately,
	// skipping every hook and component including the buffer flush.
	shutdownTimeout := time.Duration(cfg.Server.ShutdownTimeout) * time.Second
	if shutdownTimeout <= 0 {
		log.Warn().
			Int("configured", cfg.Server.ShutdownTimeout).
			Dur("using", defaultShutdownTimeout).
			Msg("server.shutdown_timeout must be positive; falling back to the default")
		shutdownTimeout = defaultShutdownTimeout
	}
	shutdownCoordinator := shutdown.New(shutdownTimeout, logger.Get("shutdown"))
	// The components (buffer flush, WAL, database) keep their share of the
	// budget whatever the hooks spend (#1644): half for the arrow buffer's
	// Close (SetCloseBudget below) and a tenth for what closes after it. The
	// hooks — the cluster ready drain, the Flight SQL and HTTP drains, the
	// scheduler stops — share the rest.
	shutdownCoordinator.SetComponentReserve(shutdownComponentReserve(shutdownTimeout))

	// Opt-in pprof on a localhost listener (no-op unless ARC_DEBUG_PPROF=1).
	// Replaces the previous behaviour where pprof was unconditionally
	// mounted on the public Fiber app and any network-reachable caller
	// could fetch heap dumps or pin a CPU core via /debug/pprof/profile.
	// See cmd/arc/debug_pprof.go for the rationale. Closes audit #2
	// (GHSA-j93g-rp6m-j32m) from 2026-05-19.
	startDebugPprofIfEnabled(shutdownCoordinator, logger.Get("debug-pprof"))

	// arcx (Arc Enterprise DuckDB extension): gate via license before
	// passing the path down to the DB layer. The extension binary is the
	// licensing perimeter, but having Arc refuse to LOAD without a valid
	// license is the operator-friendly behavior.
	arcxPath := cfg.Database.ArcxExtensionPath
	if arcxPath != "" {
		if licenseClient == nil || !licenseClient.CanUseArcx() {
			log.Warn().
				Str("arcx_extension_path", arcxPath).
				Msg("arcx extension configured but license does not include 'arcx' feature — extension will not load")
			arcxPath = ""
		}
	}

	// Initialize DuckDB
	log.Info().
		Int("thread_count", cfg.Database.ThreadCount).
		Int("max_connections", cfg.Database.MaxConnections).
		Str("memory_limit", cfg.Database.MemoryLimit).
		// Non-zero when memory_limit is Arc's default under a cgroup limit
		// (that limit minus a reserve, #1367) rather than the operator's value.
		Uint64("memory_limit_from_cgroup_bytes", cfg.Database.MemoryLimitFromCgroup).
		Bool("arcx_enabled", arcxPath != "").
		Int("machine_cpus", runtime.NumCPU()).
		// effective_cpus is what a CPU quota leaves this process. machine_cpus
		// alone is what made #1030 look like correct sizing. Note this is read
		// AFTER applyLicenseCoreLimits may have pinned GOMAXPROCS lower, while
		// compaction.threads was resolved from the pre-license value in
		// config.Load() — so on a licensed node the two need not agree.
		Int("effective_cpus", config.EffectiveCores()).
		Msg("Initializing DuckDB with database config")
	dbConfig := &database.Config{
		MaxConnections:         cfg.Database.MaxConnections,
		MemoryLimit:            cfg.Database.MemoryLimit,
		ThreadCount:            cfg.Database.ThreadCount,
		EnableWAL:              cfg.Database.EnableWAL,
		Extensions:             cfg.Database.Extensions,
		TempDirectory:          cfg.Database.TempDirectory,
		PreserveInsertionOrder: cfg.Database.PreserveInsertionOrder,
		// S3 configuration for httpfs extension (enables DuckDB to query S3 directly)
		S3Region:    cfg.Storage.S3Region,
		S3AccessKey: cfg.Storage.S3AccessKey,
		S3SecretKey: cfg.Storage.S3SecretKey,
		S3Endpoint:  cfg.Storage.S3Endpoint,
		S3UseSSL:    cfg.Storage.S3UseSSL,
		S3PathStyle: cfg.Storage.S3PathStyle,
		S3Bucket:    cfg.Storage.S3Bucket,
		S3Prefix:    cfg.Storage.S3Prefix,
		// Primary-backend signal: when the primary store is S3-compatible
		// (storage.backend is "s3" or "minio" — the same set switched on at the
		// storage-backend selection below), create a primary S3 secret even with
		// empty keys (PROVIDER CREDENTIAL_CHAIN) so IRSA / IAM role / env
		// credentials authenticate DuckDB query reads against s3://.
		S3IsPrimaryBackend: cfg.Storage.Backend == "s3" || cfg.Storage.Backend == "minio",
		// ca_cert_file for every S3 query, primary and cold (#2045): one
		// DuckDB setting, which config.Load keeps unambiguous.
		S3CACertFile: cfg.EffectiveS3CACertFile(),
		// Azure Blob Storage configuration for azure extension
		AzureAccountName:      cfg.Storage.AzureAccountName,
		AzureAccountKey:       cfg.Storage.AzureAccountKey,
		AzureConnectionString: cfg.Storage.AzureConnectionString,
		AzureSASToken:         cfg.Storage.AzureSASToken,
		AzureEndpoint:         cfg.Storage.AzureEndpoint,
		AzureContainer:        cfg.Storage.AzureContainer,
		AzurePrefix:           cfg.Storage.AzurePrefix,
		// Primary-backend signal for Azure (mirrors S3IsPrimaryBackend): only an
		// azure/azblob primary backend provisions a primary Azure secret.
		AzureIsPrimaryBackend: cfg.Storage.Backend == "azure" || cfg.Storage.Backend == "azblob",
		// GCS primary (#1105): DuckDB reads gs:// with an Arc-managed bearer
		// token resolved from the same identity as the storage backend.
		GCSIsPrimaryBackend: cfg.Storage.Backend == "gcs",
		GCSBucket:           cfg.Storage.GCSBucket,
		GCSPrefix:           cfg.Storage.GCSPrefix,
		GCSEndpoint:         cfg.Storage.GCSEndpoint,
		GCSCredentialsFile:  cfg.Storage.GCSCredentialsFile,
		// Cold-tier sandbox allowlist entries. The cold tier may use a
		// different bucket/container from the primary backend (commonly
		// hot=local + cold=S3 on Enterprise); the sandbox must allow both.
		// Populated unconditionally — empty values are ignored by
		// buildAllowedDirectories. License gating happens later in main.go
		// before the tiering manager actually runs.
		ColdS3Bucket:       cfg.TieredStorage.Cold.S3Bucket,
		ColdS3Prefix:       cfg.TieredStorage.Cold.S3Prefix,
		ColdAzureContainer: cfg.TieredStorage.Cold.AzureContainer,
		ColdAzurePrefix:    cfg.TieredStorage.Cold.AzurePrefix,
		// GCS cold (#1105): only when this node builds a GCS cold tier
		// (tiering on, cold on, backend gcs), unlike the S3/Azure fields
		// above, so a leftover tiered_storage.cold.gcs_bucket neither widens
		// the allowlist nor loads httpfs at boot.
		ColdGCSBucket: coldGCSField(cfg, cfg.TieredStorage.Cold.GCSBucket),
		ColdGCSPrefix: coldGCSField(cfg, cfg.TieredStorage.Cold.GCSPrefix),
		// Local storage root used by the DuckDB sandbox to whitelist
		// Arc-managed file paths in allowed_directories. Always populated
		// regardless of the configured backend; on S3/Azure-only deployments
		// this still covers the local spill/temp areas under the same root.
		LocalStorageRoot: cfg.Storage.LocalPath,
		// Compaction temp directory (cfg.Compaction.TempDirectory) — every
		// compaction job COPYs rewritten parquet to a subdir of this path
		// before uploading. Must be in the sandbox allowlist or every
		// compaction job fails post-lockdown.
		CompactionTempDirectory: cfg.Compaction.TempDirectory,
		// Query optimization
		EnableS3Cache:     cfg.Query.EnableS3Cache,
		S3CacheSize:       cfg.Query.S3CacheSize,
		S3CacheTTLSeconds: cfg.Query.S3CacheTTLSeconds,
		ExternalFileCache: cfg.Database.ExternalFileCache,
		// #2032: DuckDB's jemalloc purges freed query memory.
		AllocatorBackgroundThreads: cfg.Database.AllocatorBackgroundThreads,
		// arcx loader (cleared above when license does not permit)
		ArcxExtensionPath: arcxPath,
		// arcx storage root for the partition_agg table function. Only set
		// when the loader is enabled; the DB layer ignores it otherwise.
		ArcxStorageRoot: func() string {
			if arcxPath == "" {
				return ""
			}
			return cfg.Storage.LocalPath
		}(),
	}

	// resolveAbsPath converts an operator-supplied path (possibly relative,
	// possibly Windows-slashed) into an absolute forward-slash form suitable
	// for safe interpolation into the DuckDB sandbox allowlist. Rejects paths
	// containing control bytes — they should not appear in real config and
	// would corrupt the allowlist SQL even after escapeSQLString quote-doubling
	// (newlines are SQL-significant; nulls truncate the literal in DuckDB's
	// parser). Empty input passes through unchanged so callers can treat
	// "unset" as a sentinel.
	//
	// Matters for systemd units with WorkingDirectory=/ and docker entrypoints
	// rooted at /, where relative paths resolve differently than during
	// operator-facing local runs. Also keeps the value DuckDB stores
	// internally byte-identical to what CleanupOrphanedSpillFiles walks.
	resolveAbsPath := func(name, p string) string {
		if p == "" {
			return p
		}
		// Reject any non-printable character or Unicode formatting / line/
		// paragraph separator. Real filesystem paths never contain these;
		// their presence in operator config indicates either a typo (newline
		// at end of YAML scalar, BOM at start of file) or a paste from a
		// hostile source. The categories caught:
		//   Cc — ASCII control (\0, \n, \r, \t, etc.)
		//   Cf — format chars (LRM/RLM/LRE/RLE/PDF/LRO/RLO/LRI/RLI/FSI/PDI,
		//        ZWSP/ZWNJ/ZWJ, BOM/ZWNBSP, soft hyphen — invisible runes
		//        that can make a path look one way in logs and another in
		//        the SQL literal sent to DuckDB).
		//   Zl — line separator (U+2028)
		//   Zp — paragraph separator (U+2029)
		// unicode.IsControl covers Cc; unicode.In with the others closes
		// the bidi / invisible-character bypass surface gemini will look
		// for. Reject loudly rather than try to interpret these.
		for _, r := range p {
			if unicode.IsControl(r) || unicode.In(r, unicode.Cf, unicode.Zl, unicode.Zp) {
				log.Fatal().Str("setting", name).Str("path", p).Msg("Configured path contains control, formatting, or line/paragraph-separator characters; refusing to start")
			}
		}
		// filepath.Abs can only fail when os.Getwd fails (e.g. the CWD was
		// unlinked between exec and now). Fail-fast — a silent relative-path
		// fallback would land in the sandbox allowlist as a relative literal
		// that never matches the absolute paths Arc emits at query time, and
		// the failure mode is invisible (every query 500s, no startup log).
		abs, err := filepath.Abs(p)
		if err != nil {
			log.Fatal().Err(err).Str("setting", name).Str("path", p).Msg("Failed to resolve path to absolute; refusing to start")
		}
		return filepath.ToSlash(abs)
	}

	// Normalize every operator-supplied path that will be interpolated into
	// the DuckDB sandbox allowlist OR consumed by DuckDB directly. The
	// sandbox does prefix-match on literals — relative paths in the allowlist
	// never match the absolute paths Arc emits at query time, so every path
	// MUST be absolute before lockdown.
	//
	// If the operator explicitly cleared database.temp_directory, fall back
	// to a known relative path BEFORE Abs-resolving. Otherwise DuckDB's own
	// default (".tmp") would be relative and never match the absolute spill
	// paths inside the sandbox allowlist, breaking every query that spills.
	// Matches the config-load default at internal/config/config.go:757.
	if dbConfig.TempDirectory == "" {
		dbConfig.TempDirectory = "./.tmp"
	}
	dbConfig.TempDirectory = resolveAbsPath("database.temp_directory", dbConfig.TempDirectory)
	dbConfig.LocalStorageRoot = resolveAbsPath("storage.local_path", dbConfig.LocalStorageRoot)
	dbConfig.CompactionTempDirectory = resolveAbsPath("compaction.temp_directory", dbConfig.CompactionTempDirectory)
	if dbConfig.ArcxStorageRoot != "" {
		dbConfig.ArcxStorageRoot = resolveAbsPath("arcx.storage_root", dbConfig.ArcxStorageRoot)
	}
	// arcx.extension_path is interpolated into a `LOAD '<path>'` statement;
	// normalise it the same way every other operator-supplied path is
	// (control-char rejection + Abs + ToSlash) so the LOAD is robust against
	// CWD changes and so the path cannot smuggle SQL through escapeSQLString.
	if dbConfig.ArcxExtensionPath != "" {
		dbConfig.ArcxExtensionPath = resolveAbsPath("database.arcx_extension_path", dbConfig.ArcxExtensionPath)
	}

	// Refuse obviously-wrong storage roots that would neuter the sandbox
	// (allowing every local file). Operator owns the config so this is
	// protection against a typo (e.g. "/" instead of "/data") rather than a
	// malicious config. Covers POSIX system roots, the OS temp tree (sharing
	// /tmp with other processes is never what an operator wants for Arc
	// data), and common shared-state roots. Windows roots like C:\ are not
	// enumerated — Windows-on-server-with-Arc is an unusual deployment.
	//
	// Apply to ALL local-directory configurations that end up in the sandbox
	// allowlist. TempDirectory and CompactionTempDirectory are also added
	// verbatim to allowed_directories, so a typo there would grant the same
	// kind of broad access as a misconfigured LocalStorageRoot.
	//
	// Prefix-match (not exact-match) so a configured path like
	// "/etc/arc-data" is rejected too — its allowlist entry would be
	// "/etc/arc-data/" which is still inside /etc and would let any reader
	// drop a file under /etc/arc-data to be exfiltrated through Arc. Same
	// reasoning for /root/.ssh, /proc/<pid>/, /sys/class/, etc.
	deniedRoots := []string{
		"/etc", "/usr", "/bin", "/sbin", "/boot",
		"/proc", "/sys", "/dev",
		"/root",
	}
	// pathStartsWithRoot returns true when `path` is exactly `root`, is
	// `root` with a trailing slash, or has `root + "/"` as a prefix.
	// Anchored so "/etcd-data" is NOT matched by "/etc" — only true
	// subdirectories or the bare directory itself.
	pathStartsWithRoot := func(path, root string) bool {
		return path == root || path == root+"/" || strings.HasPrefix(path, root+"/")
	}
	for _, pair := range []struct {
		name, value string
	}{
		{"storage.local_path", dbConfig.LocalStorageRoot},
		{"database.temp_directory", dbConfig.TempDirectory},
		{"compaction.temp_directory", dbConfig.CompactionTempDirectory},
	} {
		if pair.value == "" {
			continue
		}
		// Reject the root filesystem outright — never legitimate.
		if pair.value == "/" {
			log.Fatal().Str("setting", pair.name).Str("path", pair.value).Msg("Configured path refuses to be the filesystem root; pick a dedicated data directory")
		}
		for _, root := range deniedRoots {
			if pathStartsWithRoot(pair.value, root) {
				log.Fatal().Str("setting", pair.name).Str("path", pair.value).Str("denied_root", root).Msg("Configured path is inside a system root; pick a dedicated data directory")
			}
		}
	}

	// Resolve symlinks on every local directory that lands in the sandbox
	// allowlist. filepath.Abs does NOT resolve symlinks; the kernel will,
	// so without EvalSymlinks the sandbox literal-string can mismatch the
	// real path the kernel opens (most common cause: macOS /var → /private/var,
	// Docker bind mounts, K8s subPath). Same Warn-and-substitute policy as
	// the upload-dir handling below — never hard-Fatal on a symlinked
	// ancestor; instead use the resolved path so the allowlist and the
	// kernel agree. EvalSymlinks errors only on missing paths, which is a
	// real misconfiguration we should fail on.
	resolveLocalDirSymlinks := func(name string, p *string) {
		if *p == "" {
			return
		}
		resolved, err := filepath.EvalSymlinks(*p)
		if err != nil {
			log.Fatal().Err(err).Str("setting", name).Str("path", *p).Msg("Failed to resolve configured path symlinks; refusing to start")
		}
		resolved = filepath.ToSlash(resolved)
		if resolved != *p {
			log.Warn().
				Str("setting", name).
				Str("original", *p).
				Str("resolved", resolved).
				Msg("Configured path resolves through a symlink; using the resolved path as the sandbox allowlist entry")
			*p = resolved
		}
	}
	// TempDirectory and CompactionTempDirectory must exist on disk before
	// EvalSymlinks is called — config-load defaults them to "./.tmp" and
	// "./data/compaction" respectively, neither of which exists at first
	// boot. Create them with 0o700 first so the symlink-resolution check
	// has something to resolve.
	if err := os.MkdirAll(dbConfig.TempDirectory, 0o700); err != nil {
		log.Fatal().Err(err).Str("path", dbConfig.TempDirectory).Msg("Failed to create database.temp_directory")
	}
	if dbConfig.CompactionTempDirectory != "" {
		if err := os.MkdirAll(dbConfig.CompactionTempDirectory, 0o700); err != nil {
			log.Fatal().Err(err).Str("path", dbConfig.CompactionTempDirectory).Msg("Failed to create compaction.temp_directory")
		}
	}
	if dbConfig.LocalStorageRoot != "" {
		if err := os.MkdirAll(dbConfig.LocalStorageRoot, 0o700); err != nil {
			log.Fatal().Err(err).Str("path", dbConfig.LocalStorageRoot).Msg("Failed to create storage.local_path")
		}
	}
	resolveLocalDirSymlinks("storage.local_path", &dbConfig.LocalStorageRoot)
	resolveLocalDirSymlinks("database.temp_directory", &dbConfig.TempDirectory)
	resolveLocalDirSymlinks("compaction.temp_directory", &dbConfig.CompactionTempDirectory)

	// Production safety net: if every path contributing to the sandbox
	// allowlist is empty, DuckDB will refuse every file-touching query.
	// internal/database.lockdownExternalAccess logs a Warn in that case
	// (it's library code that test fixtures and embeddings also call), but
	// for the production binary an empty allowlist is unrecoverable
	// misconfiguration — fail-fast at startup rather than serving 500s on
	// every query. main.go's "./.tmp" fallback for TempDirectory makes this
	// branch effectively unreachable today; this guard is here to catch a
	// future refactor that drops the fallback.
	if dbConfig.LocalStorageRoot == "" &&
		dbConfig.TempDirectory == "" &&
		dbConfig.CompactionTempDirectory == "" &&
		dbConfig.S3Bucket == "" &&
		dbConfig.ColdS3Bucket == "" &&
		dbConfig.AzureContainer == "" &&
		dbConfig.ColdAzureContainer == "" &&
		dbConfig.GCSBucket == "" &&
		dbConfig.ColdGCSBucket == "" {
		log.Fatal().Msg("sandbox allowlist would be empty — every file-touching query would fail; check arc.toml [storage] and [database] config")
	}

	// Compute and create the import-upload directory. Lives under the
	// operator-configured TempDirectory (always non-empty by this point —
	// see the "./.tmp" fallback above). The DB sandbox whitelists exactly
	// this directory in allowed_directories so reads of uploaded files
	// succeed; nothing else under os.TempDir is reachable from user SQL.
	uploadDir := filepath.Join(dbConfig.TempDirectory, uploadSubdirName)
	if err := os.MkdirAll(uploadDir, 0o700); err != nil {
		log.Fatal().Err(err).Str("path", uploadDir).Msg("Failed to create import upload directory")
	}
	// Lstat BEFORE Chmod. os.Chmod follows symlinks (no portable Lchmod on
	// Linux), so a chmod-first ordering would silently change the perms of
	// any attacker-staged symlink target before the Lstat check fires. With
	// Lstat first, we abort startup the instant we see a symlink and the
	// target's perms remain untouched.
	if info, err := os.Lstat(uploadDir); err != nil {
		log.Fatal().Err(err).Str("path", uploadDir).Msg("Failed to stat import upload directory")
	} else if info.Mode()&os.ModeSymlink != 0 {
		log.Fatal().Str("path", uploadDir).Msg("Import upload directory is a symlink; refusing to start (security)")
	}
	// Defense in depth against an ancestor-of-uploadDir symlink (e.g.
	// dbConfig.TempDirectory itself is a symlink — filepath.Abs does not
	// resolve symlinks). If EvalSymlinks resolves to a different path, the
	// sandbox would otherwise allowlist the literal pre-resolution string
	// while the kernel actually opens files at the resolved location —
	// reads from the literal allowlisted path would fail, and writes via
	// the resolved path would land outside the allowlisted prefix.
	//
	// Hard-rejecting on any symlinked ancestor would break legitimate
	// deployments (macOS routes /var through /private/var; Docker bind
	// mounts and K8s subPath frequently traverse symlinks). Instead: log a
	// Warn so operators see the resolution happened, and use the resolved
	// path as the sandbox allowlist entry. The kernel and the allowlist
	// then agree on the same underlying directory, closing the spoofing
	// window without false-positiving common production environments.
	if resolved, err := filepath.EvalSymlinks(uploadDir); err != nil {
		log.Fatal().Err(err).Str("path", uploadDir).Msg("Failed to resolve import upload directory symlinks")
	} else if resolved != uploadDir {
		log.Warn().
			Str("original", uploadDir).
			Str("resolved", resolved).
			Msg("Import upload directory resolves through a symlink; using the resolved path as the sandbox allowlist entry")
		uploadDir = resolved
	}
	// Chmod after Lstat+EvalSymlinks — at this instant the path is a real
	// directory whose every ancestor resolves to itself. A same-host
	// attacker who can write to the parent directory still has a TOCTOU
	// window between EvalSymlinks and Chmod; that's a known constraint of
	// POSIX file APIs without O_PATH+fchmod, and an attacker with that
	// level of access has already won. MkdirAll silently accepts an
	// existing directory with looser permissions, so chmod explicitly to
	// enforce 0o700 across restarts. On Windows this is a no-op for the
	// perm bits but harmless.
	if err := os.Chmod(uploadDir, 0o700); err != nil {
		log.Fatal().Err(err).Str("path", uploadDir).Msg("Failed to chmod import upload directory to 0700")
	}
	dbConfig.UploadDir = filepath.ToSlash(uploadDir)

	// Sweep orphaned DuckDB spill files from a previous run (kill -9,
	// OOM-kill, crash). DuckDB unlinks these on graceful close, but
	// otherwise they survive and accumulate. Runs BEFORE database.New so
	// we never race with our own DuckDB process. Files younger than
	// spillFileLiveThreshold are skipped to protect any concurrent arc;
	// the durable invariant is "no two arc instances share a
	// temp_directory" — document this in the operator config.
	if err := database.CleanupOrphanedSpillFiles(dbConfig.TempDirectory, logger.Get("database")); err != nil {
		log.Warn().Err(err).Msg("Failed to sweep orphaned DuckDB spill files; continuing")
	}

	db, err := database.New(dbConfig, logger.Get("database"))
	if err != nil {
		log.Fatal().Err(err).Msg("Failed to initialize database")
	}
	shutdownCoordinator.Register("database", db, shutdown.PriorityDatabase)

	// Test query
	log.Info().Msg("Testing DuckDB connection...")
	message, version, found, err := checkDuckDB(db)
	var scanErr duckDBCheckScanError
	switch {
	case errors.As(err, &scanErr):
		log.Fatal().Err(err).Msg("Failed to scan result")
	case err != nil:
		log.Fatal().Err(err).Msg("Failed to execute test query")
	}
	if found {
		log.Info().
			Str("message", message).
			Str("duckdb_version", version).
			Msg("Test query successful")
	}

	// Print database stats
	stats := db.Stats()
	log.Info().
		Int("max_open", stats.MaxOpenConnections).
		Int("open", stats.OpenConnections).
		Int("in_use", stats.InUse).
		Int("idle", stats.Idle).
		Msg("Database connection pool stats")

	// Initialize storage backend.
	//
	// The switch maps this deployment's config onto a storage.BackendSpec and
	// picks the operator-facing wording; storage.NewBackend (internal/storage/
	// factory.go) owns the construction and its typed-nil guarantee (#713).
	// What stays here is everything that is this call site's business and
	// nobody else's: the logger name, the decision that a failure is fatal, the
	// per-backend messages, and the shutdown registration.
	//
	// The switch is on the raw cfg.Storage.Backend so the accepted set is
	// exactly what it has always been: config.Load lowercases and trims
	// storage.backend before anything reads it, and already refuses anything
	// outside the six aliases with "storage.backend %q is invalid". The
	// default below is therefore unreachable through config today; it keeps its
	// wording so a caller that ever bypasses that validation still Fatals here,
	// before a backend is built.
	var storageBackend storage.Backend
	storageSpec := storage.BackendSpec{Type: cfg.Storage.Backend}
	// Both of these have a usable default so that the next backend added below
	// degrades a message instead of crashing. Every case sets them today and
	// the default case provably exits, but a new case that fills in the spec
	// and forgets logStorageReady would call nil AFTER the backend was already
	// registered, and one that forgets logStorageFatal would Fatal with an
	// empty message. go vet reports neither.
	//
	// The fatal is a closure rather than a message string so each case can put
	// the values that identify its destination into STRUCTURED fields.
	// installErrSanitizer masks quoted spans in every logged error, globally
	// and deliberately, so ANY error whose text quotes the offending value —
	// an unusable bucket or container name, a credential shape the SDK
	// rejects, an endpoint it cannot parse — reaches the operator as "...".
	// A field survives that. Same reason cluster.role reports its value in a
	// field (see ResolveRole below).
	//
	// Note the prefix is no longer among those cases: config.Load validates
	// every object-store prefix key, so an unusable one is a load-time error
	// printed before the logger exists and never reaches here. It was the
	// failure that motivated this closure, and fixing it at the root was the
	// better half of that change; the closure stays because the reasoning
	// applies to every other error this line can carry.
	logStorageFatal := func(err error) {
		log.Fatal().Err(err).
			Str("backend", cfg.Storage.Backend).
			Msg("Failed to initialize storage backend")
	}
	logStorageReady := func() {
		log.Info().
			Str("backend", cfg.Storage.Backend).
			Msg("Storage backend initialized")
	}
	switch cfg.Storage.Backend {
	case "local":
		storageSpec.LocalPath = cfg.Storage.LocalPath
		logStorageFatal = func(err error) {
			log.Fatal().Err(err).
				Str("backend", cfg.Storage.Backend).
				Str("path", cfg.Storage.LocalPath).
				Msg("Failed to initialize local storage backend")
		}
		logStorageReady = func() {
			log.Info().
				Str("backend", "local").
				Str("path", cfg.Storage.LocalPath).
				Msg("Storage backend initialized")
		}

	case "s3", "minio":
		// Note: an empty s3_bucket for an S3 primary backend is rejected earlier
		// in config.Load (before database.New builds the DuckDB secret), so by
		// here the bucket is guaranteed non-empty.
		storageSpec.S3 = storage.S3Config{
			Bucket:    cfg.Storage.S3Bucket,
			Region:    cfg.Storage.S3Region,
			Endpoint:  cfg.Storage.S3Endpoint,
			AccessKey: cfg.Storage.S3AccessKey,
			SecretKey: cfg.Storage.S3SecretKey,
			UseSSL:    cfg.Storage.S3UseSSL,
			PathStyle: cfg.Storage.S3PathStyle,
			Prefix:    cfg.Storage.S3Prefix,
			// "" unless the primary is S3 (config.resolveS3CACertFiles).
			CACertFile: cfg.Storage.S3CACertFile,
		}
		logStorageFatal = func(err error) {
			log.Fatal().Err(err).
				Str("backend", cfg.Storage.Backend).
				Str("bucket", cfg.Storage.S3Bucket).
				Str("prefix", cfg.Storage.S3Prefix).
				Msg("Failed to initialize S3 storage backend")
		}
		logStorageReady = func() {
			log.Info().
				Str("backend", cfg.Storage.Backend).
				Str("bucket", cfg.Storage.S3Bucket).
				Str("prefix", cfg.Storage.S3Prefix).
				Str("region", cfg.Storage.S3Region).
				Str("endpoint", cfg.Storage.S3Endpoint).
				Msg("Storage backend initialized")
		}

	case "azure", "azblob":
		storageSpec.Azure = storage.AzureBlobConfig{
			ConnectionString:   cfg.Storage.AzureConnectionString,
			AccountName:        cfg.Storage.AzureAccountName,
			AccountKey:         cfg.Storage.AzureAccountKey,
			SASToken:           cfg.Storage.AzureSASToken,
			ContainerName:      cfg.Storage.AzureContainer,
			Prefix:             cfg.Storage.AzurePrefix,
			Endpoint:           cfg.Storage.AzureEndpoint,
			UseManagedIdentity: cfg.Storage.AzureUseManagedIdentity,
		}
		logStorageFatal = func(err error) {
			log.Fatal().Err(err).
				Str("backend", cfg.Storage.Backend).
				Str("container", cfg.Storage.AzureContainer).
				Str("prefix", cfg.Storage.AzurePrefix).
				Msg("Failed to initialize Azure Blob Storage backend")
		}
		logStorageReady = func() {
			log.Info().
				Str("backend", cfg.Storage.Backend).
				Str("container", cfg.Storage.AzureContainer).
				Str("prefix", cfg.Storage.AzurePrefix).
				Str("account", cfg.Storage.AzureAccountName).
				Msg("Storage backend initialized")
		}

	case "gcs":
		// Credentials are never logged: only whether a key file is in use.
		storageSpec.GCS = storage.GCSConfig{
			Bucket:          cfg.Storage.GCSBucket,
			Prefix:          cfg.Storage.GCSPrefix,
			CredentialsFile: cfg.Storage.GCSCredentialsFile,
			Endpoint:        cfg.Storage.GCSEndpoint,
		}
		logStorageFatal = func(err error) {
			log.Fatal().Err(err).
				Str("backend", "gcs").
				Str("bucket", cfg.Storage.GCSBucket).
				Str("prefix", cfg.Storage.GCSPrefix).
				Str("endpoint", cfg.Storage.GCSEndpoint).
				Msg("Failed to initialize Google Cloud Storage backend")
		}
		logStorageReady = func() {
			log.Info().
				Str("backend", "gcs").
				Str("bucket", cfg.Storage.GCSBucket).
				Str("prefix", cfg.Storage.GCSPrefix).
				Str("endpoint", cfg.Storage.GCSEndpoint).
				Bool("credentials_file", cfg.Storage.GCSCredentialsFile != "").
				Msg("Storage backend initialized")
		}

	default:
		log.Fatal().Str("backend", cfg.Storage.Backend).Msg("Unsupported storage backend (use 'local', 's3', 'minio', 'azure', 'azblob', or 'gcs')")
	}

	// log.Fatal in the default case exits the process, so by here the backend
	// type is one of the six aliases and both logStorageFatal and
	// logStorageReady carry that case's wording rather than the generic
	// fallbacks they were declared with.
	storageBackend, err = storage.NewBackend(storageSpec, logger.Get("storage"))
	if err != nil {
		logStorageFatal(err)
	}
	shutdownCoordinator.Register("storage", storageBackend, shutdown.PriorityStorage)
	logStorageReady()

	// The re-home jobs a stopped process left (#1825), read before anything
	// lists data files: the registry is what keeps compaction, DELETE and
	// retention off a job's files and tells reads which side of a swap to
	// leave out. A journal that cannot be read stops the start: guessing
	// would let compaction merge a file with the files replacing it. A
	// bucket that does not exist yet is not that: nothing writes the journal
	// on an object store, and Seed reads a missing one as empty (#2004; see
	// Seed for why that is safe). The
	// jobs are taken up further down (rehomeHandler.Recover).
	rehomeRegistry := rehome.NewRegistry(storageBackend)
	// A few tries: on an object store this is one LIST of a prefix that is
	// empty on every deployment today, and a blip must not stop the start.
	// A missing bucket is not a blip and needs no retry: Seed accepts it.
	var seedErr error
	for try := 0; try < 5; try++ {
		if try > 0 {
			time.Sleep(time.Duration(try) * time.Second)
		}
		if seedErr = rehomeRegistry.Seed(context.Background()); seedErr == nil {
			if rehomeRegistry.StoreMissing() {
				log.Info().Msg("The storage bucket does not exist yet, so there are no re-home jobs to take up; the startup write check below creates it on stores that allow that, and refuses to start on stores that do not")
			}
			for _, s := range rehomeRegistry.ReplacedSkipped() {
				log.Warn().Str("record", s).Msg("A waived re-home job's record under _rehome/replaced cannot be used and is left where it is; the Iceberg export's commit of that job's old file is not tied to its new files (#1845)")
			}
			break
		}
		log.Warn().Err(seedErr).Int("try", try+1).Msg("Could not read the re-home job journal; trying again")
	}
	// On a cluster whose nodes share one object store, jobs run through the
	// cluster record (#1825 slice 4b). Every such node reads what the record
	// says to leave out, keeps off the files it owns and acks its states,
	// whatever its configuration: a node restarted with the Iceberg export on
	// stays in the Raft configuration, and must not read both sides of a job
	// in flight. A node advertises that it can run under a job
	// (rehomeCfgInScope) only with edge sync off and the Iceberg export off or
	// following the compactor lease (cluster.failover_enabled, #1870); tiered
	// storage is in scope for a file on the hot tier (#1869).
	rehomeSharedCluster := cfg.Cluster.Enabled && cluster.IsSharedObjectStore(storageBackend)
	// A cluster on local storage with replication on (#1860): every node
	// holds its own copy of each file and does each step of a job on it.
	rehomeLocalCluster := cfg.Cluster.Enabled && storageBackend != nil && storageBackend.Type() == "local" && cfg.Cluster.ReplicationEnabled
	rehomeCfgInScope := (rehomeSharedCluster || rehomeLocalCluster) &&
		// The Iceberg export (#1870): with the compactor lease, so one node
		// exports and the export follows it.
		(!cfg.Iceberg.Enabled || cfg.Cluster.FailoverEnabled) &&
		!(cfg.EdgeSync.Enabled || cfg.EdgeSync.Import.Active() || cfg.EdgeSync.Spoke.Active())
	// The cluster's side of ownership, bound once the coordinator runs:
	// compaction is wired before it exists.
	var rehomeClusterSrc atomic.Pointer[cluster.RehomeSource]
	rehomeOwns := func(key string) bool {
		if rehomeRegistry.Owns(key) {
			return true
		}
		s := rehomeClusterSrc.Load()
		return s != nil && s.Owns(key)
	}
	rehomeClaim := func(key string) (func(), bool) {
		release, ok := rehomeRegistry.Claim(key)
		if !ok {
			return release, false
		}
		if s := rehomeClusterSrc.Load(); s != nil && s.Owns(key) {
			release()
			return func() {}, false
		}
		return release, true
	}
	rehomeBlock := func(prefix string) (func(), bool) {
		release, ok := rehomeRegistry.Block(prefix)
		if !ok {
			return release, false
		}
		s := rehomeClusterSrc.Load()
		if s != nil && prefix == "" {
			// A backup or a restore (#1857): recorded in the cluster first,
			// so a job is not staged under it on any node, then checked
			// against the jobs already staged.
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			endMark, err := s.BeginBackupMark(ctx)
			cancel()
			if err != nil {
				log.Warn().Err(err).Msg("A backup or restore could not record itself in the cluster; it is refused")
				release()
				return func() {}, false
			}
			local := release
			release = func() {
				endMark()
				local()
			}
		}
		if s != nil && s.OwnsUnder(prefix) {
			release()
			return func() {}, false
		}
		return release, true
	}
	if seedErr != nil {
		log.Fatal().Err(seedErr).Msg("Could not read the re-home job journal")
	}

	// #2079: before anything writes (WAL replay, MQTT, compaction, the Raft
	// join all come later), check the store takes a write and serves it
	// back. An SSE-KMS bucket whose key Arc's principal may not use passes
	// HeadBucket and the journal LIST above, then refuses every flush.
	if why := primaryWriteCheckSkip(cfg, storageBackend, licenseHasClustering(licenseClient)); why != "" {
		ev := log.Info()
		if !cfg.Storage.StartupWriteCheck {
			// The operator turned it off: say what that gives up.
			ev = log.Warn()
		}
		ev.Str("reason", why).Msg("Startup write check skipped for the primary store; a store that refuses writes will be found at the first flush")
	} else {
		if err := runStartupWriteCheck(storageBackend, cfg, "hot", log.Logger); err != nil {
			log.Fatal().Err(err).Msg("Startup write check failed on the primary store. " + writeCheckFatalHint)
		}
	}

	// #1626: a database named after a subdirectory Iceberg warehouse would
	// write inside it. Set before any writer starts (MQTT subscriptions start
	// below, long before the Iceberg block), from the same warehouse URI the
	// exporter is given.
	if cfg.Iceberg.Enabled {
		storage.SetWarehouseRootName(iceberg.LayoutFor(storageBackend, icebergWarehouseURI(cfg.Iceberg.Warehouse, storageBackend), cfg.Iceberg.NamespacePrefix).RootName())
	}

	// Peer file replication copies files between per-node disks. On a shared
	// object store every node already reads every file, and the puller only
	// HEADs the whole manifest every catch-up interval and can hold the
	// catch-up query gate shut on a file no peer can serve (#1605). Ignored
	// here, before anything reads the flag, as Helm's shared mode does.
	if ignoreReplicationOnObjectStore(cfg.Cluster.Enabled, cfg.Cluster.ReplicationEnabled, cluster.IsSharedObjectStore(storageBackend)) {
		log.Warn().Str("backend", cfg.Storage.Backend).
			Msg("cluster.replication_enabled is ignored on an object-store backend: every node already reads the shared bucket, so there is nothing to replicate. Set it to false to silence this")
		cfg.Cluster.ReplicationEnabled = false
	}

	// Pattern 2 shared-storage multi-writer mode startup validation.
	// Refuses to start under four conditions that would silently break
	// the multi-writer invariant:
	//
	//   (a) cluster.enabled=false — without the cluster coordinator,
	//       schedulers have a nil ClusterGate (see scheduler wiring in
	//       cmd/arc/main.go) and singleton tasks (retention, CQ, delete,
	//       tiering migration) run unconditionally. Two such "standalone"
	//       nodes pointed at the same bucket would each run retention
	//       against the shared data — duplicate deletes, duplicate writes.
	//       SharedStorageMode is meaningless without clustering.
	//   (b) cfg.Storage.Backend == "local" — per-node filesystems can't
	//       be shared across N writers. Writes would diverge silently.
	//   (c) cluster.role resolves to standalone (the default when unset) —
	//       a standalone-role node votes in Raft and can win leadership,
	//       but IsPrimaryWriter in shared-storage mode requires the writer
	//       role, so with a standalone leader NO node passes the gate and
	//       every singleton task silently stops (the #862 hazard, for the
	//       one role it left open).
	//   (d) license lacks the shared_storage_multi_writer feature — this
	//       is an Enterprise-tier capability that must be explicitly
	//       licensed; running without the gate would be a license bypass.
	//
	// Order matters: cluster.enabled before backend before role before
	// license, so the most upstream misconfig surfaces first. A role Arc
	// does not recognise is left to the ResolveRole check further down.
	if cfg.Cluster.SharedStorageMode {
		if !cfg.Cluster.Enabled {
			log.Fatal().
				Msg("cluster.shared_storage_mode=true requires cluster.enabled=true; without the cluster coordinator there is no leader-election gate and singleton background tasks (retention, CQ, delete, tiering migration) would run on every node")
		}
		if cfg.Storage.Backend == "local" {
			log.Fatal().
				Str("backend", cfg.Storage.Backend).
				Msg("cluster.shared_storage_mode=true requires an object-store backend (s3, minio, azure, azblob or gcs); local-filesystem backend cannot be shared across writers")
		}
		if role, roleErr := cluster.ResolveRole(cfg.Cluster.Role); roleErr == nil && role == cluster.RoleStandalone {
			log.Fatal().
				Str("role", cfg.Cluster.Role).
				Msg("cluster.shared_storage_mode=true requires cluster.role to be writer, reader or compactor; a standalone-role node can win Raft leadership but never passes the primary-writer gate, so retention, CQ, delete and tiering migration would run on no node")
		}
		if licenseClient == nil || !licenseClient.CanUseSharedStorageMultiWriter() {
			log.Fatal().
				Msg("cluster.shared_storage_mode=true requires an Enterprise license with the shared_storage_multi_writer feature; contact sales@basekick.net")
		}
		log.Info().
			Str("backend", cfg.Storage.Backend).
			Msg("Pattern 2 shared-storage multi-writer mode enabled (singleton tasks gate on Raft leader; writer failover suppressed)")
	}
	// The single-writer form of Pattern 2: an object-store cluster without
	// the flag (#1603). Shared-storage mode refuses a standalone role above;
	// so does this, for the same reason, but only with a clustering licence:
	// without one no coordinator is built, nothing is gated, and the node
	// runs as a standalone node does (the no-coordinator Warn below says so).
	// No Raft means no elected primary.
	if objectStoreCluster(cfg.Cluster.Enabled, cfg.Storage.Backend) && !cfg.Cluster.SharedStorageMode {
		if role, roleErr := cluster.ResolveRole(cfg.Cluster.Role); roleErr == nil && role == cluster.RoleStandalone && licenseHasClustering(licenseClient) {
			log.Fatal().Str("role", cfg.Cluster.Role).Str("backend", cfg.Storage.Backend).Msg(objectStoreClusterStandaloneRoleError)
		}
		if cfg.Cluster.RaftDataDir == "" {
			log.Warn().Str("backend", cfg.Storage.Backend).Msg(objectStoreClusterNoRaftWarning)
		}
	}

	// Initialize WAL writer (if enabled) - recovery happens after ArrowBuffer is ready
	var walWriter *wal.Writer
	var walRecovery *wal.Recovery
	var walDisk *wal.DiskMonitor
	if cfg.WAL.Enabled {
		var err error
		walWriter, err = wal.NewWriter(&wal.WriterConfig{
			WALDir:       cfg.WAL.Directory,
			SyncMode:     wal.SyncMode(cfg.WAL.SyncMode),
			MaxSizeBytes: int64(cfg.WAL.MaxSizeMB) * 1024 * 1024,
			MaxAge:       time.Duration(cfg.WAL.MaxAgeSeconds) * time.Second,
			BufferSize:   cfg.WAL.BufferSize,
			SyncBytes:    cfg.WAL.SyncBytes,
			AckMode:      wal.AckMode(cfg.WAL.AckMode),
			AckTimeout:   walAckTimeout(cfg.WAL.AckTimeoutSeconds),
			Logger:       logger.Get("wal"),
		})
		if err != nil {
			log.Fatal().Err(err).Msg("Failed to initialize WAL writer")
		}
		shutdownCoordinator.Register("wal", walWriter, shutdown.PriorityWAL)

		// Prepare recovery (will run after ArrowBuffer is created)
		walRecovery = wal.NewRecovery(cfg.WAL.Directory, logger.Get("wal"))

		// WAL volume disk pressure (#676): armed before the first write.
		walDisk = startWALDiskMonitor(cfg, walWriter)
		if walDisk != nil {
			shutdownCoordinator.Register("wal-disk-monitor", walDisk, shutdown.PriorityWAL)
		}

		walLog := log.Info().
			Str("directory", cfg.WAL.Directory).
			Str("sync_mode", cfg.WAL.SyncMode).
			Str("ack_mode", cfg.WAL.AckMode).
			Bool("ack_mode_auto", cfg.WAL.AckModeAuto).
			Int("ack_timeout_seconds", cfg.WAL.AckTimeoutSeconds).
			Int("max_size_mb", cfg.WAL.MaxSizeMB).
			Int("max_age_seconds", cfg.WAL.MaxAgeSeconds).
			Bool("disk_pressure_enabled", walDisk != nil)
		if walDisk != nil {
			reserve, offPoint := walDisk.Levels()
			walLog = walLog.
				Int("disk_min_free_mb_configured", cfg.WAL.DiskMinFreeMB).
				Int64("disk_reserve_bytes", reserve).
				Int64("disk_pressure_off_bytes", offPoint).
				Int("max_directory_mb", cfg.WAL.MaxDirectoryMB)
		}
		walLog.Msg("WAL enabled")
	} else {
		log.Info().Msg("WAL is DISABLED - data durability relies on immediate Parquet flushes")
	}

	// Initialize Arrow buffer (optionally with WAL)
	log.Info().
		Int("flush_workers", cfg.Ingest.FlushWorkers).
		Int("shard_count", cfg.Ingest.ShardCount).
		Int("flush_queue_size", cfg.Ingest.FlushQueueSize).
		Msg("Initializing Arrow buffer with ingestion config")
	arrowBuffer := ingest.NewArrowBuffer(&cfg.Ingest, storageBackend, logger.Get("arrow"))
	// x-arc-wait: visible (#1759) and x-arc-freshness: flush (#1760) flush
	// measurements early through the per-key flush ledger: enabled once, so
	// the two share one forced-flush budget (the first budget would win
	// anyway), before WAL recovery and the first flushes so its limiter sees
	// every detach. A fresh query also needs per-task tracking, which must
	// be on before recovery's first detach: a task detached before it is
	// not tracked.
	if keyFlushLedgerEnabled(cfg) {
		arrowBuffer.EnableKeyFlushLedger(ingest.ForceBudget{})
		log.Info().
			Bool("visible_writes", writeForcingEnabled(cfg)).
			Bool("fresh_queries", freshFlushEnabled(cfg)).
			Msg("Measurements may be flushed early (ingest.wait_visible_enabled, query.fresh_flush_enabled): per-measurement flush ledger on, one budget shared")
	}
	if freshFlushEnabled(cfg) {
		arrowBuffer.EnableKeyFlushTracking()
		log.Info().
			Int("fresh_flush_min_interval_ms", cfg.Query.FreshFlushMinIntervalMS).
			Int("fresh_flush_max_waiters", cfg.Query.FreshFlushMaxWaiters).
			Msg("Queries may flush and wait for the measurements they read (query.fresh_flush_enabled): flush task tracking on")
	}
	// Grace days 7-14 of an expired license refuse live ingestion (503,
	// X-Arc-Ingest-Refused: license_grace); replay, CQ and compaction writes
	// are never refused.
	if licenseClient != nil {
		arrowBuffer.SetLicenseWriteGate(licenseClient.WritesStopped)
	}
	// Writes are refused with a retryable 503 while the rows waiting to be
	// flushed are at this limit (#1468): off by default, "auto" is half the
	// memory limit.
	if limit := arrowBuffer.MaxBufferedBytes(); limit > 0 {
		log.Info().
			Int64("max_buffered_bytes", limit).
			Bool("auto", cfg.Ingest.MaxBufferedBytesAuto).
			Uint64("memory_limit_bytes", arrowBuffer.MemoryLimitBytes()).
			Msg("Ingest buffered-bytes limit set")
	} else {
		log.Info().
			Bool("auto", cfg.Ingest.MaxBufferedBytesAuto).
			Msg("Ingest buffered-bytes limit off (ingest.max_buffered_bytes = 0, the default, or auto without a detected memory limit)")
	}
	// Ingest counts rows stamped past file-level time pruning's margin
	// whether or not the feature is on (it is by default), so the risk is
	// visible on every node that flushes. Set before WAL recovery and the
	// first flushes.
	arrowBuffer.SetFutureStampMargin(time.Duration(cfg.Query.FileTimePruningMarginSeconds) * time.Second)
	if walWriter != nil {
		arrowBuffer.SetWAL(walWriter)
		// Before WAL recovery: a cluster node neither writes nor adopts flush
		// intents (#1646); there an adopted file would also need the manifest
		// registration a crash may have skipped.
		arrowBuffer.SetClusterMode(cfg.Cluster.Enabled)
	}
	if walDisk != nil {
		arrowBuffer.SetWALDiskGate(walDisk)
	}
	// Every file this node flushes is announced to the cluster manifest
	// through the registration outbox (#1206, #1209), including startup WAL
	// recovery below and MQTT ingest, which flush before the coordinator is
	// up. Must be set before recovery runs; its drain starts in the cluster
	// block.
	registrationOutbox := newRegistrationOutbox(cfg, licenseHasClustering(licenseClient), logger.Get("file-registrar"))
	if registrationOutbox != nil {
		arrowBuffer.SetFileRegistrar(registrationOutbox)
		// On a shared object store the writer publishes what it has pending
		// for the orphan sweep, which runs on another node (#1214). Set
		// before the hand-off or an abandon, which both publish.
		if cluster.IsSharedObjectStore(storageBackend) {
			registrationOutbox.SetPendingPublisher(storageBackend, cluster.ResolveNodeID(cfg.Cluster.NodeID))
		}
		// Refused registrations are parked out of the query path (#1207
		// S4b); a move a crash interrupted is finished here.
		if lb, ok := storageBackend.(*storage.LocalBackend); ok {
			registrationOutbox.SetLocalParking(cluster.LocalParking{Base: lb.GetBasePath()})
		}
	}
	enableWALCoverage(cfg, arrowBuffer, walWriter, registrationOutbox, logger.Get("arrow"))
	// The registration hold (#1207 S4c): WAL entries of a covered batch stay
	// until its file is registered, across restarts — the outbox journal is
	// the authority. Wired whatever cluster.wal_coverage says now: a journal
	// written by a start with it on still holds covered files.
	walHold := walCoverageHold(registrationOutbox)
	if walWriter != nil && walHold != nil {
		walWriter.SetCoverageHold(walHold)
	}
	// A file recovery quarantines no longer holds replayable entries: the
	// writer stops waiting for those of this process (#1225). Only the
	// periodic pass can quarantine a file this process wrote; at startup
	// every file is an earlier one and this only forgets the path.
	walQuarantined := func(path, quarantinedAs string) {
		if walWriter != nil {
			walWriter.Quarantined(path, quarantinedAs)
		}
	}
	// Bound ArrowBuffer.Close, which now WAITS for flushes in progress instead
	// of cancelling them (#1007).
	//
	// The buffer is one component among several, and the coordinator invokes a
	// component's Close with no context — it checks its own deadline only
	// BETWEEN components. So a Close that consumes the whole budget makes the
	// coordinator skip everything registered after it, including the `wal`
	// component. wal.Writer.Close is what closes the writer's done channel and
	// performs the final drain-and-sync of its async entry channel, so skipping
	// it retains a WAL that is missing its newest entries — unrecoverable loss,
	// and strictly worse than the records this change is saving.
	//
	// A live SIGTERM run with shutdown_timeout=5 and 60s-per-write storage
	// showed exactly that: Close returned within its budget but AT the
	// coordinator's deadline, and field-schema, wal-purge and wal were all
	// skipped. Hence a fraction, not the whole budget.
	//
	// Half, and deliberately WITHOUT a floor. A floor large enough to be useful
	// is larger than the whole budget at low settings — a 2s floor against
	// shutdown_timeout=2 hands Close 100% of the coordinator's time and
	// reintroduces the skip it was meant to prevent. Half is the honest rule at
	// every value: the components after the buffer are a SQLite close, the WAL's
	// final sync and the storage/database closes, all fast, plus the Iceberg
	// export's final drain and Glue flush (#1886), which bound themselves to
	// what is left of the budget. Giving Close less
	// time only means more records stay in the WAL to be replayed, which is
	// recoverable; starving the WAL writer's sync is not.
	//
	// The coordinator keeps this half, plus a tenth for what closes after
	// the buffer, out of the hooks' reach (SetComponentReserve, #1644): the
	// hooks run on a deadline that leaves it, so a long HTTP drain or the
	// cluster ready drain no longer eats into it. A hook that overruns that
	// deadline by more than the tenth still can; Close bounds itself and
	// cannot see the coordinator's remaining time.
	//
	// shutdownTimeout is the validated duration (server.shutdown_timeout with
	// the non-positive fallback already applied above), not the raw config int.
	arrowBuffer.SetCloseBudget(shutdownTimeout / 2)
	shutdownCoordinator.Register("arrow-buffer", arrowBuffer, shutdown.PriorityBuffer)

	// Measurement field schema registry (#914). Ingest folds every flushed
	// file's schema into the measurement's stored anchor under _schema/;
	// the query rewriter lists a local copy of that anchor first in every
	// read_parquet so fields bind independently of the selected time range.
	// The local copies live under the upload dir, which is inside DuckDB's
	// allowed_directories.
	fieldSchemaRegistry := fieldschema.New(storageBackend, db.DB(), fieldschema.Options{
		Enabled:           cfg.Query.StableSchema,
		Bootstrap:         cfg.Query.StableSchemaBootstrap,
		BootstrapMaxFiles: cfg.Query.StableSchemaBootstrapMaxFiles,
		LocalDir:          uploadDir,
	}, logger.Get("fieldschema"))
	fieldSchemaCtx, cancelFieldSchema := context.WithCancel(context.Background())
	fieldSchemaRegistry.Start(fieldSchemaCtx)
	shutdownCoordinator.Register("field-schema", shutdownFunc(func() error {
		cancelFieldSchema()
		fieldSchemaRegistry.Stop()
		return nil
	}), shutdown.PriorityBuffer)
	arrowBuffer.SetFieldSchema(fieldSchemaRegistry)
	if cfg.Query.StableSchema {
		log.Info().
			Bool("bootstrap", cfg.Query.StableSchemaBootstrap).
			Int("bootstrap_max_files", cfg.Query.StableSchemaBootstrapMaxFiles).
			Msg("Stable measurement field schema enabled (query.stable_schema)")
	}

	// Purge WAL files after ArrowBuffer has flushed (priority 30) and before the
	// WAL writer closes (priority 40), so recovery does not replay data that is
	// already persisted.
	//
	// This MUST be registered as a component, not a hook: the coordinator runs
	// every hook before any component (see Coordinator.Shutdown), so a hook at
	// priority 35 would run BEFORE the arrow-buffer component at 30 and purge
	// the WAL while the data was still only in memory.
	//
	// The purge is additionally gated on the flush having actually succeeded.
	// Purging after a failed flush (an object-store outage, expired
	// credentials, a flush timeout) destroys the only remaining copy of that
	// data — a graceful SIGTERM would lose records that a SIGKILL would have
	// preserved (#803). Retaining a WAL that turns out to be redundant costs
	// one idempotent replay on the next start; the periodic maintenance purge
	// reclaims it afterwards.
	if walWriter != nil {
		shutdownCoordinator.Register("wal-purge", shutdownFunc(func() error {
			if !arrowBuffer.CloseFlushedCleanly() {
				// Same retention, two different causes. Sending an operator to
				// "the buffer flush errors logged above" when a recovery pass
				// merely kept a file points them at logs that do not exist.
				if arrowBuffer.RetainedForWALRecoveryOnly() {
					log.Warn().
						Msg("Retaining WAL files: a WAL recovery pass is still outstanding — files were kept, a flush barrier failed, " +
							"or the pass returned an error. No buffer flush failed. Those files will be replayed on next startup; " +
							"do not clear the WAL directory.")
					return nil
				}
				log.Error().
					Msg("Retaining WAL files: buffer flush did not complete cleanly on shutdown. " +
						"Unflushed records remain in the WAL and will be replayed on next startup. " +
						"Investigate the buffer flush errors logged above before clearing the WAL directory.")
				return nil
			}
			// Files whose batches still wait to register stay for the next
			// start (#1207 S4c): purge by the same rules as the running node.
			if registrationOutbox != nil && registrationOutbox.HoldsCoverage() {
				deleted, err := walWriter.PurgeFlushed(walWriter.MinUnflushedSequence())
				if err != nil {
					log.Error().Err(err).Msg("Failed to purge WAL files on shutdown")
				}
				released, rerr := walWriter.ReleaseRetained()
				if rerr != nil {
					log.Error().Err(rerr).Msg("Failed to release retained WAL files on shutdown")
				}
				log.Info().Int("deleted", deleted+released).Int("kept_for_registration", walWriter.HeldFiles()).
					Msg("Kept WAL files whose batches are waiting for their files to register; the next start keeps them until they do")
				return nil
			}
			deleted, err := walWriter.PurgeAll()
			if err != nil {
				log.Error().Err(err).Msg("Failed to purge WAL files on shutdown")
				return err
			}
			if deleted > 0 {
				log.Info().Int("deleted", deleted).Msg("Purged WAL files after clean buffer flush")
			}
			return nil
		}), 35) // Between PriorityBuffer(30) and PriorityWAL(40)
	}

	// Run WAL recovery NOW that ArrowBuffer is ready
	if walRecovery != nil {
		// Create shared recovery callback to avoid code duplication
		recoveryCallback := createWALRecoveryCallback(arrowBuffer, logger.Get("wal-recovery"))
		columnarCallback := createColumnarRecoveryCallback(arrowBuffer, logger.Get("wal-recovery"))

		// SkipActiveFile is REQUIRED (#594): the WAL writer was created
		// above and has already rotated in its active (header-only) file.
		// Without the skip, recovery treats that file as an empty leftover
		// and DELETES it — the writer then appends to an unlinked inode for
		// the whole session and the WAL provides no crash durability. The
		// periodic flush-failure recovery below always passed this; the
		// startup call was the one that forgot.
		startupActiveFile := ""
		if walWriter != nil {
			startupActiveFile = walWriter.CurrentFile()
		}

		// Parent finalization waits for WAL queue capacity instead of dropping
		// on a full queue, the same trade the forced maintenance rotation took
		// (#1009). It needs its OWN deadline: the startup pass runs on
		// context.Background(), so threading the pass context alone would bound
		// nothing. Same source as the rotation timeout below.
		checkpointRecovered := newCheckpointRecovered(walWriter,
			time.Duration(cfg.Ingest.FlushTimeoutSeconds)*time.Second)

		// Mirrors RecoveryStats.PartialRowEntries: 1 while the last pass left
		// partially checkpointed row ranges on disk, which is the state an
		// older binary replays in full. Makes the downgrade guidance checkable.
		updatePartialRowRecovery := func(stats *wal.RecoveryStats) {
			if stats == nil {
				return
			}
			metrics.Get().SetWALPartialRowRecoveryPending(stats.PartialRowEntries > 0)
		}
		// NOTE: no MinFileAge here — startup recovery runs exactly once,
		// before any ingest, so there is no rotation race (the active file
		// is fully identified by SkipActiveFile), and a just-crashed
		// server's WAL file may legitimately be seconds old. Skipping it
		// would strand its data until the next restart. The age guard is
		// for the PERIODIC flush-failure recovery below, where ingest (and
		// therefore rotation) is live during the scan.
		recoveryStats, err := walRecovery.RecoverWithOptions(context.Background(), recoveryCallback, &wal.RecoveryOptions{
			SkipActiveFile:                 startupActiveFile,
			BatchSize:                      cfg.WAL.RecoveryBatchSize,
			ColumnarCallbackWithTagColumns: columnarCallback,
			TrackedRowCallback:             createTrackedWALRecoveryCallback(arrowBuffer, logger.Get("wal-recovery")),
			ValidateTrackedRows:            validateTrackedWALRecoveryRows,
			CheckpointRecovered:            checkpointRecovered,
			AdoptIntent:                    arrowBuffer.AdoptFlushedFile,
			BeforeDelete:                   arrowBuffer.NewRecoveryFlushBarrier(),
			BarrierBatchFiles:              16,
			BarrierBatchRows:               cfg.Ingest.MaxBufferSize,
			MaxReplayFailures:              3,
			Held:                           walHold,
			OnQuarantine:                   walQuarantined,
		})
		recoveryNeedsRetry := err != nil
		if err != nil {
			log.Error().Err(err).Msg("WAL recovery failed")
		}
		if recoveryStats != nil {
			if recoveryStats.RecoveredFiles > 0 || len(recoveryStats.Retained) > 0 {
				// Track recovery metrics
				metrics.Get().IncWALRecoveryTotal()
				metrics.Get().IncWALRecoveryRecords(int64(recoveryStats.RecoveredEntries))
				log.Info().
					Int("files", recoveryStats.RecoveredFiles).
					Int("batches", recoveryStats.RecoveredBatches).
					Int("entries", recoveryStats.RecoveredEntries).
					Int("corrupted", recoveryStats.CorruptedEntries).
					Int("retained", len(recoveryStats.Retained)).
					Dur("duration", recoveryStats.RecoveryDuration).
					Msg("WAL recovery complete")
			}
			if recoveryStats.KeptFiles > 0 || recoveryStats.BarrierFailures > 0 {
				recoveryNeedsRetry = true
			}
			updatePartialRowRecovery(recoveryStats)
		}
		if recoveryNeedsRetry {
			arrowBuffer.MarkWALRecoveryPending()
		}
		if walWriter != nil && recoveryStats != nil {
			walWriter.AdoptRetained(recoveryStats.Retained)
			metrics.Get().SetWALHeldFiles(int64(walWriter.HeldFiles()))
		}

		walSizeLogger := logger.Get("wal-maintenance")
		updateWALDirectoryBytes := func() {
			bytes, err := wal.DirectoryBytes(cfg.WAL.Directory)
			if err != nil {
				walSizeLogger.Warn().Err(err).Msg("Failed to sample WAL directory size")
				return
			}
			metrics.Get().SetWALDirectoryBytes(bytes)
		}
		updateWALDirectoryBytes()

		// Start periodic WAL maintenance goroutine.
		// Two modes:
		//   Normal:   purge rotated WAL files below the unflushed floor, plus
		//             files with no tracked sequences once older than safeAge
		//   Recovery: when a flush failure is detected (S3 outage), replay WAL files
		//             to re-buffer data that was cleared from buffers after failed flush
		walMaintenanceCtx, walMaintenanceCancel := context.WithCancel(context.Background())
		shutdownCoordinator.RegisterHook("wal-periodic-maintenance", func(ctx context.Context) error {
			walMaintenanceCancel()
			return nil
		}, shutdown.PriorityBuffer)

		recoveryInterval := time.Duration(cfg.WAL.RecoveryIntervalSeconds) * time.Second
		go func() {
			ticker := time.NewTicker(recoveryInterval)
			defer ticker.Stop()
			bytesTicker := time.NewTicker(15 * time.Second)
			defer bytesTicker.Stop()
			walLogger := logger.Get("wal-maintenance")
			purgePass := &walPurgePass{writer: walWriter, logger: walLogger}

			// Prompt purge (#676): the writer hints on every rotation and
			// floor release, and the purge runs here, at most once a second
			// with a trailing pass, so it never interleaves with the
			// recovery pass below. The periodic tick stays as a backstop.
			// The directory-size sample stays on its own ticker.
			var purgeHint <-chan struct{}
			if walWriter != nil {
				purgeHint = walWriter.PurgeHint()
			}
			promptPurge := newWALPurgeLimiter(walPromptPurgeInterval, purgePass.prompt)
			defer promptPurge.stop()
			// One pass at start: files startup recovery retained, and flush
			// proof it unpinned (#1222), need not wait for the first rotation.
			if walWriter != nil {
				promptPurge.hint()
			}

			for {
				select {
				case <-walMaintenanceCtx.Done():
					return
				case <-bytesTicker.C:
					updateWALDirectoryBytes()
				case <-purgeHint:
					promptPurge.hint()
				case <-promptPurge.trailing():
					promptPurge.fire()
				case <-ticker.C:
					if arrowBuffer.HasFlushFailure() {
						// Storage failure detected — replay WAL files to recover data
						// that was cleared from buffers after failed flush
						walLogger.Info().Msg("Flush failure detected, attempting WAL recovery")

						// ORDER MATTERS, and it is: read the failure
						// generation, rotate, barrier, read checkpoints, purge,
						// recover.
						//
						// The expected generation is read first, before the
						// rotation: a flush failing after the rotation holds
						// rows in the new active file, which this pass skips;
						// reading the generation later absorbs that failure,
						// and the reset would clear the latch over rows that
						// exist only in the WAL, which a clean shutdown then
						// purges (#1938). A failure before this read holds rows
						// appended before the rotation, in files this pass
						// scans. A failure after it keeps the latch for one
						// more pass, even when its rows were replayed here.
						//
						// Rotation comes before the barrier so that every
						// append racing this pass lands in a file whose fate
						// this pass decides.
						// Barriering first instead leaves a window — between the
						// barrier returning and the rotation command being
						// dequeued — in which a tracked append lands in the
						// file about to become previousActiveFile. That file is
						// then exempted from MinFileAge below, so recovery
						// replays an entry no checkpoint covers into a buffer
						// that still holds the live copy, and nothing
						// de-duplicates rows.
						failureGeneration := arrowBuffer.FlushFailureGeneration()
						previousActiveFile := ""
						activeFile := ""
						var activeCheckpointHashes []string
						if walWriter != nil {
							previousActiveFile = walWriter.CurrentFile()
							rotationTimeout := time.Duration(cfg.Ingest.FlushTimeoutSeconds) * time.Second
							if rotationTimeout <= 0 {
								rotationTimeout = 30 * time.Second
							}
							rotationCtx, cancelRotation := context.WithTimeout(walMaintenanceCtx, rotationTimeout)
							rotationErr := walWriter.RotateContext(rotationCtx)
							cancelRotation()
							if rotationErr != nil {
								walLogger.Error().Err(rotationErr).Msg("Failed to rotate WAL before recovery; retaining files for the next pass")
								continue
							}
							activeFile = walWriter.CurrentFile()
						}

						// Settle older async flushes and all current buffers before
						// reading checkpoints. Otherwise a checkpoint written by an
						// in-flight worker could land after recovery's checkpoint scan.
						//
						// After the rotation above, this also flushes whatever the
						// window-era appends put in previousActiveFile, and their
						// checkpoints land in the NEW active file — which is read
						// into AdditionalCheckpointHashes below, so recovery skips
						// them. Appends during the barrier go to the new active
						// file, which recovery skips entirely.
						if err := arrowBuffer.FlushAllAndWait(walMaintenanceCtx); err != nil {
							walLogger.Error().Err(err).Msg("WAL recovery pre-barrier failed; retaining WAL files for the next pass")
							continue
						}
						if walRecoveryAfterPreBarrier != nil {
							walRecoveryAfterPreBarrier()
						}

						if walWriter != nil {
							// Read AFTER the barrier, so the checkpoints it just
							// wrote for previousActiveFile are included.
							activeCheckpointHashes, err = walWriter.CurrentCheckpointHashes()
							if err != nil {
								walLogger.Error().Err(err).Msg("Failed to read active WAL checkpoints; skipping recovery to avoid duplicate replay")
								continue
							}

							deleted, purgeErr := walWriter.PurgeFlushed(walWriter.MinUnflushedSequence())
							if purgeErr != nil {
								walLogger.Error().Err(purgeErr).Msg("WAL purge before recovery failed")
							} else if deleted > 0 {
								walLogger.Info().Int("deleted", deleted).Msg("Purged old WAL files before recovery")
							}
						}
						stats, err := walRecovery.RecoverWithOptions(walMaintenanceCtx, recoveryCallback, &wal.RecoveryOptions{
							SkipActiveFile:                 activeFile,
							AdditionalCheckpointHashes:     activeCheckpointHashes,
							MinFileAge:                     5 * time.Second,
							MinFileAgeExemptFiles:          []string{previousActiveFile},
							BatchSize:                      cfg.WAL.RecoveryBatchSize,
							ColumnarCallbackWithTagColumns: columnarCallback,
							TrackedRowCallback:             createTrackedWALRecoveryCallback(arrowBuffer, walLogger),
							ValidateTrackedRows:            validateTrackedWALRecoveryRows,
							CheckpointRecovered:            checkpointRecovered,
							AdoptIntent:                    arrowBuffer.AdoptFlushedFile,
							BeforeDelete:                   arrowBuffer.NewRecoveryFlushBarrier(),
							BarrierBatchFiles:              16,
							BarrierBatchRows:               cfg.Ingest.MaxBufferSize,
							MaxReplayFailures:              3,
							Held:                           walHold,
							OnQuarantine:                   walQuarantined,
						})
						if walWriter != nil && stats != nil {
							walWriter.AdoptRetained(stats.Retained)
						}
						// Before the error branch: the recovery Warn fires from
						// inside the pass whatever its outcome, so a gauge
						// updated only on success would contradict it — and a
						// failed pass is when the residue is most likely.
						updatePartialRowRecovery(stats)
						if err != nil {
							walLogger.Error().Err(err).Msg("WAL recovery after flush failure failed")
						} else {
							if stats.RecoveredFiles > 0 {
								metrics.Get().IncWALRecoveryTotal()
								metrics.Get().IncWALRecoveryRecords(int64(stats.RecoveredEntries))
								walLogger.Info().
									Int("files", stats.RecoveredFiles).
									Int("entries", stats.RecoveredEntries).
									Int("kept_files", stats.KeptFiles).
									Int("barrier_failures", stats.BarrierFailures).
									Msg("WAL recovery after flush failure complete")
							}
							if stats.KeptFiles == 0 && stats.BarrierFailures == 0 {
								if !arrowBuffer.ResetFlushFailure(failureGeneration) {
									walLogger.Info().Msg("A newer flush failure arrived during WAL recovery; keeping recovery armed")
								}
							}
						}
						updateWALDirectoryBytes()
						// Recovery may have deleted earlier process files
						// that pinned this process's flush proof (#1222).
						promptPurge.hint()
					} else {
						// Tracked files are reclaimed below the durable sequence
						// floor. Files outside that floor remain for recovery; age
						// is not evidence that their data reached storage.
						deleted, err := walWriter.PurgeFlushed(walWriter.MinUnflushedSequence())
						if err != nil {
							walLogger.Error().Err(err).Msg("Periodic WAL purge failed")
						} else if deleted > 0 {
							walLogger.Info().Int("deleted", deleted).Msg("Periodic WAL cleanup complete")
						}
						updateWALDirectoryBytes()
					}
					// Files recovery retained for the registration hold
					// (#1207 S4c) go once their batches are registered.
					if walWriter != nil {
						purgePass.releaseRetained()
					}
				}
			}
		}()
		log.Info().Dur("interval", recoveryInterval).Msg("Periodic WAL maintenance enabled")
	}

	// MQTT is initialized after the auth manager (below) so it can share the
	// auth manager's SQLite handle rather than opening a second connection to
	// the same file (#329).
	var mqttManager mqtt.Manager

	// Initialize AuthManager (if enabled)
	var authManager *auth.AuthManager
	// Phase A: assigned inside the auth-enabled branch below; invoked
	// either immediately (OSS / non-clustered) or after the Raft proposer
	// is wired (cluster mode). Function scope so the cluster wire-up branch
	// can reach it. `bootstrapRan` tracks whether the closure has been
	// invoked, so the cluster-init-failure fallback later in main() can
	// detect "deferred but never ran" without double-banners on the
	// happy path.
	var runInitialTokenBootstrap func()
	var bootstrapRan bool
	if cfg.Auth.Enabled {
		authManager, err = auth.NewAuthManager(
			cfg.Auth.DBPath,
			time.Duration(cfg.Auth.CacheTTL)*time.Second,
			cfg.Auth.MaxCacheSize,
			logger.Get("auth"),
		)
		if err != nil {
			log.Fatal().Err(err).Msg("Failed to initialize auth manager")
		}
		shutdownCoordinator.Register("auth", authManager, shutdown.PriorityAuth)

		// Restrict SQLite database file permissions (contains auth tokens, audit logs, etc.)
		if err := os.Chmod(cfg.Auth.DBPath, 0600); err != nil {
			log.Warn().Err(err).Str("path", cfg.Auth.DBPath).Msg("Failed to set database file permissions")
		}

		// auth.platform_token (#2028): the managed host's admin credential,
		// applied at every start before the first-run bootstrap (so the
		// bootstrap does not count it as an existing token) and before any
		// route is registered (so its protection is on from the first
		// request). Standalone only: config refuses it with cluster.enabled.
		// Fatal on failure: the setting exists so the host always has a
		// working credential, and with it set no first-run token is
		// generated either, so starting without it would leave an instance
		// the host cannot reach. The value is never logged.
		if cfg.Auth.PlatformToken != "" {
			applyCtx, cancelApply := context.WithTimeout(context.Background(), 30*time.Second)
			_, err := authManager.ApplyPlatformToken(applyCtx, cfg.Auth.PlatformToken)
			cancelApply()
			if err != nil {
				log.Fatal().Err(err).Msg("Failed to apply auth.platform_token; not starting without the platform admin token")
			}
		}

		// Create initial admin token on first run.
		// With auth.platform_token set, EnsureInitialToken generates nothing
		// (the host has its credential); a configured bootstrap token is
		// still installed on a database with no other token.
		// ARC_AUTH_BOOTSTRAP_TOKEN: use a known token value instead of generating a random one.
		// ARC_AUTH_FORCE_BOOTSTRAP: add a recovery admin token without removing existing tokens (recovery path).
		//
		// Phase A (Cluster Auth Convergence): when the node is going to enter
		// cluster mode AND has a working Enterprise license that includes
		// clustering, defer the bootstrap until AFTER SetRaftProposer has
		// flipped the AuthManager onto the Raft path. Otherwise every node
		// independently creates its own admin token in its own SQLite (the
		// original OSS behaviour) and four banners print instead of one.
		runInitialTokenBootstrap = func() {
			bootstrapRan = true
			var bootstrapToken string
			var bootstrapErr error
			// Bound the bootstrap retry loop. 30s matches the upstream
			// WaitForLeader ceiling and leaves headroom for the inner
			// retry's worst case: 4 attempts × proposeTimeout (5s) +
			// exp backoff (250+500+1000ms ≈ 1.75s) ≈ 22s. If the cluster
			// genuinely never elects a leader the timeout cancels the
			// loop cleanly and we surface the error rather than blocking
			// startup indefinitely. Internal review #2 (post-Gemini round
			// 3) flagged the previous 10s ceiling as too tight against
			// proposeTimeout=5s.
			bootstrapCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			// auth.force_bootstrap acts only with a configured token: without
			// one the generated first-run path runs, and the banner says so.
			configured, recovery := bootstrapMode(cfg.Auth.BootstrapToken, cfg.Auth.ForceBootstrap)
			if recovery {
				bootstrapToken, bootstrapErr = authManager.ForceAddRecoveryToken(bootstrapCtx, cfg.Auth.BootstrapToken)
			} else if configured {
				bootstrapToken, bootstrapErr = authManager.EnsureInitialTokenWithValue(bootstrapCtx, cfg.Auth.BootstrapToken)
			} else {
				bootstrapToken, bootstrapErr = authManager.EnsureInitialToken(bootstrapCtx)
			}
			if bootstrapErr != nil {
				log.Error().Err(bootstrapErr).Msg("Failed to create initial admin token")
			} else if bootstrapToken != "" {
				// Print the banner to stderr (bypasses structured logging). The token
				// value is shown only when Arc generated it; see printBootstrapBanner.
				printBootstrapBanner(os.Stderr, bootstrapToken, configured, recovery)
			}
		}

		// Decide whether bootstrap can run inline or must wait for the Raft
		// proposer to be wired. We check the same preconditions the cluster
		// init block at line 1157 checks, so a "yes" here is guaranteed to
		// reach the proposer-wiring branch below.
		willEnterClusterMode := cfg.Cluster.Enabled &&
			licenseClient != nil &&
			licenseClient.GetLicense() != nil &&
			licenseClient.GetLicense().HasFeature(license.FeatureClustering)
		if !willEnterClusterMode {
			runInitialTokenBootstrap()
		} else {
			log.Info().Msg("Deferring initial token bootstrap until cluster Raft proposer is wired (Phase A)")
		}

		log.Info().
			Str("db_path", cfg.Auth.DBPath).
			Int("cache_ttl", cfg.Auth.CacheTTL).
			Int("max_cache_size", cfg.Auth.MaxCacheSize).
			Msg("Authentication enabled")
	} else {
		log.Warn().Msg("Authentication is DISABLED - all endpoints are public")
	}

	// Initialize MQTT Subscription Manager (if enabled).
	//
	// Placed after the auth manager so it can borrow that SQLite handle. MQTT
	// metadata lives in the same file as auth (cfg.Auth.DBPath); opening a
	// second pool against it put two independent single-connection writers in
	// contention for one write lock (#329).
	if cfg.MQTT.Enabled {
		// Get encryption key from environment (required for subscriptions with passwords)
		encryptionKey, keyErr := mqtt.GetEncryptionKey()
		if keyErr != nil {
			log.Fatal().Err(keyErr).Msg("Invalid ARC_ENCRYPTION_KEY - must be 32 bytes (base64 or hex encoded)")
		}
		if encryptionKey == nil {
			log.Warn().Msg("ARC_ENCRYPTION_KEY not set - MQTT subscriptions with passwords will be rejected")
		}

		// Create password encryptor (will be NilEncryptor if no key - rejects passwords)
		encryptor, err := mqtt.NewPasswordEncryptor(encryptionKey)
		if err != nil {
			log.Fatal().Err(err).Msg("Failed to create password encryptor")
		}

		// Borrow the auth manager's handle when there is one. MQTT and auth are
		// enabled independently, so authManager may be nil here; in that case
		// the repository opens and owns its own handle, as it always did.
		mqttDBPath := cfg.Auth.DBPath
		if mqttDBPath == "" {
			mqttDBPath = "./data/arc.db" // Shared SQLite database
		}

		var mqttRepo *mqtt.Repository
		if authManager != nil {
			mqttRepo, err = mqtt.NewRepository(authManager.GetDB(), encryptionKey, logger.Get("mqtt-repo"))
		} else {
			mqttRepo, err = mqtt.NewSQLiteRepository(mqttDBPath, encryptionKey, logger.Get("mqtt-repo"))
		}
		if err != nil {
			log.Fatal().Err(err).Msg("Failed to initialize MQTT repository")
		}

		// Create subscription manager
		subscriptionManager := mqtt.NewSubscriptionManager(mqttRepo, encryptor, arrowBuffer, logger.Get("mqtt"))
		subscriptionManager.SetLimits(mqtt.Limits{
			MaxMessageBytes: cfg.MQTT.MaxMessageBytes,
			MaxQueuedBytes:  cfg.MQTT.MaxQueuedBytes,
			MaxDecodeBytes:  cfg.MQTT.MaxDecodeBytes,
		})
		mqttManager = subscriptionManager
		// Subscriptions wait at the broker while the WAL volume is under disk
		// pressure (#676), as while writes are fenced.
		if walDisk != nil {
			walDisk.OnChange(subscriptionManager.SetWALDiskPressure)
		}
		// And while the rows waiting to be flushed are at
		// ingest.max_buffered_bytes (#1468), when that limit is on.
		if arrowBuffer.MaxBufferedBytes() > 0 {
			arrowBuffer.OnBufferFullChange(subscriptionManager.SetBufferFull)
		}
		// And while the WAL refuses durable acknowledgements (#1502): a
		// stalled or failing device. Never set in queued mode, where no
		// write waits on a sync.
		if walWriter != nil {
			walWriter.OnDurableAckChange(subscriptionManager.SetWALNotDurable)
		}
		// And while the expired license's grace period stops ingestion.
		if licenseClient != nil {
			licenseClient.OnWritesStoppedChange(subscriptionManager.SetLicenseWritesStopped)
		}

		// Start manager (loads and starts auto_start subscriptions). On a
		// cluster node it starts after the coordinator, so its writes pass the
		// ingest fence from the first message (#1207).
		if !cfg.Cluster.Enabled {
			if err := mqttManager.Start(context.Background()); err != nil {
				log.Warn().Err(err).Msg("Some MQTT subscriptions failed to auto-start")
			}
		}

		// Register shutdown hook
		shutdownCoordinator.RegisterHook("mqtt-manager", func(ctx context.Context) error {
			return mqttManager.Shutdown(ctx)
		}, shutdown.PriorityIngest)

		log.Info().
			Bool("encryption_enabled", encryptionKey != nil).
			Bool("shared_db", authManager != nil).
			Int64("max_message_bytes", cfg.MQTT.MaxMessageBytes).
			Int64("max_queued_bytes", cfg.MQTT.MaxQueuedBytes).
			Int64("max_decode_bytes", cfg.MQTT.MaxDecodeBytes).
			Msg("MQTT subscription manager enabled")
	} else {
		log.Debug().Msg("MQTT subscription manager is disabled")
	}

	// Initialize Compaction (if enabled)
	var hourlyScheduler *compaction.Scheduler
	var dailyScheduler *compaction.Scheduler
	var compactionManager *compaction.Manager
	// Phase 4: build the compaction role gate from config. When clustering
	// is enabled, only nodes with RoleCompactor actually run compaction —
	// the gate is consulted at Scheduler.Start() and TriggerNow(). OSS and
	// standalone deployments pass a nil gate (compactionGate below) and
	// skip the role check entirely, preserving pre-Phase-4 behavior.
	//
	// Two interface variables over ONE gate value (#1152): the schedulers
	// take compaction.ClusterGate, and the API handler takes
	// api.CompactionGate, which additionally reports the lease holder so a
	// refusal can name it. Both are assigned from the same pointer here, so
	// the manual trigger and the scheduled cycles can never disagree about
	// whether this node may compact, and setCoordinator below upgrades both
	// to lease mode at once.
	//
	// Both must stay INTERFACE variables assigned only inside this branch.
	// Declaring either as *compactionClusterGate would hand the handler a
	// non-nil interface wrapping a nil pointer in OSS, which passes the
	// handler's nil check and then panics in CanCompact — the #713 shape.
	// TestCompactionGateNilInterfaceConversionIssue1152 pins this.
	var compactionGate compaction.ClusterGate
	var compactionAPIGate api.CompactionGate
	if cfg.Cluster.Enabled {
		gate := newCompactionClusterGate(cfg.Cluster.Role)
		compactionGate = gate
		compactionAPIGate = gate
	}
	// Phase 4: completion-manifest directory used by the cluster-mode
	// subprocess → parent handoff. Empty in OSS (nil gate is what disables
	// the handoff inside job.go via clusterMode()). Set on every cluster
	// node (completionDirFor): the watcher keeps the Raft manifest in step
	// with compaction, which readers pulling the compacted file need under
	// replication, and the DELETE scan set and the staged compaction commit
	// need on shared storage too (#1207).
	//
	// Security: explicitly create the base TempDirectory with 0700 perms
	// BEFORE the inner .completion/pending subdirs. os.MkdirAll would
	// otherwise create the base dir with umask'd perms (typically 0755),
	// letting a co-located attacker inject completion manifests before the
	// inner dir's 0700 closes the window. This is a no-op when the dir
	// already exists with correct perms.
	completionDir := completionDirFor(cfg)
	if completionDir != "" {
		if err := os.MkdirAll(cfg.Compaction.TempDirectory, 0o700); err != nil {
			log.Fatal().Err(err).Str("dir", cfg.Compaction.TempDirectory).Msg("Failed to create compaction temp directory with 0700 perms")
		}
	}
	if cfg.Compaction.Enabled {
		// Build tiers
		var tiers []compaction.Tier

		if cfg.Compaction.HourlyEnabled {
			hourlyTier := compaction.NewHourlyTier(&compaction.HourlyTierConfig{
				StorageBackend: storageBackend,
				MinAgeHours:    cfg.Compaction.HourlyMinAgeHours,
				MinFiles:       cfg.Compaction.HourlyMinFiles,
				Enabled:        true,
				Logger:         logger.Get("compaction"),
			})
			tiers = append(tiers, hourlyTier)
		}

		if cfg.Compaction.DailyEnabled {
			dailyTier := compaction.NewDailyTier(&compaction.DailyTierConfig{
				StorageBackend:       storageBackend,
				MinAgeHours:          cfg.Compaction.DailyMinAgeHours,
				MinFiles:             cfg.Compaction.DailyMinFiles,
				SkipFileAgeCheckDays: cfg.Compaction.DailySkipFileAgeCheckDays,
				Enabled:              true,
				Logger:               logger.Get("compaction"),
			})
			tiers = append(tiers, dailyTier)
		}

		// Create lock manager
		lockManager := compaction.NewLockManager()

		// Parse sort keys from ingest config for compaction
		// Compaction needs to maintain the same sort order as ingested files
		sortKeysConfig, defaultSortKeys, err := config.ParseSortKeys(cfg.Ingest)
		if err != nil {
			log.Warn().Err(err).Msg("Invalid sort keys config for compaction, using defaults")
			sortKeysConfig = make(map[string][]string)
			defaultSortKeys = []string{"time"}
		}

		// Create compaction manager (discovers all databases dynamically)
		// Compaction jobs run in subprocesses for memory isolation
		compactionManager = compaction.NewManager(&compaction.ManagerConfig{
			StorageBackend:   storageBackend,
			LockManager:      lockManager,
			MaxConcurrent:    cfg.Compaction.MaxConcurrent,
			CycleTimeout:     cfg.Compaction.CycleTimeout,
			MaxFilesPerBatch: cfg.Compaction.MaxFilesPerBatch,
			// compaction.refuse_misfiled_inputs (#1825), default true.
			MergeMisfiledInputs: !cfg.Compaction.RefuseMisfiledInputs,
			ExcludeDatabases:    cfg.Compaction.ExcludeDatabases,
			// Per-subprocess DuckDB bounds. Config resolves the "auto"
			// sentinels at load time. memory_limit: when
			// database.memory_limit is set explicitly it is that
			// divided by max_concurrent; when it is unset or Arc
			// derived it from a cgroup limit (#1367), it is
			// detected_memory * 0.8 / (max_concurrent + 1), which
			// bounds the subprocesses' combined budget rather than
			// letting each take DuckDB's own 80% of the cgroup. threads
			// is still half the HOST's cores, not the container's quota
			// — see issue #1030.
			MemoryLimit:   cfg.Compaction.MemoryLimit,
			Threads:       cfg.Compaction.Threads,
			CompletionDir: completionDir, // Phase 4: empty in OSS, set in cluster mode
			// Pass the SAME absolute-resolved value the DB-layer sandbox
			// allowlist references — dbConfig.CompactionTempDirectory has
			// already been through resolveAbsPath. Using the raw
			// cfg.Compaction.TempDirectory here would leave the manager
			// holding a relative path while the sandbox sees the absolute
			// resolution; the parent-side orphan-cleanup walker would then
			// look at a different filesystem location than the allowlist.
			TempDirectory:   dbConfig.CompactionTempDirectory,
			SortKeysConfig:  sortKeysConfig,
			DefaultSortKeys: defaultSortKeys,
			Tiers:           tiers,
			Logger:          logger.Get("compaction"),
		})
		if registrationOutbox != nil {
			// A file pending registration waits a cycle: compacting it races
			// its registration (#1212).
			compactionManager.SetPendingFilter(registrationOutbox.IsPending)
		}

		// Issue #610, the disabled-sync leg: compaction is enabled but edge
		// sync is entirely off, so the spoke block that manages the defer
		// epoch never runs — yet compaction is about to run UNGATED. A stored
		// epoch from an earlier gated period must be invalidated here, or
		// re-enabling sync later would classify this period's compacted
		// outputs as delivered when their inputs may never have synced.
		if !cfg.EdgeSync.Spoke.Active() {
			if metaDB, ownsMetaDB, err := sharedSQLiteHandle(authManager, cfg.Auth.DBPath); err == nil {
				if _, err := metaDB.Exec(`DELETE FROM sync_meta WHERE key = 'compaction_defer_epoch'`); err != nil &&
					!strings.Contains(err.Error(), "no such table") {
					log.Warn().Err(err).Msg("Could not clear the compaction-defer epoch (edge sync disabled); " +
						"re-enabling edge sync later may mis-classify this period's compacted outputs")
				}
				if ownsMetaDB {
					metaDB.Close()
				}
			}
		}

		// Issue #610: when this spoke defers compaction until delivery, a
		// fail-closed placeholder gate goes in BEFORE the schedulers start.
		// The real ledger-backed gate is wired in the edge sync spoke block,
		// which runs after the schedulers — a cron tick landing in that
		// window (slow startup: WAL recovery can take minutes) must defer
		// everything rather than run one unfiltered cycle that consumes
		// undelivered raws.
		if cfg.EdgeSync.Spoke.Active() &&
			cfg.EdgeSync.Spoke.DeferCompactionUntilSynced {
			compactionManager.SetSyncEligibility(func(ctx context.Context, paths []string) (map[string]bool, error) {
				return nil, fmt.Errorf("edge sync ledger not ready yet; deferring compaction (startup)")
			})
		}

		// Cleanup orphaned temp directories from previous runs (e.g., pod crashes).
		// CleanupOrphanedTempDirs skips the Phase 4 reserved ".completion"
		// subdirectory so a crash that left pending completion manifests on
		// disk doesn't silently lose them on restart.
		// Files a re-home job in flight owns stay out of compaction (#1825).
		compactionManager.SetOwnedFilter(rehomeOwns)
		if err := compactionManager.CleanupOrphanedTempDirs(); err != nil {
			log.Warn().Err(err).Msg("Failed to cleanup orphaned compaction temp directories")
		}
		// Phase 4: sweep completion manifests that are stuck in writing_output
		// from a subprocess that crashed mid-upload. Manifests in later
		// states (output_written, sources_deleted) are left alone so the
		// watcher can still process them once it starts.
		if completionDir != "" {
			orphanTimeout := time.Duration(cfg.Compaction.CompletionOrphanTimeoutMS) * time.Millisecond
			if err := compactionManager.CleanupOrphanedCompletionManifests(orphanTimeout); err != nil {
				log.Warn().Err(err).Msg("Failed to cleanup orphaned completion manifests")
			}
		}

		// Create hourly scheduler (if hourly tier is enabled)
		if cfg.Compaction.HourlyEnabled {
			hourlyScheduler, err = compaction.NewScheduler(&compaction.SchedulerConfig{
				Manager:     compactionManager,
				Schedule:    cfg.Compaction.HourlySchedule,
				TierNames:   []string{"hourly"},
				Enabled:     true,
				ClusterGate: compactionGate, // Phase 4: nil in OSS, role-check in cluster mode
				Logger:      logger.Get("compaction-hourly"),
			})
			if err != nil {
				log.Fatal().Err(err).Msg("Failed to create hourly compaction scheduler")
			}

			if err := hourlyScheduler.Start(); err != nil {
				log.Fatal().Err(err).Msg("Failed to start hourly compaction scheduler")
			}

			log.Info().
				Str("schedule", cfg.Compaction.HourlySchedule).
				Msg("Hourly compaction scheduler started")
		}

		// Create daily scheduler (if daily tier is enabled)
		if cfg.Compaction.DailyEnabled {
			dailyScheduler, err = compaction.NewScheduler(&compaction.SchedulerConfig{
				Manager:     compactionManager,
				Schedule:    cfg.Compaction.DailySchedule,
				TierNames:   []string{"daily"},
				Enabled:     true,
				ClusterGate: compactionGate, // Phase 4: nil in OSS, role-check in cluster mode
				Logger:      logger.Get("compaction-daily"),
			})
			if err != nil {
				log.Fatal().Err(err).Msg("Failed to create daily compaction scheduler")
			}

			if err := dailyScheduler.Start(); err != nil {
				log.Fatal().Err(err).Msg("Failed to start daily compaction scheduler")
			}

			log.Info().
				Str("schedule", cfg.Compaction.DailySchedule).
				Msg("Daily compaction scheduler started")
		}

		// Shutdown stops compaction early and waits for its running cycle
		// later, bounded (#1887): a triggered cycle too, not only the
		// schedulers'. One step for both schedulers: they share a cycle
		// claim, and stopping one while the other's deferred tick still
		// waits lets that tick start a cycle mid-shutdown (#220).
		registerCompactionShutdown(shutdownCoordinator, &compactionShutdown{
			manager:    compactionManager,
			schedulers: []*compaction.Scheduler{hourlyScheduler, dailyScheduler},
			timeout:    shutdownTimeout,
			logger:     log.With().Str("component", "compaction-shutdown").Logger(),
		})

		log.Info().
			Bool("hourly_enabled", cfg.Compaction.HourlyEnabled).
			Str("hourly_schedule", cfg.Compaction.HourlySchedule).
			Bool("daily_enabled", cfg.Compaction.DailyEnabled).
			Str("daily_schedule", cfg.Compaction.DailySchedule).
			Int("max_concurrent", cfg.Compaction.MaxConcurrent).
			Str("memory_limit", cfg.Compaction.MemoryLimit).
			Msg("Compaction enabled")
	} else {
		log.Info().Msg("Compaction is DISABLED")
	}

	// Initialize Telemetry (if enabled)
	var telemetryCollector *telemetry.Collector
	if cfg.Telemetry.Enabled {
		telemetryCfg := &telemetry.Config{
			Enabled:    true,
			Endpoint:   cfg.Telemetry.Endpoint,
			Interval:   time.Duration(cfg.Telemetry.IntervalSeconds) * time.Second,
			DataDir:    cfg.Telemetry.DataDir,
			InstanceID: telemetryInstanceID(cfg.Telemetry.InstanceID, cfg.Cluster.Enabled, telemetryNodeName(cfg.Cluster.NodeID)),
		}
		telemetryCollector, err = telemetry.New(telemetryCfg, Version, logger.Get("telemetry"))
		if err != nil {
			log.Warn().Err(err).Msg("Failed to initialize telemetry (continuing without it)")
		} else {
			// Started below, once the Iceberg export is decided, with the
			// features this node runs (telemetryFeatures). Stopped last of
			// all, within what the shutdown budget leaves (#2104).
			registerTelemetryShutdown(shutdownCoordinator, telemetryCollector)
		}
	} else {
		log.Info().Msg("Telemetry is DISABLED (opt-out via ARC_TELEMETRY_ENABLED=false)")
	}

	// Start periodic license validation (if license was validated earlier)
	if licenseClient != nil {
		// The watcher follows the grace schedule in both license modes; the
		// periodic validation is online only (a no-op for a file license).
		licenseClient.StartLicenseWatcher()
		licenseClient.StartPeriodicValidation(license.ValidationInterval)
		shutdownCoordinator.RegisterHook("license-client", func(ctx context.Context) error {
			licenseClient.Stop()
			return nil
		}, shutdown.PriorityTelemetry)
	}

	// Initialize Cluster Coordinator (Enterprise feature)
	// Clustering enables role-based node separation: writer, reader, compactor
	var clusterCoordinator *cluster.Coordinator
	// What losing and retaking the cluster read lease do on a node that
	// takes part in re-home jobs, bound once the query handler exists.
	var rehomeLeaseLost, rehomeLeaseSynced atomic.Pointer[func()]
	// completionWatcher is the Phase 4 completion watcher, built BEFORE the
	// coordinator starts (inside the cluster block below) so the compaction
	// pause quiescer (#1087) can see the pending commits on disk from the
	// first pause onward; the post-Start block only starts it. nil on every
	// node without the watcher (no replication, compaction disabled) and when
	// its construction failed.
	var completionWatcher *compaction.CompletionWatcher
	if cfg.Cluster.Enabled {
		if licenseClient == nil {
			log.Warn().Msg("Clustering requires enterprise license - running in standalone mode")
		} else {
			lic := licenseClient.GetLicense()
			if lic == nil || !lic.HasFeature(license.FeatureClustering) {
				log.Warn().Msg("License does not include clustering feature - running in standalone mode")
			} else {
				// Determine API address for this node. Use api.ListenAddr
				// so IPv6 literals are bracketed correctly (the previous
				// fmt.Sprintf("%s:%d", …) produced "::1:8000" which is
				// not a valid address). The 0.0.0.0 special-case keeps
				// the historical advertise-address shape (":<port>") for
				// operators who explicitly bound the IPv4 wildcard.
				apiAddr := fmt.Sprintf(":%d", cfg.Server.Port)
				if cfg.Server.Host != "" && cfg.Server.Host != "0.0.0.0" {
					_, apiAddr = api.ListenAddr(cfg.Server.Host, cfg.Server.Port)
				}

				// Clustering requires shared-secret auth on the coordinator
				// protocol. Without it, the coordinator validates no HMAC on
				// join/heartbeat/leave messages (the checks are gated on a
				// non-empty secret), so any host that can reach the coordinator
				// port could join as a trusted node. Fail closed rather than
				// run an unauthenticated cluster (GHSA-p378-jp5r-gpgw). This
				// guard is only reachable by a clustering-licensed instance
				// (the standalone-fallback branches above handle the unlicensed
				// case), so it never affects single-node deployments.
				if cfg.Cluster.SharedSecret == "" {
					log.Error().Msg("cluster.enabled requires ARC_CLUSTER_SHARED_SECRET to be set (cluster join and heartbeat messages must be authenticated)")
					log.Error().Msg("Set ARC_CLUSTER_SHARED_SECRET to a value shared by all cluster nodes (generate with: openssl rand -hex 32), or disable cluster.enabled to continue")
					os.Exit(1)
				}
				// Note: this guard subsumes the previous replication-only check
				// (cluster.replication_enabled with an empty secret) — an empty
				// secret now fails closed regardless of which cluster features
				// are enabled.

				// An unrecognised cluster.role is the same class of mistake as
				// an empty shared secret: an operator typo in a cluster key,
				// where continuing does more damage than stopping (#848).
				//
				// It has to be fatal HERE rather than relying on
				// NewCoordinator's error, because that error is not fatal — it
				// falls through to standalone mode a few lines below. A node
				// that silently stops clustering is worse than the bug this
				// fixes: it also loses the file registrar, which is wired only
				// on the success path, so it would keep writing Parquet that
				// never enters the Raft manifest and is invisible to readers
				// and to compaction.
				if _, roleErr := cluster.ResolveRole(cfg.Cluster.Role); roleErr != nil {
					// The offending value goes in a structured field, not in
					// the error: installErrSanitizer masks quoted spans in
					// every logged error, deliberately and globally, so a %q
					// value in the error text reaches the operator as "...".
					log.Error().Str("role", cfg.Cluster.Role).Msg("cluster.role is not a role Arc recognises")
					log.Error().Msgf("Set ARC_CLUSTER_ROLE to one of: %s (or leave it unset for standalone)", cluster.RoleNames())
					os.Exit(1)
				}

				// Bootstrapping on a role that does not vote hands the new
				// cluster the exact failure #862 is about. Note what it does
				// NOT do: the bootstrap configuration omits Suffrage, and
				// ServerSuffrage's zero value is Voter, so a bootstrapping
				// reader IS a voter and IS elected. It then holds leadership
				// while failing the role half of IsPrimaryWriter, so no node
				// passes the gate and every singleton task stops — with no
				// second voter that could ever take leadership away from it.
				//
				// Refused at startup because nothing recovers from it on its
				// own. Only reachable from a hand-rolled configuration: the
				// Helm chart sets ARC_CLUSTER_RAFT_BOOTSTRAP only in the
				// writer entrypoint, only on writer-0, and the default
				// cluster.role (standalone) ingests and therefore votes.
				//
				// Gated on RaftDataDir because without it there is no Raft
				// node at all, so raft_bootstrap means nothing and refusing to
				// start would be gratuitous.
				if cfg.Cluster.RaftBootstrap && cfg.Cluster.RaftDataDir != "" &&
					!cluster.ParseRole(cfg.Cluster.Role).VotesInElections() {
					log.Error().Str("role", cfg.Cluster.Role).Msg("cluster.raft_bootstrap requires a role that participates in Raft elections")
					log.Error().Msg("Only nodes that accept writes vote (writer, standalone). Bootstrap the cluster on one of those, or set ARC_CLUSTER_RAFT_BOOTSTRAP=false on this node and let it join an existing cluster")
					os.Exit(1)
				}

				var err error
				clusterCoordinator, err = cluster.NewCoordinator(&cluster.CoordinatorConfig{
					Config:        &cfg.Cluster,
					LicenseClient: licenseClient,
					Version:       Version,
					APIAddress:    apiAddr,
					Logger:        logger.Get("cluster"),
					// Mirror the Fiber listener's TLS posture so the
					// internal request Router uses https:// when peers
					// serve TLS. All cluster nodes are expected to be
					// configured identically.
					ServerTLSEnabled: cfg.Server.TLSEnabled,
					// Phase 4: surface the "no compactor elected" and
					// "multiple compactors elected" warnings only when
					// this deployment actually needs a compactor (cluster
					// + peer replication + compaction all enabled).
					WarnIfNoCompactor: cfg.Cluster.ReplicationEnabled && cfg.Compaction.Enabled,
				})
				if err != nil {
					log.Error().Err(err).Msg("Failed to initialize cluster coordinator - running in standalone mode")
				} else {
					// Peer replication Phase 2 needs the storage backend handle so the
					// fetch handler can serve local bytes and the puller can write
					// received bytes. Must be set before Start — the puller is
					// constructed inside Start when ReplicationEnabled is true.
					clusterCoordinator.SetStorageBackend(storageBackend)
					// The standby store's free-space reserve stays above the
					// WAL disk gate's off-point (#676).
					if walDisk != nil {
						clusterCoordinator.SetWALDiskOffPoint(walDiskOffPoint(cfg))
					}

					// The cluster-wide compaction pause (#1087), wired BEFORE
					// Start on every cluster node: a pause replayed from the
					// Raft log fires its callback inside Start, and the
					// schedulers above already armed cron, so the gate the
					// cycle consults and the quiescer the ack waits on must
					// both be in place by then. The completion watcher is
					// built here too, before Start, because the quiescer must
					// see the phase-2 commits already pending on disk from the
					// first pause onward: a watcher built only after Start
					// would let a pause replayed during Start be acked with a
					// sources_deleted manifest still waiting, which the
					// watcher then applies under the restore. Construction is
					// pure (the bridge stores the coordinator pointer, the
					// watcher reads nothing until Start); the post-Start block
					// starts it. compactionManager is nil when compaction is
					// disabled (the quiescer then acks at once). If Start
					// fails below the gate stays bound to a coordinator that
					// never ran, whose FSM holds no pause: CompactionPaused
					// reads false.
					expectCompletionWatcher := completionDir != "" && cfg.Compaction.Enabled
					completionWatcherPollInterval := time.Duration(cfg.Compaction.CompletionWatcherIntervalMS) * time.Millisecond
					if completionWatcherPollInterval <= 0 {
						completionWatcherPollInterval = 1 * time.Second
					}
					if expectCompletionWatcher {
						watcher, werr := compaction.NewCompletionWatcher(compaction.CompletionWatcherConfig{
							Dir:          completionDir,
							Bridge:       cluster.NewCompactionBridge(clusterCoordinator),
							PollInterval: completionWatcherPollInterval,
							ApplyTimeout: 5 * time.Second,
							// Under a pause the watcher must not re-register an
							// output_written manifest's output (a restart or a
							// regained lease would otherwise re-issue phase 1
							// for an output the restore has just removed);
							// its sources_deleted applies stay ungated, they
							// are the drain the pause ack waits for.
							PauseGate: clusterCoordinator.CompactionPaused,
							// The staged compaction commit (#1207 d2a2a).
							Staged:  clusterCoordinator.StagedCommitter(),
							Storage: storageBackend,
							Logger:  logger.Get("compaction-watcher"),
						})
						if werr != nil {
							// The quiescer is told a watcher was expected and
							// never reports this node idle, so a cluster
							// restore times out naming it rather than run with
							// its phase-2 commits unaccounted for.
							log.Warn().Err(werr).Msg("Failed to construct compaction completion watcher; this node will not acknowledge cluster-wide compaction pauses")
						} else {
							completionWatcher = watcher
							if compactionManager != nil {
								watcher.SetStagedObservers(compactionManager.BeforeStagedCommit, compactionManager.FinishStaged)
								watcher.SetStagedIntoObserver(compactionManager.FinishStagedInto)
								watcher.SetStagedFinished(compactionManager.StagedFinished)
								watcher.SetStagedSettled(compactionManager.MeasurementCompacted)
								compactionManager.SetStagedCommit(clusterCoordinator.StagedCompactionMode,
									clusterCoordinator.CompactionInputLookup, watcher.LocallyStagedInput)
								compactionManager.SetStagedBacklog(watcher.StagedBacklog, watcher.StagedWaiting)
								compactionManager.SetStagedDeadDropped(watcher.StagedDeadDropped)
								// Crash recovery un-registers an output before
								// it removes it from storage (#1811).
								compactionManager.SetOutputRetractor(watcher.RetractOutput)
							}
							// A typed nil would be a non-nil interface.
							var holder cluster.StagedRegistrationHolder
							if registrationOutbox != nil {
								holder = registrationOutbox
							}
							clusterCoordinator.SetStagedCompactionHooks(watcher.HasStagedJob, holder)
						}
					}
					clusterCoordinator.SetCompactionQuiescer(newCompactionQuiescer(
						clusterCoordinator, compactionManager, completionWatcher, expectCompletionWatcher, logger.Get("compaction-pause")))
					if compactionManager != nil {
						compactionManager.SetPauseGate(clusterCoordinator.CompactionPaused)
					}

					// Live writes pass the ingest fence (#1207); it admits
					// everything unless the coordinator starts one. MQTT
					// subscriptions are suspended while it refuses writes.
					arrowBuffer.SetIngestGate(clusterCoordinator.IngestGate())
					if fenceable, ok := mqttManager.(interface{ SetIngestFenced(bool) }); ok {
						clusterCoordinator.OnIngestFenceChange(fenceable.SetIngestFenced)
					}
					// The join advertises stream claims support only when WAL
					// coverage actually took effect on this node (#1207).
					_, _, coverageActive := arrowBuffer.RegistrationProgress()
					clusterCoordinator.SetWALCoverageActive(coverageActive)
					// Stream takeover, origin side (#1207 S4b): announce this
					// writer instance, and hold writes and registrations until
					// it is, once the cluster has takeover on.
					if cfg.Cluster.StreamTakeover && coverageActive && registrationOutbox != nil && walWriter != nil {
						base := ""
						if lb, ok := storageBackend.(*storage.LocalBackend); ok {
							base = lb.GetBasePath()
						}
						walDir := cfg.WAL.Directory
						walLog := logger.Get("wal")
						clusterCoordinator.SetTakeoverOrigin(cluster.TakeoverOrigin{
							Instance:    walWriter.TrackedInstance(),
							WALDir:      walDir,
							JournalDir:  cfg.Cluster.RaftDataDir,
							StorageBase: base,
							Holds: func() ([]uint64, error) {
								onDisk, err := wal.InstancesOnDisk(walDir, walWriter.CurrentFile(), walLog)
								if err != nil {
									return nil, err
								}
								return append(registrationOutbox.Instances(), onDisk...), nil
							},
							Progress:    arrowBuffer.AccountedProgress,
							SentCovered: func() bool { return registrationOutbox.CoveredSent() > 0 },
							// Another writer took this process's batches over: exit
							// non-zero so the restart policy starts a new instance.
							OnClaimed: func() {
								exitCode.Store(exitCodeInstanceClaimed)
								shutdownCoordinator.TriggerShutdown()
							},
						})
						registrationOutbox.SetSendGate(clusterCoordinator.TakeoverSendGate())
					}
					// A DELETE in shared storage asks every node to flush its
					// buffered rows of the scope first (#1265). Before Start, so
					// no request finds the node without its buffer.
					clusterCoordinator.SetDeleteScopeFlusher(deleteFlusher(arrowBuffer, walWriter))
					// Re-home (#1825): whether this node takes part in jobs,
					// advertised at join; and, when it does, what losing and
					// retaking the read lease do to its reads and caches
					// (bound to the query handler once it exists).
					// With the Iceberg export on, only where it follows the
					// compactor lease (the failover manager runs: a licence
					// with writer failover, #1870).
					clusterCoordinator.SetRehomeInScope(rehomeCfgInScope && (!cfg.Iceberg.Enabled || clusterCoordinator.HasCompactorFailover()))
					// Whether this node exports to Iceberg when it holds the
					// compactor lease: re-home jobs check an exporter exists.
					clusterCoordinator.SetIcebergOn(cfg.Iceberg.Enabled)
					if rehomeLocalCluster {
						// Before Start: a delete replayed from the log at start
						// must leave the source of a job this node records to
						// the job (#1860).
						clusterCoordinator.SetRehomeLocalRecords(rehomeRegistry.HasCluster)
						clusterCoordinator.SetRehomeLocalSources(rehomeRegistry.ClusterSource)
					}
					if rehomeSharedCluster {
						clusterCoordinator.SetReadLeaseHooks(func() {
							if fn := rehomeLeaseLost.Load(); fn != nil {
								(*fn)()
							}
						}, func() {
							if fn := rehomeLeaseSynced.Load(); fn != nil {
								(*fn)()
							}
						})
					}
					if err := clusterCoordinator.Start(); err != nil {
						log.Error().Err(err).Msg("Failed to start cluster coordinator - running in standalone mode")
						arrowBuffer.SetIngestGate(nil)
						// No cluster manifest to keep in step after all: crash
						// recovery must not wait on a coordinator that never
						// ran before it removes an output (#1811).
						if compactionManager != nil {
							compactionManager.SetOutputRetractor(nil)
						}
						clusterCoordinator = nil
					} else {
						// The coordinator is a COMPONENT: it owns Raft and must
						// outlive the arrow-buffer flush and the file-registrar
						// drain, which are components too (#1014). The schedulers
						// that ask it whether they may run are hooks at
						// PriorityScheduler, so they have already quiesced by the
						// time any component runs; compaction's cycle is waited
						// for by a component before it (priorityCompactionWait,
						// #1887).
						registerClusterCoordinatorShutdown(shutdownCoordinator, clusterCoordinator.Stop)

						localNode := clusterCoordinator.GetLocalNode()
						capabilities := localNode.GetCapabilities()
						log.Info().
							Str("node_id", localNode.ID).
							Str("role", string(localNode.Role)).
							Str("cluster", cfg.Cluster.ClusterName).
							Bool("can_ingest", capabilities.CanIngest).
							Bool("can_query", capabilities.CanQuery).
							Bool("can_compact", capabilities.CanCompact).
							Msg("Cluster coordinator started")

						// Phase A: Cluster Auth Convergence — wire the AuthManager
						// into the cluster's Raft FSM so that every CreateToken /
						// RevokeToken / etc. propagates cluster-wide instead of
						// staying in this node's local SQLite.
						//
						// Two halves:
						//   1. SetRaftProposer flips AuthManager's write methods
						//      from direct-SQLite to Raft-propose. From this point
						//      forward every API-driven token mutation goes through
						//      the FSM apply path on every node.
						//   2. SetAuthCallbacks gives the FSM the per-node
						//      materialise hooks so each node's local SQLite
						//      mirrors the cluster-authoritative state. The
						//      callbacks fire on the runFSM goroutine after the
						//      in-memory tokens map has been mutated.
						//
						// Order matters: install callbacks BEFORE flipping the
						// proposer, so the very first cluster-wide CreateToken
						// (typically the bootstrap admin token on the next
						// EnsureInitialToken call) has its callback wired and
						// materialises into SQLite on this node.
						if authManager != nil {
							if fsm := clusterCoordinator.GetRaftFSM(); fsm != nil {
								fsm.SetAuthCallbacks(
									func(e *clusterraft.TokenEntry) {
										if err := authManager.ApplyCreateToken(cluster.ToAuthTokenEntry(e)); err != nil {
											log.Error().Err(err).Int64("token_id", e.ID).Msg("Failed to materialise CreateToken into local SQLite")
										}
									},
									func(e *clusterraft.TokenEntry) {
										if err := authManager.ApplyUpdateToken(cluster.ToAuthTokenEntry(e)); err != nil {
											log.Error().Err(err).Int64("token_id", e.ID).Msg("Failed to materialise UpdateToken into local SQLite")
										}
									},
									func(id int64) {
										if err := authManager.ApplyRevokeToken(id); err != nil {
											log.Error().Err(err).Int64("token_id", id).Msg("Failed to materialise RevokeToken into local SQLite")
										}
									},
									func(id int64) {
										if err := authManager.ApplyDeleteToken(id); err != nil {
											log.Error().Err(err).Int64("token_id", id).Msg("Failed to materialise DeleteToken into local SQLite")
										}
									},
									func(id int64, newHash, newPrefix string, lsn uint64) {
										if err := authManager.ApplyRotateToken(id, newHash, newPrefix); err != nil {
											log.Error().Err(err).Int64("token_id", id).Msg("Failed to materialise RotateToken into local SQLite")
										}
									},
								)
								proposer := cluster.NewCoordinatorAuthProposer(clusterCoordinator)
								if proposer != nil {
									authManager.SetRaftProposer(proposer)
									log.Info().Msg("Cluster auth state replication enabled — token writes now propagate via Raft")
									// This node's node-local token names are published to
									// the cluster, so no node issues a token under one
									// (#1992).
									clusterCoordinator.SetLocalTokenLister(nodeLocalTokenLister(authManager))
									authManager.SetNodeLocalTokensChanged(clusterCoordinator.NudgeNodeLocalTokens)

									// Phase A: NOW run the deferred bootstrap.
									// The proposer is wired, the FSM has its
									// auth callbacks, and a forwardApplyToLeader
									// path exists for follower proposals.
									// Every node calls EnsureInitialToken with
									// its own randomly-generated value; only
									// the Raft leader's proposal lands, the
									// rest get "token name already exists" and
									// silently return empty-string (no banner).
									//
									// First wait for a Raft leader to be
									// observed. On followers this prevents
									// forwardApplyToLeader from racing the
									// election window and returning
									// ErrNoLeaderKnown — that error would
									// surface as a non-idempotent bootstrap
									// failure even though the cluster will
									// elect a leader within ~5s.
									if err := clusterCoordinator.WaitForLeader(30 * time.Second); err != nil {
										log.Warn().Err(err).Msg("Cluster auth bootstrap: leader not observed within 30s; proceeding (call will likely retry via Raft semantics)")
									}
									if runInitialTokenBootstrap != nil {
										runInitialTokenBootstrap()
									}
								}
							}
						}

						// Wire up peer file replication (Enterprise Phase 1 + Phase 2).
						//
						// Phase 1 — the registrar is non-blocking: it enqueues file
						// registrations from the flush path and a background worker
						// appends them to the Raft manifest.
						//
						// Phase 2 — the puller is constructed inside coordinator.Start()
						// when ReplicationEnabled is true. It watches the FSM for new
						// file registrations and pulls the bytes from the origin peer
						// over the coordinator TCP protocol. It's owned by the
						// coordinator and stopped from coordinator.Stop(), so it has
						// no separate shutdown hook here.
						//
						// OSS deployments never reach this block (no coordinator).
						//
						// Shutdown ordering, all COMPONENTS (hooks run before any
						// component, so a hook here would stop before the buffer
						// flushed — that was #1014):
						//   arrow-buffer        (30) — final flush, enqueues each file
						//   file-registrar      (31) — drains the queue into Raft, then
						//                              publishes what is still pending
						//                              (shared object store, #1214)
						//   wal-purge           (35) — removes the WAL those files cover
						//   cluster-coordinator (50) — leave broadcast, puller.Stop(),
						//                              then raftNode.Stop()
						//
						// Raft outlives the final flush, so the last files land in
						// the manifest; registerClusterCoordinatorShutdown and
						// registerFileRegistrarShutdown pin the two ends.
						// HasRaft always holds when the outbox exists (it needs
						// raft_data_dir); checked so the drain can never reach a
						// manifest that accepts writes as no-ops.
						switch {
						case registrationOutbox != nil && clusterCoordinator.HasRaft():
							registrationOutbox.HandOff(clusterCoordinator, storageBackend, clusterCoordinator.LocalNodeID())
							registerFileRegistrarShutdown(shutdownCoordinator, registrationOutbox.Stop)
							// The orphan sweep asks this node what it has pending
							// registration (#1214).
							clusterCoordinator.SetPendingRegistrations(registrationOutbox.PendingPaths)
							// Nor does it leave the cluster at shutdown while files
							// pending here are in no published list (#1214).
							clusterCoordinator.SetLeaveGate(registrationOutbox.CoverForLeave)
							log.Info().Msg("Cluster file manifest registration outbox started")
							// #1207 S3: with cluster.wal_coverage, stream committed
							// batches to standby writers and keep their copy. After
							// the hand-off: a covered file settles as registered
							// only through the running outbox.
							if err := clusterCoordinator.StartOriginStream(walWriter, arrowBuffer, registrationOutbox); err != nil {
								log.Warn().Err(err).Msg("Origin stream not started; standby writers keep no copy of unregistered batches")
							}
							// The stream claimant replays through the buffer and the
							// outbox: a hook, so it stops before either component.
							shutdownCoordinator.RegisterHook("stream-claimant", func(context.Context) error {
								clusterCoordinator.StopClaimant()
								return nil
							}, shutdown.PriorityIngest)
						case clusterCoordinator.GetLocalNode().GetCapabilities().CanIngest:
							// No outbox on a node that ingests: its journal could not
							// be opened. The lossy registrar beats announcing nothing.
							fileRegistrar := cluster.NewCoordinatorFileRegistrar(clusterCoordinator, logger.Get("file-registrar"))
							fileRegistrar.Start(context.Background())
							arrowBuffer.SetFileRegistrar(fileRegistrar)
							registerFileRegistrarShutdown(shutdownCoordinator, fileRegistrar.Stop)
							log.Warn().Msg("Cluster file manifest registrar enabled without its journal: a registration that fails is not retried")
						}
						// A reader or compactor gets no registrar: nothing it
						// flushes should be announced (#888, #1206).

						// The stale-local sweep (#1071) may run from here: a
						// path waiting to register in this writer's outbox is
						// never a stale copy. Nil elsewhere: nothing waits.
						// It also reports what each flushed file holds (#1182).
						clusterCoordinator.AttachStaleLocalOutbox(registrationOutbox)

						// Phase 5: wire the dynamic compaction gate to the coordinator
						// so CanCompact() checks the FSM's active compactor lease
						// when failover is configured.
						if compactionGate != nil {
							if gate, ok := compactionGate.(*compactionClusterGate); ok {
								gate.setCoordinator(clusterCoordinator)
							}
						}

						// Phase 4+5: start the compaction completion watcher on
						// nodes that can potentially compact. With Phase 5 failover,
						// any node may become the active compactor at runtime, so we
						// construct the watcher and schedulers on every node but only
						// start them when the node holds the compactor lease.
						//
						// Shutdown ordering (#1887): the watcher is a component
						// after the compaction wait (priorityCompactionWatcher),
						// so its final drain sees the records of the batches that
						// ended during the wait, and before the cluster
						// coordinator (PriorityCompaction), so Raft is still up
						// for them.
						// The watcher itself was built before Start (see the
						// compaction pause wiring above); nil when this node
						// has none or its construction failed.
						if completionWatcher != nil {
							watcher := completionWatcher
							pollInterval := completionWatcherPollInterval
							// If this node is already the active compactor (static
							// RoleCompactor with no failover, or failover already
							// assigned us), start immediately. Otherwise the FSM
							// callback will start it dynamically.
							if capabilities.CanCompact || clusterCoordinator.IsActiveCompactor() {
								watcher.Start(context.Background())
								log.Info().
									Str("completion_dir", completionDir).
									Dur("poll_interval", pollInterval).
									Msg("Phase 4 compaction completion watcher started")
							}

							shutdownCoordinator.Register("compaction-completion-watcher", shutdownFunc(func() error {
								watcher.Stop()
								return nil
							}), priorityCompactionWatcher)

							// Phase 5: wire OnBecomeCompactor / OnLoseCompactor
							// callbacks so the scheduler and watcher activate/deactivate
							// dynamically when the compactor lease moves between nodes.
							// Dedicated compactor nodes (CanCompact=true) keep the watcher
							// running regardless of lease state to process orphaned manifests.
							isDedicatedCompactor := capabilities.CanCompact
							clusterCoordinator.SetCompactorCallbacks(
								func() {
									// OnBecomeCompactor: start scheduler + watcher
									log.Info().Msg("Phase 5: this node became the active compactor — starting compaction")
									if hourlyScheduler != nil {
										if err := hourlyScheduler.Start(); err != nil {
											log.Error().Err(err).Msg("Failed to start hourly scheduler after failover")
										}
									}
									if dailyScheduler != nil {
										if err := dailyScheduler.Start(); err != nil {
											log.Error().Err(err).Msg("Failed to start daily scheduler after failover")
										}
									}
									if !isDedicatedCompactor {
										watcher.Start(context.Background())
									}
								},
								func() {
									// OnLoseCompactor: stop scheduler + watcher
									log.Info().Msg("Phase 5: this node lost the active compactor lease — stopping compaction")
									compaction.StopAll(hourlyScheduler, dailyScheduler) // both told before either waits (#220)
									if !isDedicatedCompactor {
										watcher.Stop()
									}
								},
							)
						}
					}
				}
			}
		}
	}

	// A cluster block that exited without a coordinator never started the
	// outbox drain: stop journaling, keep what is pending for the next start
	// (#1206). A no-op after a hand-off.
	if registrationOutbox != nil && registrationOutbox.Abandon() {
		// Nothing registers files in this start, so nothing would release the
		// WAL entries a covered flush holds for them (#1207). Only when this
		// call abandoned the outbox: after a hand-off it is a no-op.
		arrowBuffer.DisableCoverage()
	}

	// MQTT on a cluster node starts here, after the ingest fence exists.
	if mqttManager != nil && cfg.Cluster.Enabled {
		if err := mqttManager.Start(context.Background()); err != nil {
			log.Warn().Err(err).Msg("Some MQTT subscriptions failed to auto-start")
		}
	}

	// Phase A: fallback bootstrap. If we deferred the initial-token
	// bootstrap above on the expectation that cluster mode would wire
	// the Raft proposer, but the proposer never landed (cluster
	// coordinator failed to start; coordinator started but raftFSM is
	// nil because RaftDataDir was empty; SetRaftProposer branch was
	// otherwise skipped), the operator would have no admin token.
	// Run it now in OSS-fallthrough mode so the system stays usable.
	// The closure itself sets bootstrapRan, and ensureFirstToken's
	// underlying SQLite path is idempotent — re-running on subsequent
	// boots is a no-op.
	if authManager != nil && runInitialTokenBootstrap != nil && !bootstrapRan {
		log.Warn().Msg("Cluster auth proposer was never wired (e.g. cluster init failed, or RaftDataDir empty); running initial token bootstrap in standalone fallback mode")
		runInitialTokenBootstrap()
	}

	// Determine node capabilities (for role-based component initialization)
	nodeRole := cluster.RoleStandalone
	if clusterCoordinator != nil {
		nodeRole = clusterCoordinator.GetRole()
	}
	nodeCapabilities := nodeRole.GetCapabilities()

	// Log node role and capabilities (useful for debugging cluster deployments)
	if nodeRole != cluster.RoleStandalone {
		log.Info().
			Str("role", string(nodeRole)).
			Bool("can_ingest", nodeCapabilities.CanIngest).
			Bool("can_query", nodeCapabilities.CanQuery).
			Bool("can_compact", nodeCapabilities.CanCompact).
			Msg("Node running with cluster role")
	}

	// Auto-sync: ensure HTTP write timeout can accommodate query timeout
	if cfg.Query.Timeout > 0 && cfg.Server.WriteTimeout < cfg.Query.Timeout {
		log.Warn().
			Int("write_timeout", cfg.Server.WriteTimeout).
			Int("query_timeout", cfg.Query.Timeout).
			Msg("HTTP write_timeout is less than query timeout - adjusting to match")
		cfg.Server.WriteTimeout = cfg.Query.Timeout
	}

	// Initialize HTTP server
	maxConns := resolveMaxConnections(cfg, log.Logger)
	serverConfig := &api.ServerConfig{
		Host:           cfg.Server.Host,
		Port:           cfg.Server.Port,
		ReadTimeout:    time.Duration(cfg.Server.ReadTimeout) * time.Second,
		WriteTimeout:   time.Duration(cfg.Server.WriteTimeout) * time.Second,
		IdleTimeout:    time.Duration(cfg.Server.IdleTimeout) * time.Second,
		MaxPayloadSize: cfg.Server.MaxPayloadSize,
		MaxConnections: maxConns,
		TLSEnabled:     cfg.Server.TLSEnabled,
		TLSCertFile:    cfg.Server.TLSCertFile,
		TLSKeyFile:     cfg.Server.TLSKeyFile,
	}
	if telemetryCollector != nil {
		// Only a live collector (typed nil would be a non-nil interface).
		serverConfig.ClientRecorder = telemetryCollector
		serverConfig.AuthRequired = authManager != nil
	}

	server := api.NewServer(serverConfig, logger.Get("server"))

	// /health "license" field: reports the live client when licensed; when a
	// license was CONFIGURED but failed (rejected file, definitive server
	// rejection, unreachable+no-cache), reports tier "oss"/"unlicensed" —
	// the silently-degraded state behind the 27-restart field incident.
	// Absent entirely when no license is configured.
	if licenseClient != nil {
		server.SetLicenseStatus(licenseClient.HealthStatus)
	} else if cfg.License.FilePath != "" || cfg.License.Key != "" {
		server.SetLicenseStatus(func() license.LicenseHealth {
			return license.LicenseHealth{Tier: "oss", Status: "unlicensed", Source: "none"}
		})
	}

	// #603: surface per-tier storage credential state in /health (and /ready
	// when the knob is set). In-memory reads from the credential refresher —
	// never a live S3/Azure probe from the probe path.
	server.SetStorageStatus(db.StorageCredentialStatus, cfg.Server.StorageCredentialsFailReady)
	// #2055: what the hot store answered this node's writes, beside the
	// credential state above. Report only. storageBackend is non-nil here:
	// a failed NewBackend exits the process.
	if wh, ok := storageBackend.(storage.WriteHealthReporter); ok {
		server.SetStorageWriteHealth("hot", wh.WriteHealth)
	}
	// DuckDB pool telemetry. Sampled by the metrics handlers at read time; the
	// server holds no database handle of its own, so it needs this source
	// wired the same way the storage status is (#809).
	server.SetDBStats(db.Stats)
	if cfg.Server.StorageCredentialsFailReady && cfg.Cluster.Enabled && cfg.Cluster.Role == string(cluster.RoleWriter) {
		log.Warn().Msg("server.storage_credentials_fail_ready is set on a writer: expired S3 credentials will drain this node from the LB even though ingest is unaffected by credential expiry; intended for reader pools")
	}

	// Register base routes
	server.RegisterRoutes()

	// Initialize Audit Logging (Enterprise feature - requires valid license).
	// Built here, before any API route; installed with Use right after the
	// auth middleware (or, with auth off, before the first route below), so
	// it sees the caller's identity and wraps every route registered after
	// it. Until #1630 it was installed after the auth and RBAC routes, which
	// therefore were never audited. checkAuditCoverage verifies the order at
	// startup.
	var auditLogger *audit.Logger
	var auditMiddleware fiber.Handler
	// Middleware the Flight SQL bridge runs after auth, as the main app does
	// (internal/api/flight_sql.go): the audit middleware when audit is on.
	var flightSQLMiddleware []fiber.Handler
	if cfg.AuditLog.Enabled {
		if licenseClient == nil {
			log.Warn().Msg("Audit logging requires enterprise license - feature disabled")
		} else if !licenseClient.CanUseAuditLogging() {
			log.Warn().Msg("License does not include audit_logging feature - feature disabled")
		} else {
			// Share the auth manager's SQLite handle when there is one. Audit
			// and auth are enabled independently (this block is gated on the
			// license, not on cfg.Auth.Enabled), so authManager may be nil —
			// sharedSQLiteHandle falls back to a dedicated handle we own.
			auditDB, auditOwnsDB, err := sharedSQLiteHandle(authManager, cfg.Auth.DBPath)
			if err != nil {
				log.Error().Err(err).Msg("Failed to open audit database - feature disabled")
			} else {
				auditLogger, err = audit.NewLogger(&audit.LoggerConfig{
					DB:     auditDB,
					Config: &cfg.AuditLog,
					Logger: logger.Get("audit"),
				})
				if err != nil {
					log.Error().Err(err).Msg("Failed to create audit logger - feature disabled")
					if auditOwnsDB {
						auditDB.Close()
					}
				} else {
					auditLogger.Start()
					shutdownCoordinator.RegisterHook("audit", func(ctx context.Context) error {
						auditLogger.Stop()
						// audit.Logger never closes its DB — it may be borrowed.
						// Close it here only when this block opened it.
						if auditOwnsDB {
							return auditDB.Close()
						}
						return nil
					}, shutdown.PriorityCompaction)

					// Installed below, after the auth middleware. The Flight SQL
					// bridge gets the same middleware (flightSQLMiddleware).
					auditMiddleware = audit.Middleware(auditLogger, cfg.AuditLog.IncludeReads)
					flightSQLMiddleware = append(flightSQLMiddleware, auditMiddleware)

					log.Info().
						Int("retention_days", cfg.AuditLog.RetentionDays).
						Bool("include_reads", cfg.AuditLog.IncludeReads).
						Msg("Audit logging enabled")
				}
			}
		}
	}

	// The paths the auth middleware lets through without a token. The audit
	// coverage check (below, before the server starts) allows them ahead of
	// the audit middleware: they are registered before it on purpose.
	metricsPublic, metricsGuarded := metricsAccess(authManager != nil, cfg.Auth.MetricsPublic)
	authPublicRoutes, authPublicPrefixes := authPublicPaths(metricsPublic)
	// The metrics routes' own guard (Server.RegisterMetricsRoutes): only
	// when they need a token.
	var metricsGuard *auth.AuthManager
	if metricsGuarded {
		metricsGuard = authManager
	}

	// server.max_unauthenticated_payload_size needs a credential to check
	// (#2031): with auth off every request is unauthenticated.
	if cfg.Server.MaxUnauthenticatedPayloadSize > 0 && authManager == nil {
		log.Warn().
			Int64("limit", cfg.Server.MaxUnauthenticatedPayloadSize).
			Msg("server.max_unauthenticated_payload_size is set but auth is disabled: every request is unauthenticated, the limit is not applied")
	}

	// Apply auth middleware if enabled
	var rbacManager *auth.RBACManager
	if authManager != nil {
		middlewareConfig := auth.DefaultMiddlewareConfig()
		middlewareConfig.AuthManager = authManager
		// The public routes and prefixes, and why each is public, are in
		// authPublicPaths (cmd/arc/audit_coverage.go).
		middlewareConfig.PublicRoutes = authPublicRoutes
		middlewareConfig.PublicPrefixes = authPublicPrefixes
		// A peer forwards a request with a signed identity instead of the
		// caller's credential (#1305).
		if clusterCoordinator != nil {
			middlewareConfig.ForwardIdentity = api.ForwardIdentityVerifier(clusterCoordinator)
		}
		server.GetApp().Use(auth.NewMiddleware(middlewareConfig))
		// Before any body is read, a request whose header carries no valid
		// credential gets a body limit of server.max_unauthenticated_payload_size
		// (#2031). Off at 0: nothing is installed.
		if cfg.Server.MaxUnauthenticatedPayloadSize > 0 {
			var peeker api.ForwardIdentityPeeker
			if clusterCoordinator != nil {
				peeker = clusterCoordinator
			}
			if server.EnableUnauthenticatedBodyLimit(cfg.Server.MaxUnauthenticatedPayloadSize, authManager, peeker) {
				log.Info().
					Int64("limit", cfg.Server.MaxUnauthenticatedPayloadSize).
					Bool("cluster_forward_identity", peeker != nil).
					Msg("Requests without a valid credential are refused before more than server.max_unauthenticated_payload_size of their body is read")
			}
		}
		// Audit next: after auth, so it records the caller; before every
		// route below, so it sees them (#1630). 401s answered by the auth
		// middleware itself never reach it.
		if auditMiddleware != nil {
			server.GetApp().Use(auditMiddleware)
		}

		// Register the admin-authenticated logs route AFTER the auth
		// middleware so it sits later in the Fiber stack and is actually
		// gated (GHSA-m3qr-fvp4-78xj).
		server.RegisterLogsRoute(authManager)
		// Metrics after auth and audit too: public only with
		// auth.metrics_public (authPublicPaths).
		server.RegisterMetricsRoutes(metricsGuard)
		if cfg.Auth.MetricsPublic {
			log.Warn().Msg("auth.metrics_public is on: /metrics and /api/v1/metrics are served without a token")
		}

		// Initialize RBAC Manager (Enterprise feature)
		rbacManager = auth.NewRBACManager(&auth.RBACManagerConfig{
			DB:            authManager.GetDB(),
			LicenseClient: licenseClient,
			Logger:        logger.Get("rbac"),
			// Phase A.2 Item 2: cascade-on-delete soft cap.
			// Default is 50000 (set by viper); operators can override
			// via cluster.rbac.max_cascade_descendants in arc.toml or
			// ARC_CLUSTER_RBAC_MAX_CASCADE_DESCENDANTS env var. 0 = disabled.
			MaxCascadeDescendants: cfg.Cluster.RBACMaxCascadeDescendants,
		})
		shutdownCoordinator.Register("rbac", rbacManager, shutdown.PriorityAuth)
		// RBAC's per-token cache reads api_tokens.raft_materialised; drop
		// it when this node writes a token's row (#1630).
		authManager.SetTokenRowChangedHook(rbacManager.InvalidateTokenCache)
		if rbacManager.IsRBACEnabled() {
			log.Info().Msg("Enterprise RBAC enabled")
		}

		// Register auth routes
		authHandler := api.NewAuthHandler(authManager, logger.Get("auth"))
		authHandler.SetRBACManager(rbacManager)
		authHandler.RegisterRoutes(server.GetApp())
		authHandler.RegisterTokenMembershipRoutes(server.GetApp())

		// Register RBAC routes (Enterprise feature)
		rbacHandler := api.NewRBACHandler(authManager, rbacManager, logger.Get("rbac"))
		rbacHandler.RegisterRoutes(server.GetApp())

		// Phase A.1: Cluster Auth Convergence (RBAC). Wire the RBACManager
		// into the cluster FSM so every node materialises Raft-replicated
		// RBAC state into local SQLite. Mirrors the Phase A token wire-up
		// at the cluster initialisation block above, but lives here
		// because rbacManager is constructed after the cluster block.
		//
		// Order matters (mirrors Phase A):
		//   1. SetRBACCallbacks gives the FSM the per-node materialise
		//      hooks BEFORE flipping the proposer, so the first
		//      cluster-wide CreateOrganization has its callback wired
		//      and lands in SQLite on this node.
		//   2. SetRaftProposer flips RBACManager's write methods from
		//      direct-SQLite to Raft-propose.
		//   3. SeedRBACFromLocalSQLite runs leader-only, proposing
		//      Create<X> for every pre-existing RBAC row so post-upgrade
		//      clusters have their state replicated to followers.
		if clusterCoordinator != nil && rbacManager != nil {
			if fsm := clusterCoordinator.GetRaftFSM(); fsm != nil {
				fsm.SetRBACCallbacks(
					func(e *clusterraft.OrganizationEntry) {
						if err := rbacManager.ApplyCreateOrganization(cluster.ToAuthOrganizationEntry(e)); err != nil {
							log.Error().Err(err).Int64("organization_id", e.ID).Msg("Failed to materialise CreateOrganization into local SQLite")
						}
					},
					func(e *clusterraft.OrganizationEntry) {
						if err := rbacManager.ApplyUpdateOrganization(cluster.ToAuthOrganizationEntry(e)); err != nil {
							log.Error().Err(err).Int64("organization_id", e.ID).Msg("Failed to materialise UpdateOrganization into local SQLite")
						}
					},
					func(id int64) {
						if err := rbacManager.ApplyDeleteOrganization(id); err != nil {
							log.Error().Err(err).Int64("organization_id", id).Msg("Failed to materialise DeleteOrganization into local SQLite")
						}
					},
					func(e *clusterraft.TeamEntry) {
						if err := rbacManager.ApplyCreateTeam(cluster.ToAuthTeamEntry(e)); err != nil {
							log.Error().Err(err).Int64("team_id", e.ID).Msg("Failed to materialise CreateTeam into local SQLite")
						}
					},
					func(e *clusterraft.TeamEntry) {
						if err := rbacManager.ApplyUpdateTeam(cluster.ToAuthTeamEntry(e)); err != nil {
							log.Error().Err(err).Int64("team_id", e.ID).Msg("Failed to materialise UpdateTeam into local SQLite")
						}
					},
					func(id int64) {
						if err := rbacManager.ApplyDeleteTeam(id); err != nil {
							log.Error().Err(err).Int64("team_id", id).Msg("Failed to materialise DeleteTeam into local SQLite")
						}
					},
					func(e *clusterraft.RoleEntry) {
						if err := rbacManager.ApplyCreateRole(cluster.ToAuthRoleEntry(e)); err != nil {
							log.Error().Err(err).Int64("role_id", e.ID).Msg("Failed to materialise CreateRole into local SQLite")
						}
					},
					func(e *clusterraft.RoleEntry) {
						if err := rbacManager.ApplyUpdateRole(cluster.ToAuthRoleEntry(e)); err != nil {
							log.Error().Err(err).Int64("role_id", e.ID).Msg("Failed to materialise UpdateRole into local SQLite")
						}
					},
					func(id int64) {
						if err := rbacManager.ApplyDeleteRole(id); err != nil {
							log.Error().Err(err).Int64("role_id", id).Msg("Failed to materialise DeleteRole into local SQLite")
						}
					},
					func(e *clusterraft.MeasurementPermissionEntry) {
						if err := rbacManager.ApplyCreateMeasurementPermission(cluster.ToAuthMeasurementPermissionEntry(e)); err != nil {
							log.Error().Err(err).Int64("measurement_permission_id", e.ID).Msg("Failed to materialise CreateMeasurementPermission into local SQLite")
						}
					},
					func(id int64) {
						if err := rbacManager.ApplyDeleteMeasurementPermission(id); err != nil {
							log.Error().Err(err).Int64("measurement_permission_id", id).Msg("Failed to materialise DeleteMeasurementPermission into local SQLite")
						}
					},
					func(e *clusterraft.TokenMembershipEntry) {
						if err := rbacManager.ApplyAddTokenToTeam(cluster.ToAuthTokenMembershipEntry(e)); err != nil {
							log.Error().Err(err).Int64("membership_id", e.ID).Msg("Failed to materialise AddTokenToTeam into local SQLite")
						}
					},
					func(tokenID, teamID int64) {
						if err := rbacManager.ApplyRemoveTokenFromTeam(tokenID, teamID); err != nil {
							log.Error().Err(err).Int64("token_id", tokenID).Int64("team_id", teamID).Msg("Failed to materialise RemoveTokenFromTeam into local SQLite")
						}
					},
				)
				// Both callback sets are wired: from here a snapshot install
				// reconciles the local tables, and once this node has caught
				// up with the leader they are reconciled for everything
				// applied before the callbacks existed (#1336).
				authReconcileCtx, authReconcileCancel := context.WithCancel(context.Background())
				shutdownCoordinator.RegisterHook("cluster-auth-reconcile-cancel", func(context.Context) error {
					authReconcileCancel()
					return nil
				}, 5)
				startAuthReconcile(authReconcileCtx, fsm, clusterCoordinator, authManager.GetDB(), authManager, rbacManager,
					authReconcileRetry, logger.Get("auth-reconcile"))
				rbacProposer := cluster.NewCoordinatorAuthProposer(clusterCoordinator)
				if rbacProposer != nil {
					rbacManager.SetRaftProposer(rbacProposer)
					log.Info().Msg("Cluster RBAC replication enabled — RBAC writes now propagate via Raft")

					// Phase A.1: run the upgrade-seed AFTER the proposer
					// is wired and AFTER the leader is observed. Idempotent
					// — followers skip via IsLeader(). Under a 30s ceiling
					// to keep startup bounded.
					//
					// Run in a background goroutine so the HTTP server can
					// start listening immediately instead of blocking up to
					// 30s on the WaitForLeader call. On a cold start or
					// rolling upgrade the leader may take seconds to elect;
					// blocking startup would cause k8s liveness / readiness
					// probes to time out and the container to restart-loop.
					// The seed is leader-only and idempotent on re-run, so
					// completing it asynchronously is safe — followers
					// don't reach the seed body at all (IsLeader check),
					// and a re-elected leader will pick it up on its own
					// startup. Gemini PR #458 round 7 G23.
					//
					// Wire shutdown signal into the goroutine via a
					// cancellable seedCtx that a shutdown hook fires. If
					// the app receives SIGTERM during startup (operator
					// kills a restart-looping container, k8s rolls a
					// pod), we cancel mid-seed instead of fighting the
					// database close. The cancel is also called in defer
					// for the success path so the parent ctx never
					// leaks. Gemini PR #458 round 9 G30.
					seedCtx, seedCancel := context.WithCancel(context.Background())
					// Fire before everything else (priority < PriorityHTTPServer=10)
					// so the seed goroutine bails as soon as shutdown begins,
					// freeing the RBACManager connections + the cluster
					// coordinator's WaitForLeader before they get torn down
					// in the higher-priority hooks.
					shutdownCoordinator.RegisterHook("rbac-seed-cancel", func(ctx context.Context) error {
						seedCancel()
						return nil
					}, 5)
					go func() {
						defer seedCancel()
						if err := clusterCoordinator.WaitForLeader(30 * time.Second); err != nil {
							log.Warn().Err(err).Msg("Cluster RBAC seed: leader not observed within 30s; skipping (will retry on next restart)")
							return
						}
						// Bound the seed under a 30s timeout AND the
						// app-shutdown cancellation; whichever fires first
						// wins. context.WithTimeout chains off seedCtx so
						// either source of cancellation propagates.
						timedCtx, timedCancel := context.WithTimeout(seedCtx, 30*time.Second)
						defer timedCancel()
						if seedErr := rbacManager.SeedRBACFromLocalSQLite(timedCtx); seedErr != nil {
							log.Warn().Err(seedErr).Msg("Cluster RBAC seed: partial failure (cluster is still operable; missing rows can be re-issued by an operator)")
						}
					}()
				}
			}
		}
	} else {
		// Authentication disabled: register the logs route unguarded so the
		// endpoint still works for no-auth deployments. (When auth is enabled
		// it is registered with admin auth inside the block above, after the
		// middleware — GHSA-m3qr-fvp4-78xj.) Audit, when on, before it and
		// every later route (#1630).
		if auditMiddleware != nil {
			server.GetApp().Use(auditMiddleware)
		}
		server.RegisterLogsRoute(nil)
		server.RegisterMetricsRoutes(nil)
	}

	// x-arc-wait: visible (#1759), one instance for both write handlers so
	// the waiter limit is the node's. From cfg only, not the cluster router.
	waitVisible := api.NewWaitVisible(waitVisibleConfig(cfg))
	if writeForcingEnabled(cfg) {
		waitVisible.SetForcer(arrowBuffer, waitVisibleForceInterval(cfg))
	}

	// Write bytes in flight (#2031), one budget for every live write route;
	// set before they serve.
	writeBudget := api.ConfigureWriteAdmission(cfg.Ingest.MaxWriteBytesInFlight, cfg.Ingest.MaxWriteBytesInFlightAuto,
		time.Duration(cfg.Ingest.WriteAdmissionWaitMS)*time.Millisecond, arrowBuffer.MemoryLimitBytes())
	if writeBudget > 0 {
		log.Info().
			Int64("max_write_bytes_in_flight", writeBudget).
			Bool("auto", cfg.Ingest.MaxWriteBytesInFlightAuto).
			Int("write_admission_wait_ms", cfg.Ingest.WriteAdmissionWaitMS).
			Msg("Write bytes in flight limited")
	} else if cfg.Ingest.MaxWriteBytesInFlightAuto {
		log.Warn().Msg("ingest.max_write_bytes_in_flight = \"auto\" found no memory limit to size against: the limit is off")
	}

	// Register MessagePack handler with Arrow buffer
	msgpackHandler := api.NewMsgPackHandler(logger.Get("msgpack"), arrowBuffer, server.GetMaxPayloadSize())
	if authManager != nil && rbacManager != nil {
		msgpackHandler.SetAuthAndRBAC(authManager, rbacManager)
	}
	msgpackHandler.SetWaitVisible(waitVisible)
	msgpackHandler.RegisterRoutes(server.GetApp())

	// Register Line Protocol handler
	lineProtocolHandler := api.NewLineProtocolHandler(arrowBuffer, logger.Get("lineprotocol"))
	if authManager != nil && rbacManager != nil {
		lineProtocolHandler.SetAuthAndRBAC(authManager, rbacManager)
	}
	// Bounds the Prometheus Remote Write body and its decoded size (#1383).
	lineProtocolHandler.SetMaxPayloadSize(server.GetMaxPayloadSize())
	lineProtocolHandler.SetWaitVisible(waitVisible)
	lineProtocolHandler.RegisterRoutes(server.GetApp())

	// Register the edge-sync hub receive endpoint (#569).
	//
	// Opt-in: an Arc that is not a hub must not expose a remotely-writable
	// surface. When enabled, two independent auth layers apply — Arc's API
	// token middleware on the route group, and a per-spoke HMAC inside the
	// handler that binds spoke, hub, path, and content digest.
	//
	// storageBackend is always non-nil here (main exits earlier if it fails to
	// construct), but clusterCoordinator may be nil: OSS standalone runs a hub
	// with no Raft manifest, where the backend's own listing is the manifest.
	// RegisterFile is therefore nil in that mode rather than assumed present.
	// Either role independently: a hub can take network pushes, drives off an
	// air gap, or both. They share the registry, index, and receiver, which is
	// why they live in one block.
	// Hoisted: on a dual-role (hub+spoke) node the spoke block below needs
	// the registry to exclude received namespaces from its own discovery.
	var spokeRegistry *edgesync.Registry
	// hubReceiptMarker marks sync_received receipts for hub-consumed spoke
	// files (grouped by namespace). Built whenever the edge-sync receive or
	// import side is enabled (both write receipts); shared by compaction's
	// consumed-inputs observer (#619), tiering's hot-file-removal hook (#687)
	// and a DELETE's partial rewrite (#1666), all of which preserve the
	// content. Remains nil otherwise,
	// which keeps tiering's spoke-migration gate closed.
	var hubReceiptMarker func(paths []string) error
	// #1683: the three other receipt markers. hubInPlaceMarker for tiering
	// (the holder is the same key in cold), hubNoHolderMarker for a row DELETE
	// about to rewrite (no holder a spoke may be deleted against), and
	// hubCompactedIntoMarker for compaction, with the job's output.
	var (
		hubInPlaceMarker       func(paths []string) error
		hubNoHolderMarker      func(paths []string) error
		hubCompactedIntoMarker func(inputs []string, output string) error
	)
	// spokeDeleteTiering and spokeDeleteInvalidate are filled in once the
	// tiering manager and the query-cache invalidator exist, after the spoke
	// block that wires delete_after_sync; the deleter reads them atomically.
	var (
		spokeDeleteTiering    atomic.Pointer[tiering.Manager]
		spokeDeleteInvalidate atomic.Pointer[func()]
		spokeDeleteReady      atomic.Bool
	)
	// hubNamespaceRemover and hubRemovalMarker mark receipts REMOVED for
	// content the hub deletes on purpose (#1186): a confirmed database delete
	// of a spoke namespace, and retention. Wired into the databases and
	// retention handlers below; nil when this node is not an edge-sync hub.
	var (
		hubNamespaceRemover func(ctx context.Context, name string) error
		hubRemovalMarker    func(ctx context.Context, paths []string) error
		hubRowDeleteMarker  func(ctx context.Context, paths []string) error
		// hubColdTier is the tiering manager once it is wired below, so the
		// forget route's guard can see the cold tier (#1186). Atomic: the
		// route can be called once the server is up, before or after that.
		hubColdTier atomic.Pointer[tiering.Manager]
	)
	if cfg.EdgeSync.Enabled || cfg.EdgeSync.Import.Active() {
		var registerFile func(context.Context, *edgesync.ReceivedFile) error
		if clusterCoordinator != nil {
			coord := clusterCoordinator
			registerFile = func(ctx context.Context, f *edgesync.ReceivedFile) error {
				return coord.RegisterFileInManifest(ctx, clusterraft.FileEntry{
					Path:        f.Path,
					SHA256:      f.SHA256,
					SizeBytes:   f.SizeBytes,
					Database:    f.Database(),
					Measurement: f.Measurement(),
					// PartitionTime drives hot/cold routing and tiering age
					// checks; leaving it zero would make a synced file look
					// infinitely old to the migrator and exclude it from
					// time-ranged queries.
					PartitionTime: f.PartitionTime(),
					// The RECEIVING node, per the field's contract ("node that
					// first wrote the file") — the compaction bridge sets it
					// the same way. A spoke ID here (#613) only worked through
					// the resolver's all-healthy-peers fallback and would
					// break any future routing keyed on this field; the spoke
					// identity is already the path's first segment.
					OriginNodeID: coord.LocalNodeID(),
					Tier:         "hot",
					CreatedAt:    time.Now().UTC(),
				})
			}
		}

		// The hub index lives in the shared SQLite DB alongside auth and audit
		// data. It is what lets reconcile answer without reading parquet
		// bytes — the Raft manifest only exists in cluster mode, so a
		// standalone hub would otherwise have to hash every candidate file.
		//
		// sharedSQLiteHandle borrows the auth manager's handle when auth is
		// enabled and opens a dedicated one otherwise, so a hub works with
		// auth disabled (an OSS deployment behind its own perimeter) without
		// a second handle on the same file.
		syncDB, syncOwnsDB, err := sharedSQLiteHandle(authManager, cfg.Auth.DBPath)
		if err != nil {
			log.Fatal().Err(err).Str("path", cfg.Auth.DBPath).Msg("Failed to open the edge sync database; refusing to start")
		}
		if syncOwnsDB {
			// Close only a handle this block opened. A borrowed one belongs to
			// the auth manager, which closes it at PriorityAuth.
			shutdownCoordinator.RegisterHook("edgesync-db", func(context.Context) error {
				return syncDB.Close()
			}, shutdown.PriorityDatabase)
		}

		hubIndex, err := edgesync.NewHubIndex(syncDB, logger.Get("edgesync"))
		if err != nil {
			log.Fatal().Err(err).Msg("Failed to create edge sync hub index; refusing to start")
		}
		// #1667: on a cluster hub, removals run on the writer and mark the
		// writer's receipts, while this node's receipts belong to the spokes
		// that sync here. The manifest tells a stale receipt removed
		// cluster-wide from a local copy that is missing.
		var hubManifest edgesync.ClusterManifest
		// Only with Raft: a cluster run without it (cluster.raft_data_dir
		// empty) has no manifest to ask, and every catch-up would fail and
		// stall the spokes' sync for good.
		if clusterCoordinator != nil && clusterCoordinator.HasRaft() {
			hubManifest = coordinatorManifest{c: clusterCoordinator}
		}

		// Spoke secrets are encrypted at rest with the same key MQTT uses for
		// broker passwords. Encrypted rather than hashed because HMAC
		// verification recomputes the MAC from the secret, so the hub needs
		// the plaintext at request time — a one-way hash cannot serve that.
		//
		// No plaintext fallback: without a key the hub refuses to start,
		// because a silent downgrade would leave every spoke's write
		// credential readable in a database that also holds audit logs.
		syncEncryptionKey, keyErr := mqtt.GetEncryptionKey()
		if keyErr != nil {
			log.Fatal().Err(keyErr).Msg("Failed to read ARC_ENCRYPTION_KEY for edge sync; refusing to start")
		}
		if syncEncryptionKey == nil {
			log.Fatal().Msg("edge_sync.enabled=true requires ARC_ENCRYPTION_KEY: spoke secrets are encrypted at rest and Arc will not store them in plaintext")
		}
		syncEncryptor, err := mqtt.NewPasswordEncryptor(syncEncryptionKey)
		if err != nil {
			log.Fatal().Err(err).Msg("Failed to create the edge sync secret encryptor; refusing to start")
		}

		spokeRegistry, err = edgesync.NewRegistry(syncDB, syncEncryptor, logger.Get("edgesync"))
		if err != nil {
			log.Fatal().Err(err).Msg("Failed to create the edge sync spoke registry; refusing to start")
		}
		// Spoke IDs differing only in case or Unicode normalization are one
		// directory only where the storage folds names (#740): a local root on
		// macOS APFS or Windows. Object stores and Linux filesystems compare
		// names byte for byte, and an existing pair keeps syncing there.
		spokeRegistry.SetNameFolding(storageFoldsNames(storageBackend, logger.Get("edgesync")))

		// Receipt marker shared by hub compaction (#619) and tiering's
		// hot-file-removal hook (#687). Group by first path segment and
		// attempt the receipt mark. No registry consultation: MarkCompacted
		// is an UPDATE, so inputs from ordinary databases match no receipts
		// and no-op — which also makes this immune to a registration deleted
		// mid-cycle (review N1b). Any failure is RETURNED: compaction then
		// keeps the crash-recovery manifest so recovery re-fires the marks
		// (deep-review B1), and tiering aborts the migration before any
		// delete.
		markLogger := logger.Get("edgesync")
		// #1186: a database delete takes one path segment, so for a spoke
		// namespace the name is the spoke and every receipt of it goes. For
		// any other database the UPDATE matches no receipt.
		hubNamespaceRemover = func(ctx context.Context, name string) error {
			return hubIndex.MarkSpokeRemoved(ctx, name, edgesync.RemovedByOperatorDelete)
		}
		hubRemovalMarker = hubRemovalMarkerFor(hubIndex, edgesync.RemovedByRetention)
		hubRowDeleteMarker = hubRemovalMarkerFor(hubIndex, edgesync.RemovedByRowDelete)
		hubReceiptMarker = hubCompactedMarker(hubIndex.MarkCompacted, markLogger)
		hubInPlaceMarker = hubCompactedMarker(hubIndex.MarkCompactedInPlace, markLogger)
		hubNoHolderMarker = hubCompactedMarker(hubIndex.MarkCompactedNoHolder, markLogger)
		hubCompactedIntoMarker = func(inputs []string, output string) error {
			// #1683: one job, one output, one spoke namespace (compaction
			// runs per {spoke}/{db} pseudo-database). An output outside a
			// spoke namespace, or inputs from another, record nothing.
			ns, _, ok := strings.Cut(output, "/")
			if !ok || ns == "" {
				return nil
			}
			markCtx, markCancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer markCancel()
			var rest, full []string
			for _, in := range inputs {
				first, r, found := strings.Cut(in, "/")
				if !found || first != ns || r == "" {
					continue
				}
				// An input whose file still exists was not consumed: a staged
				// commit keeps inputs the manifest lists again, and a re-fire
				// can follow a forget and re-send. Its receipt belongs to the
				// file that is there now, not to this output.
				present, err := storageBackend.Exists(markCtx, in)
				if err != nil && !storage.IsStoreNotFound(err) {
					return fmt.Errorf("check compacted input %q: %w", in, err)
				}
				if present {
					continue
				}
				rest = append(rest, r)
				full = append(full, in)
			}
			if err := hubIndex.MarkCompactedInto(markCtx, ns, rest, full, output); err != nil {
				markLogger.Warn().Err(err).Str("namespace", ns).Str("output", output).
					Msg("Could not record the compaction output on the receipts; the caller retries")
				return err
			}
			return nil
		}

		// #619: hub compaction of received spoke namespaces. Wiring ORDER is
		// load-bearing (review F9): the consumed-inputs observer goes in
		// BEFORE the namespace expander, so no scheduler tick can compact
		// received raws without marking their receipts. compactionManager
		// may be nil independently (CLAUDE.md nil rule).
		if compactionManager != nil && cfg.EdgeSync.CompactReceivedNamespaces {
			compactionManager.SetOnConsumedInputs(hubReceiptMarker)
			compactionManager.SetOnConsumedInto(hubCompactedIntoMarker)
			compactionManager.SetNamespaceExpander(receivedNamespaces(spokeRegistry))
			log.Info().Msg("Hub compaction of received spoke namespaces enabled (edge_sync.compact_received_namespaces)")
		}

		receiver, err := edgesync.NewReceiver(edgesync.ReceiverConfig{
			Backend:      storageBackend,
			Index:        hubIndex,
			Manifest:     hubManifest,
			Logger:       logger.Get("edgesync"),
			RegisterFile: registerFile,
			HoldPath:     edgeSyncHoldPath(clusterCoordinator),
			RecordActivity: func(ctx context.Context, spokeID string, files, bytes int64) {
				// Best-effort: a failed counter update must not fail a
				// verified transfer, so this logs and returns.
				if err := spokeRegistry.RecordActivity(ctx, spokeID, files, bytes); err != nil {
					activityLogger := logger.Get("edgesync")
					activityLogger.Warn().Err(err).Str("spoke_id", spokeID).
						Msg("Failed to record spoke activity")
				}
			},
		})
		if err != nil {
			log.Fatal().Err(err).Msg("Failed to create edge sync receiver; refusing to start")
		}

		reconciler, err := edgesync.NewReconciler(edgesync.ReconcilerConfig{
			Index:      hubIndex,
			Backend:    storageBackend,
			MaxEntries: cfg.EdgeSync.MaxReconcileEntries,
			Manifest:   hubManifest,
			// #1683: a compacted receipt whose holder migrated to cold.
			ColdExists: func(ctx context.Context, path string) (bool, error) {
				tm := hubColdTier.Load()
				if tm == nil {
					return false, nil
				}
				cold := tm.ColdBackend()
				if cold == nil {
					return false, nil
				}
				return cold.Exists(ctx, path)
			},
		})
		if err != nil {
			log.Fatal().Err(err).Msg("Failed to create edge sync reconciler; refusing to start")
		}

		syncAdminHandler, err := api.NewEdgeSyncAdminHandler(spokeRegistry, authManager, logger.Get("edgesync"))
		if err != nil {
			log.Fatal().Err(err).Msg("Failed to create the edge sync admin handler; refusing to start")
		}
		syncAdminHandler.SetReceiptRecovery(hubIndex, storageBackend)
		syncAdminHandler.SetColdStorage(func() storage.Backend {
			if tm := hubColdTier.Load(); tm != nil {
				return tm.ColdBackend()
			}
			return nil
		})
		syncAdminHandler.RegisterRoutes(server.GetApp())

		// The spoke-facing receive endpoints mount ONLY for a network hub. An
		// import-only hub takes drives and must not expose a remotely-writable
		// surface just because it can read a bundle off a mount point.
		if cfg.EdgeSync.Enabled {
			// Guarded like every SetAuthAndRBAC call: a nil *auth.RBACManager
			// assigned into the RBACChecker field would be a typed nil that
			// passes the handler's nil checks (#1561).
			var edgeSyncRBAC api.RBACChecker
			if authManager != nil && rbacManager != nil {
				edgeSyncRBAC = rbacManager
			}
			syncHandler, err := api.NewEdgeSyncHandler(api.EdgeSyncHandlerConfig{
				Receiver:     receiver,
				Reconciler:   reconciler,
				SpokeSecrets: api.RegistrySpokeSecrets(spokeRegistry, logger.Get("edgesync")),
				Replay:       security.NewNonceCache(security.HMACTimestampTolerance),
				HubID:        cfg.EdgeSync.HubID,
				MaxFileBytes: cfg.EdgeSync.MaxFileBytes,
				AuthManager:  authManager,
				RBAC:         edgeSyncRBAC,
				Logger:       logger.Get("edgesync"),
				// Pushed files are ingestion: refused on grace days 7-14.
				WritesStopped: licenseClient.WritesStopped,
			})
			if err != nil {
				log.Fatal().Err(err).Msg("Failed to create edge sync handler; refusing to start")
			}
			syncHandler.RegisterRoutes(server.GetApp())

			// Hourly staging sweep. A spoke that declares a large upload, sends
			// a few bytes, and never returns leaves a partial in .sync-staging;
			// without this nothing ever reclaims that space and the staging
			// area grows without bound (the receiver's own doc-comment calls
			// out the DoS). Network hub only: staged partials exist only where
			// uploads arrive, and the import path never stages.
			sweepAge := time.Duration(cfg.EdgeSync.StagingSweepMaxAgeHours) * time.Hour
			if sweepAge > 0 {
				sweepCtx, sweepCancel := context.WithCancel(context.Background())
				shutdownCoordinator.RegisterHook("edgesync-staging-sweep", func(ctx context.Context) error {
					sweepCancel()
					return nil
				}, shutdown.PriorityBuffer)
				go func() {
					sweepLogger := logger.Get("edgesync")
					ticker := time.NewTicker(time.Hour)
					defer ticker.Stop()
					for {
						select {
						case <-sweepCtx.Done():
							return
						case <-ticker.C:
							swept, err := receiver.SweepStaging(sweepCtx, sweepAge, time.Now())
							if err != nil {
								sweepLogger.Warn().Err(err).Msg("Edge sync staging sweep failed")
								continue
							}
							if swept > 0 {
								sweepLogger.Info().Int("swept", swept).
									Msg("Reclaimed abandoned staged uploads")
							}
						}
					}
				}()
			}
		}

		// Air-gap import, independent of the network receive endpoints.
		// The importer serves both bundle sources: a drive (import.enabled,
		// the HTTP route below) and a relay bucket (import.relay.enabled,
		// #1685). Either may be on without the other.
		if cfg.EdgeSync.Import.Active() {
			importLogger := logger.Get("edgesync-import")

			bundleIndex, err := edgesync.NewBundleIndex(syncDB, importLogger)
			if err != nil {
				log.Fatal().Err(err).Msg("Failed to create the bundle index; refusing to start")
			}

			// A SEPARATE receiver whose RegisterFile collects rather than
			// proposes. The online receiver above proposes to the Raft
			// manifest once per file, which is right at one file per HTTP
			// request but would emit one proposal per file in an import's
			// tight loop — 10,000 for a 10,000-file bundle, against the
			// Cluster Operations Checklist's batch-at-1000 rule.
			collector := edgesync.NewCollectingRegistrar()
			importReceiver, err := edgesync.NewReceiver(edgesync.ReceiverConfig{
				Backend:      storageBackend,
				Index:        hubIndex,
				Manifest:     hubManifest,
				Logger:       importLogger,
				RegisterFile: collector.Register,
				HoldPath:     edgeSyncHoldPath(clusterCoordinator),
				RecordActivity: func(ctx context.Context, spokeID string, files, bytes int64) {
					if err := spokeRegistry.RecordActivity(ctx, spokeID, files, bytes); err != nil {
						importLogger.Warn().Err(err).Str("spoke_id", spokeID).
							Msg("Failed to record spoke activity")
					}
				},
			})
			if err != nil {
				log.Fatal().Err(err).Msg("Failed to create the bundle import receiver; refusing to start")
			}

			// Nil in standalone mode: there is no manifest to update, and the
			// hub index the receiver already wrote is the whole record.
			var flushManifest func(context.Context, []*edgesync.ReceivedFile) error
			if clusterCoordinator != nil {
				coord := clusterCoordinator
				flushManifest = func(ctx context.Context, files []*edgesync.ReceivedFile) error {
					ops := make([]clusterraft.BatchFileOp, 0, len(files))
					for _, f := range files {
						payload, err := json.Marshal(clusterraft.RegisterFilePayload{
							File: clusterraft.FileEntry{
								Path:        f.Path,
								SHA256:      f.SHA256,
								SizeBytes:   f.SizeBytes,
								Database:    f.Database(),
								Measurement: f.Measurement(),
								// Same reasoning as the online path: a zero
								// PartitionTime would make the file look
								// infinitely old to the tiering migrator and
								// drop it from time-ranged queries.
								PartitionTime: f.PartitionTime(),
								// The receiving node, as on the online path
								// (#613); spoke identity lives in the path.
								OriginNodeID: coord.LocalNodeID(),
								Tier:         "hot",
								CreatedAt:    time.Now().UTC(),
							},
						})
						if err != nil {
							return fmt.Errorf("marshal manifest entry for %q: %w", f.Path, err)
						}
						ops = append(ops, clusterraft.BatchFileOp{
							Type:    clusterraft.CommandRegisterFile,
							Payload: payload,
						})
					}
					return coord.BatchFileOpsInManifestContext(ctx, ops)
				}
			}

			importer, err := edgesync.NewImporter(edgesync.ImporterConfig{
				Receiver:      importReceiver,
				Collector:     collector,
				Index:         bundleIndex,
				Registry:      spokeRegistry,
				HubID:         cfg.EdgeSync.HubID,
				MaxFiles:      cfg.EdgeSync.Import.MaxFiles,
				FlushManifest: flushManifest,
				HoldPaths:     edgeSyncHoldPaths(clusterCoordinator),
				// #1684: sign the hub's verify answer into each ack, so an
				// air-gapped spoke can delete what the hub provably holds.
				Verify: func(ctx context.Context, spokeID string, entries []edgesync.ReconcileEntry) (*edgesync.VerifyResult, error) {
					return reconciler.Verify(ctx, spokeID, entries, nil)
				},
				VerifyMaxEntries: reconciler.MaxEntries(),
				Logger:           importLogger,
			})
			if err != nil {
				log.Fatal().Err(err).Msg("Failed to create the bundle importer; refusing to start")
			}

			if cfg.EdgeSync.Import.Enabled {
				localRoot := ""
				if cfg.Storage.Backend == "local" {
					localRoot = cfg.Storage.LocalPath
				}
				importPolicy, err := edgesync.NewDestinationPolicy(cfg.EdgeSync.Import.AllowedDirs, localRoot)
				if err != nil {
					log.Fatal().Err(err).Msg("Failed to resolve the bundle import policy; refusing to start")
				}
				importHandler, err := api.NewEdgeSyncImportHandler(
					importer, importPolicy, bundleIndex, authManager, importLogger)
				if err != nil {
					log.Fatal().Err(err).Msg("Failed to create the bundle import handler; refusing to start")
				}
				importHandler.SetTimeout(cfg.EdgeSync.Import.Timeout)
				importHandler.RegisterRoutes(server.GetApp())

				importLogger.Info().
					Str("hub_id", cfg.EdgeSync.HubID).
					Bool("clustered", clusterCoordinator != nil).
					Msg("Edge sync bundle import enabled; import a drive with POST /api/v1/bundle-import")
			}

			if cfg.EdgeSync.Import.Relay.Enabled {
				startHubRelay(cfg, importer, authManager, licenseClient, clusterCoordinator, server, shutdownCoordinator, importLogger)
			}
		}

		// A hub with no registered spokes rejects everything, which is correct
		// but easy to mistake for a broken deployment. Say so once at startup
		// rather than leaving an operator to infer it from 401s.
		syncLogger := logger.Get("edgesync")

		// Spoke registration is admin-token protected, but with auth disabled
		// there are no tokens — so anyone who can reach the port can register
		// a spoke and mint themselves working write credentials. That matches
		// every other Arc admin endpoint in this mode, but the consequence is
		// sharper here, so say it out loud rather than leaving it implicit.
		if !cfg.Auth.Enabled {
			syncLogger.Warn().
				Str("hub_id", cfg.EdgeSync.HubID).
				Msg("auth.enabled=false: edge sync spoke registration is UNAUTHENTICATED — anyone who can reach this port can register a spoke and obtain write credentials. Enable auth or restrict network access to this hub.")
		}

		// Also proves the configured key still decrypts what is stored. A
		// changed ARC_ENCRYPTION_KEY is systemic and otherwise invisible — the
		// admin endpoints keep answering 200 while every spoke fails auth — so
		// refuse to start rather than wait for a missed contact window to
		// reveal it.
		countCtx, cancelCount := context.WithTimeout(context.Background(), 10*time.Second)
		spokeCount, countErr := spokeRegistry.VerifyStoredSecrets(countCtx)
		cancelCount()
		if countErr != nil {
			log.Fatal().Err(countErr).Msg("Edge sync spoke registry is unusable; refusing to start")
		}
		// Spoke IDs registered before the validator tightened are still in the
		// table and still enabled, and the only signal an operator would
		// otherwise get is an edge box failing at the far end (#737).
		idCtx, cancelIDs := context.WithTimeout(context.Background(), 10*time.Second)
		badIDs, idErr := spokeRegistry.InvalidStoredIDs(idCtx)
		cancelIDs()
		if idErr != nil {
			syncLogger.Warn().Err(idErr).Msg("Could not check registered spoke IDs against the current rules")
		}
		for id, reason := range badIDs {
			syncLogger.Warn().
				Str("spoke_id", id).
				Err(reason).
				Msg("Registered spoke ID is invalid or conflicts with another ID; this spoke cannot sync until it is re-registered with a distinct, filesystem-safe ID")
		}
		{
			colCtx, cancelCol := context.WithTimeout(context.Background(), 10*time.Second)
			colliding, colErr := spokeRegistry.CollidingStoredIDs(colCtx)
			cancelCol()
			if colErr != nil {
				syncLogger.Warn().Err(colErr).Msg("Could not check registered spoke IDs for case or Unicode collisions")
			}
			for id, others := range colliding {
				syncLogger.Warn().
					Str("spoke_id", id).
					Strs("colliding_with", others).
					Msg("Registered spoke ID differs from another only in case or Unicode normalization; both keep syncing on this storage, but on a volume that folds that difference (macOS, Windows) they would share one directory. Re-register one under a distinct ID")
			}
		}

		if spokeCount == 0 {
			syncLogger.Warn().
				Str("hub_id", cfg.EdgeSync.HubID).
				Msg("Edge sync hub enabled with no registered spokes; every sync request will be rejected until one is registered via POST /api/v1/sync-spokes")
		} else {
			syncLogger.Info().
				Str("hub_id", cfg.EdgeSync.HubID).
				Int64("registered_spokes", spokeCount).
				Msg("Edge sync hub enabled")
		}
	}

	// Register the edge-sync SPOKE side (#569) — this instance pushing its
	// files to a hub. Independent of the hub block above: an Arc can be a hub,
	// a spoke, both, or neither.
	//
	// The secret comes from ARC_EDGE_SYNC_SPOKE_SECRET only; config load
	// already refused a config-file secret and verified every required field,
	// so by here the configuration is known good.
	// Either role independently: a spoke with intermittent connectivity runs
	// the agent, a fully air-gapped one only exports bundles, and a spoke that
	// does both runs both. The shared ledger is why they live in one block.
	if cfg.EdgeSync.Spoke.Active() {
		spokeLogger := logger.Get("edgesync-spoke")

		// The ledger shares the auth database file, like the hub index. With
		// auth enabled both roles borrow the auth manager's handle; with auth
		// disabled each role opens its own handle on the same file — safe
		// under WAL + busy_timeout, just not shared.
		spokeDB, spokeOwnsDB, err := sharedSQLiteHandle(authManager, cfg.Auth.DBPath)
		if err != nil {
			log.Fatal().Err(err).Str("path", cfg.Auth.DBPath).Msg("Failed to open the edge sync spoke database; refusing to start")
		}
		if spokeOwnsDB {
			shutdownCoordinator.RegisterHook("edgesync-spoke-db", func(context.Context) error {
				return spokeDB.Close()
			}, shutdown.PriorityDatabase)
		}

		spokeLedger, err := edgesync.NewLedger(spokeDB, spokeLogger)
		if err != nil {
			log.Fatal().Err(err).Msg("Failed to create the edge sync ledger; refusing to start")
		}

		// Issue #610: swap the fail-closed startup placeholder for the real
		// ledger-backed gate, and install the compacted-output observer.
		// compactionManager may be nil (independently enabled — CLAUDE.md
		// nil rule); the placeholder was only installed when it wasn't.
		var compactionDeferEpoch time.Time
		if compactionManager != nil && !cfg.EdgeSync.Spoke.DeferCompactionUntilSynced {
			// The epoch means "the gate has been continuously active since
			// this instant". Compaction is about to run UNGATED, so a stored
			// epoch is now a lie — outputs produced from here on may consume
			// undelivered raws, and re-activating the gate later must treat
			// them as legacy (sync once), not as delivered. Clearing it makes
			// the next activation stamp a fresh epoch.
			clearCtx, clearCancel := context.WithTimeout(context.Background(), 10*time.Second)
			if err := spokeLedger.ClearMeta(clearCtx, edgesync.MetaCompactionDeferEpoch); err != nil {
				log.Warn().Err(err).Msg("Could not clear the compaction-defer epoch; " +
					"re-enabling defer_compaction_until_synced later may mis-classify this period's compacted outputs")
			}
			clearCancel()
		}
		if compactionManager != nil && cfg.EdgeSync.Spoke.DeferCompactionUntilSynced {
			epochCtx, epochCancel := context.WithTimeout(context.Background(), 10*time.Second)
			epochStr, err := spokeLedger.EnsureMetaOnce(epochCtx,
				edgesync.MetaCompactionDeferEpoch, time.Now().UTC().Format(time.RFC3339Nano))
			epochCancel()
			if err != nil {
				// The fail-closed placeholder stays in place: compaction
				// defers everything rather than risking undelivered rows.
				log.Error().Err(err).Msg("Could not establish the compaction-defer epoch; " +
					"compaction will defer ALL files until restart")
			} else {
				compactionDeferEpoch, err = time.Parse(time.RFC3339Nano, epochStr)
				if err != nil {
					log.Error().Err(err).Str("stored", epochStr).
						Msg("Stored compaction-defer epoch is unreadable; compaction will defer ALL files until restart")
				} else {
					compactionManager.SetSyncEligibility(edgesync.NewCompactionEligibility(
						spokeLedger, cfg.EdgeSync.Spoke.HubID, compactionDeferEpoch, spokeLogger))
					compactionManager.SetOnCompactedOutput(edgesync.NewCompactedOutputObserver(
						spokeLedger, cfg.EdgeSync.Spoke.HubID, compactionDeferEpoch, spokeLogger))
					log.Info().Time("epoch", compactionDeferEpoch).
						Msg("Compaction defers until edge sync delivery; compacted outputs will not sync (edge_sync.spoke.defer_compaction_until_synced)")
				}
			}
		}

		// The network agent. Skipped entirely on a fully air-gapped spoke,
		// which has no hub URL to build a transport from.
		var syncAgent *edgesync.Agent
		var automaticSync bool
		if cfg.EdgeSync.Spoke.Enabled {
			if cfg.EdgeSync.Spoke.HubToken == "" {
				log.Warn().Msg("ARC_EDGE_SYNC_HUB_TOKEN is not set; a hub running with auth enabled " +
					"(the default) will reject every sync request with 401. Set it to an Arc API " +
					"token with write permission on the hub, or disable auth on the hub.")
			}
			spokeTransport, err := edgesync.NewHTTPTransport(edgesync.HTTPTransportConfig{
				BaseURL:  cfg.EdgeSync.Spoke.HubURL,
				SpokeID:  cfg.EdgeSync.Spoke.SpokeID,
				Secret:   cfg.EdgeSync.Spoke.Secret,
				APIToken: cfg.EdgeSync.Spoke.HubToken,
			})
			if err != nil {
				log.Fatal().Err(err).Msg("Failed to create the edge sync transport; refusing to start")
			}

			syncAgent, err = edgesync.NewAgent(edgesync.AgentConfig{
				Ledger:        spokeLedger,
				Transport:     spokeTransport,
				Backend:       storageBackend,
				HubID:         cfg.EdgeSync.Spoke.HubID,
				SpokeID:       cfg.EdgeSync.Spoke.SpokeID,
				MaxAttempts:   cfg.EdgeSync.Spoke.MaxAttempts,
				MaxConcurrent: cfg.EdgeSync.Spoke.MaxConcurrent,
				BatchSize:     cfg.EdgeSync.Spoke.BatchSize,
				Logger:        spokeLogger,
			})
			if err != nil {
				log.Fatal().Err(err).Msg("Failed to create the edge sync agent; refusing to start")
			}
			syncAgent.SetCompactionDeferEpoch(compactionDeferEpoch)
			if spokeRegistry != nil {
				syncAgent.SetNamespaceExcluder(receivedNamespaces(spokeRegistry))
			}
			if cfg.EdgeSync.Spoke.DeleteAfterSync {
				syncAgent.SetDeleteAfterSyncAcceptCompacted(cfg.EdgeSync.Spoke.DeleteAfterSyncAcceptCompacted)
				syncAgent.SetDeleteAfterSync(cfg.EdgeSync.Spoke.DeleteAfterSyncDelay,
					spokeLocalDeleter(storageBackend, &spokeDeleteTiering, &spokeDeleteReady),
					func() {
						if f := spokeDeleteInvalidate.Load(); f != nil {
							(*f)()
						}
						flushSpokeDeleted()
					})
				spokeLogger.Warn().Dur("delay", cfg.EdgeSync.Spoke.DeleteAfterSyncDelay).
					Msg("edge_sync.spoke.delete_after_sync is on: local copies of synced files are deleted once the hub verifies it holds them; local queries no longer see that data")
			}
		}

		// Air-gap export, independent of the network agent above.
		var bundleExporter *edgesync.Exporter
		if cfg.EdgeSync.Spoke.ExportsBundles() {
			// The storage root is passed so the policy can refuse it outright:
			// exporting into it would make the next discovery pass find the
			// exported copies and queue them for sync.
			// Only meaningful for a local backend; for S3/Azure there is no
			// local root to protect and the policy simply skips that check.
			localRoot := ""
			if cfg.Storage.Backend == "local" {
				localRoot = cfg.Storage.LocalPath
			}
			// A relay-only spoke builds the exporter too, but /export and /ack
			// stay closed unless drive export is on: no allowed directories.
			var allowedDirs []string
			if cfg.EdgeSync.Spoke.Bundle.Enabled {
				allowedDirs = cfg.EdgeSync.Spoke.Bundle.AllowedDirs
			}
			policy, err := edgesync.NewDestinationPolicy(allowedDirs, localRoot)
			if err != nil {
				log.Fatal().Err(err).Msg("Failed to resolve the bundle destination policy; refusing to start")
			}

			bundleWriter, err := edgesync.NewBundleWriter(edgesync.BundleWriterConfig{
				Backend: storageBackend,
				SpokeID: cfg.EdgeSync.Spoke.SpokeID,
				HubID:   cfg.EdgeSync.Spoke.HubID,
				Secret:  cfg.EdgeSync.Spoke.Secret,
				Logger:  spokeLogger,
			})
			if err != nil {
				log.Fatal().Err(err).Msg("Failed to create the bundle writer; refusing to start")
			}

			// Its own discoverer: an air-gapped spoke runs no agent, so this
			// is the only thing that ever populates its ledger.
			bundleDiscoverer, err := edgesync.NewDiscoverer(
				spokeLedger, storageBackend, cfg.EdgeSync.Spoke.HubID, spokeLogger)
			if err != nil {
				log.Fatal().Err(err).Msg("Failed to create the bundle discoverer; refusing to start")
			}
			bundleDiscoverer.SetCompactionDeferEpoch(compactionDeferEpoch)
			if spokeRegistry != nil {
				bundleDiscoverer.SetNamespaceExcluder(receivedNamespaces(spokeRegistry))
			}

			bundleExporter, err = edgesync.NewExporter(edgesync.ExporterConfig{
				Ledger:     spokeLedger,
				Writer:     bundleWriter,
				Policy:     policy,
				Discoverer: bundleDiscoverer,
				HubID:      cfg.EdgeSync.Spoke.HubID,
				MaxFiles:   cfg.EdgeSync.Spoke.Bundle.MaxFiles,
				MaxBytes:   cfg.EdgeSync.Spoke.Bundle.MaxBytes,
				Logger:     spokeLogger,
			})
			if err != nil {
				log.Fatal().Err(err).Msg("Failed to create the bundle exporter; refusing to start")
			}
			if cfg.EdgeSync.Spoke.DeleteAfterSync {
				// #1684: files a signed ack attests as held are deleted right
				// after the ack is applied, and on a timer for the delay.
				attested := &edgesync.AttestedDeleter{
					Ledger: spokeLedger,
					HubID:  cfg.EdgeSync.Spoke.HubID,
					Delete: spokeLocalDeleter(storageBackend, &spokeDeleteTiering, &spokeDeleteReady),
					AfterDeletes: func() {
						if f := spokeDeleteInvalidate.Load(); f != nil {
							(*f)()
						}
						flushSpokeDeleted()
					},
					Delay:           cfg.EdgeSync.Spoke.DeleteAfterSyncDelay,
					MaxAge:          cfg.EdgeSync.Spoke.DeleteAfterSyncAckMaxAge,
					AcceptCompacted: cfg.EdgeSync.Spoke.DeleteAfterSyncAcceptCompacted,
					Logger:          spokeLogger,
				}
				bundleExporter.SetAttestedDeleter(attested)
				attestedCtx, attestedCancel := context.WithCancel(context.Background())
				var attestedWG sync.WaitGroup
				shutdownCoordinator.RegisterHook("edgesync-attested-delete", func(context.Context) error {
					attestedCancel()
					attestedWG.Wait() // an in-flight run finishes before the ledger closes
					return nil
				}, shutdown.PriorityBuffer)
				attestedWG.Add(1)
				go func() {
					defer attestedWG.Done()
					ticker := time.NewTicker(15 * time.Minute)
					defer ticker.Stop()
					for {
						select {
						case <-attestedCtx.Done():
							return
						case <-ticker.C:
							if n, err := attested.Run(attestedCtx); err != nil && attestedCtx.Err() == nil {
								spokeLogger.Warn().Err(err).Msg("delete_after_sync: deleting attested files stopped; the next run retries")
							} else if n > 0 {
								spokeLogger.Info().Int("deleted", n).Msg("delete_after_sync: deleted local copies an acknowledgment attested as held")
							}
						}
					}
				}()
			}
		}

		// The relay (#1685) exports through the same exporter as a drive, so
		// its acks run delete_after_sync through the same AttestedDeleter.
		var spokeRelay *edgesync.RelaySpoke
		if cfg.EdgeSync.Spoke.Relay.Enabled {
			spokeRelay = startSpokeRelay(cfg, bundleExporter, licenseClient, clusterCoordinator, shutdownCoordinator, spokeLogger)
		}

		spokeHandler, err := api.NewEdgeSyncSpokeHandler(syncAgent, bundleExporter, authManager, spokeLogger)
		if err != nil {
			log.Fatal().Err(err).Msg("Failed to create the edge sync spoke handler; refusing to start")
		}
		spokeHandler.SetRelay(spokeRelay)
		spokeHandler.SetTimeouts(cfg.EdgeSync.Spoke.SyncTimeout, cfg.EdgeSync.Spoke.Bundle.Timeout)
		spokeHandler.RegisterRoutes(server.GetApp())

		// Automatic spoke sync is the paid scheduling phase of edge sync. The
		// existing enabled flag is the operator's explicit opt-in to moving
		// data off this node; without a valid paid license, the manual
		// endpoint remains available as before.
		if syncAgent != nil {
			if licenseClient != nil && licenseClient.CanUseEdgeSyncScheduler() {
				var writerGate edgesync.WriterGate
				if clusterCoordinator != nil {
					writerGate = newWriterClusterGate(clusterCoordinator)
				}
				syncScheduler, err := edgesync.NewScheduler(edgesync.SchedulerConfig{
					Agent:         syncAgent,
					LicenseClient: licenseClient,
					SyncInterval:  cfg.EdgeSync.Spoke.SyncInterval,
					RetryInterval: cfg.EdgeSync.Spoke.SyncRetryInterval,
					Enabled:       true,
					ClusterGate:   writerGate,
					Metrics:       metrics.Get(),
					Logger:        spokeLogger,
				})
				if err != nil {
					log.Fatal().Err(err).Msg("Failed to configure the edge sync scheduler; refusing to start")
				}
				if err := syncScheduler.Start(); err != nil {
					log.Fatal().Err(err).Msg("Failed to start the edge sync scheduler; refusing to start")
				}
				shutdownCoordinator.RegisterHook("edgesync-scheduler", func(context.Context) error {
					syncScheduler.Stop()
					return nil
				}, shutdown.PriorityScheduler)
				automaticSync = syncScheduler.IsRunning()
				if automaticSync {
					metrics.Get().EnableEdgeSyncSpokeScheduler()
					spokeLogger.Info().
						Dur("sync_interval", cfg.EdgeSync.Spoke.SyncInterval).
						Dur("retry_interval", cfg.EdgeSync.Spoke.SyncRetryInterval).
						Msg("Paid edge sync scheduler enabled")
				}
			} else {
				spokeLogger.Info().Msg("Automatic edge sync requires a valid paid license; manual sync remains available")
			}
		}

		// Reports what is actually enabled: an air-gap-only spoke has no hub
		// URL and no /run endpoint, so claiming both would send an operator
		// looking for a route that returns 503.
		evt := spokeLogger.Info().
			Str("spoke_id", cfg.EdgeSync.Spoke.SpokeID).
			Bool("network_sync", syncAgent != nil).
			Bool("bundle_export", cfg.EdgeSync.Spoke.Bundle.Enabled).
			Bool("relay", spokeRelay != nil)
		if syncAgent != nil {
			evt = evt.Str("hub_url", cfg.EdgeSync.Spoke.HubURL)
		}
		switch {
		case syncAgent != nil && cfg.EdgeSync.Spoke.Bundle.Enabled:
			if automaticSync {
				evt.Msg("Edge sync spoke enabled; scheduled and manual network sync are available, /export writes an air-gap bundle")
			} else {
				evt.Msg("Edge sync spoke enabled; trigger network sync with POST /api/v1/spoke-sync/run, /export writes an air-gap bundle")
			}
		case syncAgent != nil:
			if automaticSync {
				evt.Msg("Edge sync spoke enabled; scheduled sync is active and POST /api/v1/spoke-sync/run triggers a manual pass")
			} else {
				evt.Msg("Edge sync spoke enabled; trigger a pass with POST /api/v1/spoke-sync/run")
			}
		case cfg.EdgeSync.Spoke.Bundle.Enabled:
			evt.Msg("Edge sync air-gap export enabled; write a bundle with POST /api/v1/spoke-sync/export")
		default:
			// Relay only: startSpokeRelay already named its route.
			evt.Msg("Edge sync spoke enabled on the relay transport only")
		}

		// Periodic ledger maintenance: prune of terminal rows (synced,
		// skipped) when retention is enabled, plus the compacted-output row
		// sweep (issue #610) whenever the compaction gate is active — the
		// sweep must run even at ledger_retention_days=0, because those rows
		// are exempt from the prune and this is their only reclamation path.
		// Twice daily, plus once shortly after startup so a long-stopped
		// spoke catches up.
		retentionDays := cfg.EdgeSync.Spoke.LedgerRetentionDays
		// The sweep runs whenever the spoke does, not only while the gate is
		// active: compacted-output rows can persist from a PREVIOUSLY active
		// gate (compaction or defer since turned off), are exempt from the
		// prune, and this is their only reclamation path. With zero rows it
		// is a no-op SELECT twice a day.
		const sweepOutputs = true
		if retentionDays > 0 || sweepOutputs {
			pruneCtx, pruneCancel := context.WithCancel(context.Background())
			shutdownCoordinator.RegisterHook("edgesync-ledger-prune", func(ctx context.Context) error {
				pruneCancel()
				return nil
			}, shutdown.PriorityBuffer)
			go func() {
				pruneLogger := logger.Get("edgesync")
				runPrune := func() {
					if retentionDays > 0 {
						synced, err := spokeLedger.PruneSynced(pruneCtx, retentionDays)
						if err != nil {
							pruneLogger.Warn().Err(err).Msg("Edge sync ledger prune (synced) failed")
						}
						skipped, err := spokeLedger.PruneSkipped(pruneCtx, retentionDays)
						if err != nil {
							pruneLogger.Warn().Err(err).Msg("Edge sync ledger prune (skipped) failed")
						}
						if synced+skipped > 0 {
							pruneLogger.Info().
								Int64("synced_rows", synced).
								Int64("skipped_rows", skipped).
								Msg("Pruned terminal edge sync ledger rows")
						}
					}
					if sweepOutputs {
						swept, err := spokeLedger.SweepSkippedRows(pruneCtx,
							cfg.EdgeSync.Spoke.HubID, storageBackend.Exists)
						if err != nil {
							pruneLogger.Warn().Err(err).Msg("Edge sync skipped-row sweep failed")
						} else if swept > 0 {
							pruneLogger.Info().Int64("rows", swept).
								Msg("Swept file-backed skipped ledger rows whose file is gone")
						}
					}
				}
				// Deferred first run: not at startup itself, where a large
				// backlogged DELETE would compete with WAL recovery and
				// ingest warm-up for the shared SQLite handle.
				select {
				case <-pruneCtx.Done():
					return
				case <-time.After(5 * time.Minute):
					runPrune()
				}
				ticker := time.NewTicker(12 * time.Hour)
				defer ticker.Stop()
				for {
					select {
					case <-pruneCtx.Done():
						return
					case <-ticker.C:
						runPrune()
					}
				}
			}()
		}
	}

	// Register TLE handler (streaming TLE ingestion)
	tleHandler := api.NewTLEHandler(arrowBuffer, logger.Get("tle"))
	tleHandler.SetMaxPayloadSize(server.GetMaxPayloadSize()) // bounds a decoded body (#2030)
	if authManager != nil && rbacManager != nil {
		tleHandler.SetAuthAndRBAC(authManager, rbacManager)
	}
	tleHandler.RegisterRoutes(server.GetApp())

	// Register Import handler (CSV, Parquet, Line Protocol, TLE bulk import).
	// All formats parse in-process and ingest through the ArrowBuffer pipeline;
	// no import path issues DuckDB queries against the uploaded file, so the
	// handler no longer needs the sandbox-allowlisted upload directory.
	// (dbConfig.UploadDir is still allowlisted for delete.go's S3 COPY ... TO
	// staging — see NewDeleteHandler below.)
	importHandler := api.NewImportHandler(logger.Get("import"))
	importHandler.SetArrowBuffer(arrowBuffer)
	importHandler.SetClusterMode(cfg.Cluster.Enabled)
	// Import write slots (#1429): set before the import routes serve, after
	// the licence pinned GOMAXPROCS (the auto value reads it).
	// ingest.max_import_size (#2030), and server.max_payload_size as the
	// bound on what a gzipped TLE import decodes to.
	api.ConfigureImportSize(cfg.Ingest.MaxImportSize)
	importHandler.SetMaxPayloadSize(server.GetMaxPayloadSize())
	importSlots := api.ConfigureImports(cfg.Ingest.ImportWriteConcurrency,
		time.Duration(cfg.Ingest.ImportQueueTimeoutMS)*time.Millisecond, arrowBuffer)
	log.Info().
		Int("import_write_concurrency", importSlots).
		Bool("auto", cfg.Ingest.ImportWriteConcurrency == 0).
		Int("import_queue_timeout_ms", cfg.Ingest.ImportQueueTimeoutMS).
		Int64("max_import_size", cfg.Ingest.MaxImportSize).
		Msg("Bulk import write slots configured")
	if authManager != nil && rbacManager != nil {
		importHandler.SetAuthAndRBAC(authManager, rbacManager)
	}
	importHandler.RegisterRoutes(server.GetApp())

	// Register Query handler with dedicated query timeout and slow query logging
	queryHandler := api.NewQueryHandler(db, storageBackend, logger.Get("query"), cfg.Query.Timeout, cfg.Query.SlowQueryThresholdMs)
	// Reads run on the server's query lifetime, which the HTTP drain cancels
	// once its grace is over, so a long query cannot hold the shutdown (#1644).
	queryHandler.SetLifetime(server.QueryLifetime())
	// A file an ingest flush writes outside the current hour (late data, a
	// future stamp) makes the query caches drop what they hold for its
	// measurement; before, queries kept leaving that hour out until the
	// cached lists expired (#1757). Set here, with flush workers already
	// running: the setter is atomic, and a file flushed before this line has
	// nothing cached to drop, because the caches belong to the handler
	// created just above.
	arrowBuffer.AddOnFilePublished(queryHandler.FilePublished)
	queryHandler.SetCancelOnClientDisconnect(cfg.Query.CancelOnClientDisconnect)
	// x-arc-freshness (#1760): the handler refuses the header unless
	// freshFlushEnabled, the predicate the buffer's tracking was enabled on.
	queryHandler.SetFreshFlush(freshFlushConfig(cfg), arrowBuffer)
	if authManager != nil && rbacManager != nil {
		queryHandler.SetAuthAndRBAC(authManager, rbacManager)
	}
	queryHandler.SetFieldSchema(fieldSchemaRegistry)
	if cfg.Query.EmptyRangeAnchorScan {
		if cfg.Query.StableSchema {
			queryHandler.SetEmptyRangeAnchorScan(true)
			log.Info().Msg("Empty-range anchor scan enabled (query.empty_range_anchor_scan, experimental)")
		} else {
			log.Warn().Msg("query.empty_range_anchor_scan ignored: it requires query.stable_schema")
		}
	}
	if cfg.Query.FileTimePruning {
		queryHandler.SetFileTimePruning(true, time.Duration(cfg.Query.FileTimePruningMarginSeconds)*time.Second)
	} else {
		log.Info().Msg("File-level time pruning disabled (query.file_time_pruning = false)")
	}
	// Reads count each compaction's rows once while its output and inputs are
	// both readable: this node's own legacy jobs (seeded from surviving
	// manifests before any query is served), and in a cluster the staged jobs
	// and this node's pending local deletes, on every node whether or not it
	// compacts.
	var compactionJobs, clusterOpen api.OpenCompactions
	if compactionManager != nil {
		syncCtx, syncCancel := context.WithTimeout(context.Background(), 30*time.Second)
		openJobsComplete := compactionManager.SyncOpenJobs(syncCtx)
		syncCancel()
		compactionJobs = compactionManager.OpenJobs
		if cfg.Query.EnableS3Cache {
			// A listing cached before a job's output appeared would lack it
			// while its inputs are already left out of reads.
			compactionManager.OpenJobs.SetOnOutputSeen(db.ClearHTTPCache)
		}
		if !openJobsComplete {
			// Manifests SyncOpenJobs could not read are retried until read
			// (#2043). The hook cancels the retries and waits for the one in
			// flight: hooks run before every component, so storage is still
			// open while it finishes.
			resolveCtx, resolveCancel := context.WithCancel(context.Background())
			resolveDone := make(chan struct{})
			go func() {
				defer close(resolveDone)
				compactionManager.ResolveOpenJobs(resolveCtx)
			}()
			shutdownCoordinator.RegisterHook("compaction-open-jobs-resolver", func(ctx context.Context) error {
				resolveCancel()
				select {
				case <-resolveDone:
				case <-ctx.Done():
				}
				return nil
			}, shutdown.PriorityCompaction)
		}
	}
	if clusterCoordinator != nil {
		clusterOpen = clusterOpenCompactions{clusterCoordinator}
		if cfg.Query.EnableS3Cache {
			clusterCoordinator.SetOnObjectOutputSeen(db.ClearHTTPCache)
		}
	}
	// Standalone: a file a row DELETE replaced is left out of reads while it
	// is still in storage next to its replacement (seeded from the DELETE
	// journal before any query is served).
	var retiredReads *api.RetiredReads
	var retiredOpen api.OpenCompactions
	if clusterCoordinator == nil {
		retiredReads = api.NewRetiredReads(storageBackend)
		seedCtx, seedCancel := context.WithTimeout(context.Background(), 30*time.Second)
		if err := retiredReads.Seed(seedCtx); err != nil {
			log.Warn().Err(err).Msg("Could not read the DELETE journal at start; files it names are read until removed")
		}
		seedCancel()
		if cfg.Query.EnableS3Cache {
			retiredReads.SetOnSeen(db.ClearHTTPCache)
		}
		retiredOpen = retiredReads
	}
	// What every source other than a re-home job leaves out of reads: a job
	// checks its file against it before it starts (#1825).
	otherExclusions := api.CombineOpenCompactions(compactionJobs, clusterOpen, retiredOpen)
	// Re-home on the cluster (#1825 slice 4b): the cluster record is the
	// fourth source of exclusions, and of ownership from here on.
	rehomeClusterOn := rehomeSharedCluster && clusterCoordinator != nil
	rehomeLocalOn := rehomeLocalCluster && clusterCoordinator != nil
	rehomeClusterInScope := rehomeCfgInScope && clusterCoordinator != nil &&
		(!cfg.Iceberg.Enabled || clusterCoordinator.HasCompactorFailover())
	var rehomeClusterOpen api.OpenCompactions
	if rehomeClusterOn || rehomeLocalOn {
		if rehomeLocalOn {
			// Each node's own job records (rehomeRegistry) say what its
			// reads leave out; the cluster's record answers ownership.
			clusterCoordinator.SetRehomeLocalExclusions()
		}
		if src := clusterCoordinator.RehomeSource(); src != nil {
			rehomeClusterSrc.Store(src)
			rehomeClusterOpen = src
		}
	}
	openCompactions := api.CombineOpenCompactions(compactionJobs, clusterOpen, retiredOpen, rehomeRegistry, rehomeClusterOpen)
	queryHandler.SetOpenCompactions(openCompactions)
	if clusterCoordinator != nil {
		// Files this node gains from other nodes (pulled, or registered on a
		// shared store) reach its query caches as its own flushes do (#1763).
		clusterCoordinator.SetFilePublished(queryHandler.FilePublished)
	}
	queryHandler.RegisterRoutes(server.GetApp())
	// Start the handler's background workers (currently the partition
	// pruner cache janitor — sweeps expired globCache / partitionCache
	// entries so they don't accumulate over the process lifetime).
	// Matches the WAL maintenance pattern at line 730: ad-hoc cancel
	// context registered with the shutdown coordinator. Runs in the
	// HTTPServer priority band (the earliest tier) because the janitor
	// has nothing to flush — it just owns a ticker and an in-memory
	// map. Stopping it early frees the goroutine without blocking any
	// downstream shutdown hook.
	queryWorkersCtx, queryWorkersCancel := context.WithCancel(context.Background())
	shutdownCoordinator.RegisterHook("query-handler-workers", func(_ context.Context) error {
		queryWorkersCancel()
		return nil
	}, shutdown.PriorityHTTPServer)
	queryHandler.StartBackgroundWorkers(queryWorkersCtx)

	// Wire up cluster router to handlers for request forwarding
	// This enables reader nodes to forward writes to writers, and
	// compactor nodes to forward queries to readers/writers
	if clusterCoordinator != nil {
		router := clusterCoordinator.GetRouter()
		if router != nil {
			msgpackHandler.SetRouter(router)
			lineProtocolHandler.SetRouter(router)
			importHandler.SetRouter(router)
			tleHandler.SetRouter(router)
			queryHandler.SetRouter(router)
			// Forwards run on the router's own context, not their request's
			// (#1629); it ends where fasthttp ends request contexts: when the
			// HTTP server starts shutting down.
			server.OnShutdownStart(router.StopForwards)
			log.Info().Msg("Cluster router wired to API handlers for request forwarding")
		}

		// Wire the catch-up gate (#392). When cfg.Cluster.QueryGateOnCatchup is
		// true, user-facing read endpoints will 503 until the catch-up walker's
		// batch has fully settled. The flag is off by default; the SetCluster
		// call is always made so the handler has a coordinator reference for
		// any future cluster-aware behavior even when the gate is off.
		//
		// Validate the gate × catch-up-walker combination at startup. If the
		// walker is disabled (replication_catchup_enabled=false, the emergency
		// off-switch for pathologically large manifests), the gate has nothing
		// to wait for and would 503 forever. Auto-disable the gate with a WARN
		// rather than panicking — the operator's intent is clear: they don't
		// want catch-up bootstrapping, so they implicitly don't want a gate
		// that depends on it.
		gateEnabled := cfg.Cluster.QueryGateOnCatchup
		if gateEnabled && !cfg.Cluster.ReplicationCatchUpEnabled {
			log.Warn().Msg("cluster.query_gate_on_catchup=true requires cluster.replication_catchup_enabled=true; the catch-up walker is disabled, so the gate would never clear. Auto-disabling the gate.")
			gateEnabled = false
		}
		queryHandler.SetCluster(clusterCoordinator, gateEnabled)
		// Without replication (always the case on a shared object store,
		// #1605) there is no catch-up batch and the gate never closes.
		if gateEnabled && cfg.Cluster.ReplicationEnabled {
			log.Info().Msg("Query catch-up gate enabled — read endpoints will return 503 until the startup catch-up batch settles")
		}

		// Wire the post-compaction cache-invalidate endpoint, conditionally.
		// The endpoint is registered ONLY when cluster.shared_secret is set —
		// the only legitimate sender is a cluster peer doing post-compaction
		// fan-out (see SetOnCompactionComplete below), which by definition
		// needs the secret to compute the MAC. Without the secret there is no
		// caller, so we don't register the route at all (Fiber returns 404).
		// This eliminates a runtime check on every request and makes the
		// "not configured" state impossible to confuse with a misauth.
		// Tolerance matches the project default for HMAC freshness windows.
		if cfg.Cluster.SharedSecret != "" {
			localNode := clusterCoordinator.GetRegistry().Local()
			if localNode == nil {
				log.Fatal().Msg("cluster.shared_secret is configured but local node missing from registry — coordinator wiring is broken")
			}
			cacheInvalidateHandler := api.NewCacheInvalidateHandler(
				cfg.Cluster.SharedSecret,
				cfg.Cluster.ClusterName,
				localNode.ID,
				security.NewNonceCache(cacheInvalidateHMACTolerance),
				cacheInvalidateHMACTolerance,
				func() {
					db.ClearHTTPCache()
					queryHandler.InvalidateCaches()
				},
				log.With().Str("component", "cache-invalidate").Logger(),
			)
			cacheInvalidateHandler.Register(server.GetApp())
		}
	}

	// Initialize Query Governance (Enterprise feature - requires valid license)
	governanceInCluster := false
	// The cluster's policies need its state: a coordinator without Raft
	// (no cluster.raft_data_dir) keeps governance per node, as before.
	governanceViewSource, governanceClustered := governance.ClusterViewSource(nil), false
	if clusterCoordinator != nil {
		governanceViewSource, governanceClustered = clusterCoordinator.GovernanceViewSource()
	}
	if cfg.Governance.Enabled {
		if licenseClient == nil {
			log.Warn().Msg("Query governance requires enterprise license - feature disabled")
		} else if !licenseClient.CanUseQueryGovernance() {
			log.Warn().Msg("License does not include query_governance feature - feature disabled")
		} else {
			// Share the auth manager's SQLite handle when there is one.
			// Governance and auth are enabled independently (this block is
			// gated on the license, not on cfg.Auth.Enabled), so authManager
			// may be nil — sharedSQLiteHandle falls back to a dedicated handle
			// we own.
			governanceDBPath := cfg.Auth.DBPath
			if governanceDBPath == "" {
				governanceDBPath = "./data/arc.db"
			}
			governanceDB, governanceOwnsDB, err := sharedSQLiteHandle(authManager, governanceDBPath)
			if err != nil {
				log.Error().Err(err).Msg("Failed to open governance database - feature disabled")
			} else {
				governanceManager, err := governance.NewManager(&governance.ManagerConfig{
					DB:     governanceDB,
					Config: &cfg.Governance,
					Logger: logger.Get("governance"),
					// In a cluster the policies become cluster-wide once
					// adopted (#1627); a table the cluster marked as its
					// backup copy is never loaded again.
					Cluster: governanceClustered,
				})
				if err != nil {
					log.Error().Err(err).Msg("Failed to create governance manager - feature disabled")
					if governanceOwnsDB {
						governanceDB.Close()
					}
				} else {
					if governanceClustered {
						// Before the query handler gets it: from here on it
						// reads the cluster's policies once they are adopted.
						clusterCoordinator.UseGovernance(governanceManager)
						governanceInCluster = true
					}
					governanceManager.Start()
					shutdownCoordinator.RegisterHook("governance", func(ctx context.Context) error {
						stopErr := governanceManager.Stop()
						// governance.Manager never closes its DB — it may be
						// borrowed. Close it here only when this block opened it.
						if governanceOwnsDB {
							if closeErr := governanceDB.Close(); closeErr != nil && stopErr == nil {
								stopErr = closeErr
							}
						}
						return stopErr
					}, shutdown.PriorityCompaction)

					// Wire governance to query handler
					queryHandler.SetGovernance(governanceManager, licenseClient)

					// Register governance API handler
					governanceHandler := api.NewGovernanceHandler(governanceManager, authManager, licenseClient, logger.Get("governance-api"))
					governanceHandler.RegisterRoutes(server.GetApp())

					// #2028: the API refuses a new policy on the platform
					// token, but one already on its ID (a row adopted by
					// name, a restored database) still throttles the host's
					// queries. Said once at start; deleting it stays allowed.
					if authManager != nil && authManager.PlatformTokenConfigured() {
						pid := authManager.PlatformTokenID()
						if p, perr := governanceManager.GetPolicy(context.Background(), pid); perr == nil && p != nil {
							log.Warn().Int64("token_id", pid).
								Msgf("A query governance policy applies to the platform token (auth.platform_token) and limits its queries; delete it with DELETE /api/v1/governance/policies/%d if that is not intended", pid)
						}
					}

					log.Info().
						Bool("enabled", true).
						Int("default_rate_limit_per_min", cfg.Governance.DefaultRateLimitPerMin).
						Int("default_rate_limit_per_hour", cfg.Governance.DefaultRateLimitPerHour).
						Int("default_max_queries_per_hour", cfg.Governance.DefaultMaxQueriesPerHour).
						Int("default_max_queries_per_day", cfg.Governance.DefaultMaxQueriesPerDay).
						Int("default_max_rows_per_query", cfg.Governance.DefaultMaxRowsPerQuery).
						Msg("Query governance enabled")
				}
			}
		}
	}

	if governanceClustered && !governanceInCluster {
		// Governance does not run here (disabled, unlicensed or failed), but
		// this node's database may hold the policies of when it did: they
		// count in the cluster's adoption, and the node must answer it. Once
		// adopted, its table is kept equal to the cluster's like every other
		// node's, so turning governance on here later never enforces a
		// policy the cluster dropped.
		governanceDBPath := cfg.Auth.DBPath
		if governanceDBPath == "" {
			governanceDBPath = "./data/arc.db"
		}
		clusterCoordinator.SetLocalPolicyLister(clusterraft.PolicyKindGovernance, api.GovernanceTableLister(authManager, governanceDBPath))
		clusterCoordinator.RunPolicyMirror(clusterraft.PolicyKindGovernance, api.GovernanceTableMirror(authManager, governanceDBPath, governanceViewSource, logger.Get("governance")))
	}

	// Initialize Query Management (Enterprise feature - requires valid license)
	if cfg.QueryManagement.Enabled {
		if licenseClient == nil {
			log.Warn().Msg("Query management requires enterprise license - feature disabled")
		} else if !licenseClient.CanUseQueryManagement() {
			log.Warn().Msg("License does not include query_management feature - feature disabled")
		} else {
			qmRegistry := queryregistry.NewRegistry(&queryregistry.RegistryConfig{
				HistorySize: cfg.QueryManagement.HistorySize,
			}, logger.Get("query-registry"))

			// Wire registry to query handler
			queryHandler.SetQueryRegistry(qmRegistry)

			// Register query management API handler
			qmHandler := api.NewQueryManagementHandler(qmRegistry, authManager, licenseClient, logger.Get("query-mgmt-api"))
			qmHandler.RegisterRoutes(server.GetApp())

			log.Info().
				Bool("enabled", true).
				Int("history_size", cfg.QueryManagement.HistorySize).
				Msg("Query management enabled")
		}
	}

	// Query cache invalidation, after compaction, retention or DELETE removed files.
	// After compaction deletes old parquet files, DuckDB's cache_httpfs still holds
	// cached glob results (directory listings) pointing to deleted files, causing 404s.
	// This callback clears all relevant caches in the parent process after each
	// successful compaction job. See: https://github.com/Basekick-Labs/arc/issues/204
	// Logged exactly once per process when cluster mode is up but
	// cluster.shared_secret is empty — the per-compaction Warn would
	// otherwise spam the log every compaction (hourly + daily).
	var fanOutSkipLogOnce sync.Once

	// Build a single shared *http.Client for the cache-invalidate
	// fan-out so connection pooling actually reuses sockets across
	// compactions. Only constructed when cluster mode is on —
	// compaction itself works in OSS/standalone, but the fan-out
	// path is cluster-only (the per-call `if clusterCoordinator
	// != nil` guard inside the callback is what actually decides
	// whether to send). We reuse the coordinator's already-loaded
	// *tls.Config rather than re-reading cert/key/CA from disk;
	// when cluster.tls_enabled is false the getter returns nil
	// and the transport falls back to plaintext (or system roots
	// if the URL is https://). No Client.Timeout: the per-request
	// context.WithTimeout in invalidatePeerQueryCaches is the policy bound; an extra
	// Client.Timeout would be redundant dead config.
	var clusterHTTPClient *http.Client
	var clusterScheme string
	if clusterCoordinator != nil {
		clusterHTTPClient = &http.Client{
			Transport: security.NewClusterHTTPTransport(clusterCoordinator.ClusterTLSConfig()),
		}
		clusterScheme = security.SchemeForServer(cfg.Server.TLSEnabled)
		log.Info().
			Str("scheme", clusterScheme).
			Bool("cluster_tls", cfg.Cluster.TLSEnabled).
			Msg("Cache-invalidate fan-out transport initialised")
	}

	invalidateQueryCaches := func() {
		// Local invalidation
		db.ClearHTTPCache()
		queryHandler.InvalidateCaches()

		// Distributed invalidation (enterprise clustering)
		// Notify all query-capable nodes to clear their caches too
		if clusterCoordinator != nil {
			registry := clusterCoordinator.GetRegistry()
			localNode := registry.Local()
			if localNode == nil {
				return
			}

			// Skip the HTTP fan-out entirely when no cluster shared
			// secret is configured. The receiving end refuses every
			// request in that state (see handleCacheInvalidate), so
			// sending would be a waste. Wrapped in sync.Once so the
			// operator sees the explanation exactly once at first
			// invalidation, not on every subsequent run.
			if cfg.Cluster.SharedSecret == "" {
				fanOutSkipLogOnce.Do(func() {
					log.Warn().Msg("cluster cache invalidation skipped: cluster.shared_secret is not configured; each node's local in-process invalidation already ran. Set cluster.shared_secret to enable fan-out.")
				})
				return
			}

			targets := registry.GetReaders()
			targets = append(targets, registry.GetWriters()...)

			for _, node := range targets {
				if node.ID == localNode.ID {
					continue
				}
				go invalidatePeerQueryCaches(clusterHTTPClient, clusterScheme, node,
					cfg.Cluster.SharedSecret, localNode.ID, cfg.Cluster.ClusterName, log.Logger)
			}
		}
	}
	spokeDeleteInvalidate.Store(&invalidateQueryCaches)

	// Re-homing a misfiled file (#1825): the dry run. Its own routes, not
	// compaction's: it reads storage and needs no compaction manager, so it
	// works with compaction off. Admin only when auth is on.
	// rehomeBackupRunning is set once the backup manager exists, further down.
	var rehomeBackupRunning atomic.Pointer[func() bool]
	rehomeHandler := api.NewRehomeHandler(storageBackend, authManager, dbConfig.UploadDir, logger.Get("rehome"))
	rehomeHandler.RegisterRoutes(server.GetApp())
	// Before storage closes: a running job reads from it.
	shutdownCoordinator.RegisterHook("rehome-jobs", rehomeHandler.Shutdown, shutdown.PriorityCompaction)

	// Register Compaction handler (if compaction is enabled)
	if compactionManager != nil {
		// compactionAPIGate wraps the same gate value the schedulers consult,
		// so the manual trigger and the scheduled cycles can never disagree
		// about whether this node may compact (#1152). nil outside cluster
		// mode, and deliberately a nil INTERFACE rather than a typed nil.
		compactionHandler := api.NewCompactionHandler(compactionManager, hourlyScheduler, dailyScheduler, authManager, compactionAPIGate, logger.Get("compaction"))
		compactionHandler.RegisterRoutes(server.GetApp())

		compactionManager.SetOnCompactionComplete(invalidateQueryCaches)
	}

	// Register Delete handler
	// DELETE on S3-backed deployments stages the rewritten parquet locally
	// before uploading; the temp file MUST land inside the DuckDB sandbox's
	// allowed_directories. Reuse the same dir as the import handler — it's
	// already allowlisted and lifecycle-managed (the file is unlinked after
	// upload). Cross-handler reuse is fine because the filenames are unique
	// via os.CreateTemp.
	deleteHandler := api.NewDeleteHandler(db, storageBackend, &cfg.Delete, authManager, dbConfig.UploadDir, logger.Get("delete"))
	deleteHandler.SetOnFilesRemoved(invalidateQueryCaches)
	deleteHandler.SetOnPathsChanged(notifyIcebergPaths)
	if hubRowDeleteMarker != nil {
		// #1666: a rewrite keeps the surviving rows (compacted); a file whose
		// rows all match is removed. Both nil off a hub.
		deleteHandler.SetReceiptMarkers(hubRowDeleteMarker, hubNoHolderMarker)
	}
	if registrationOutbox != nil {
		// A rewrite of a file still pending registration is announced in its
		// place (#1210).
		deleteHandler.SetPendingRegistrations(registrationOutbox)
	}
	// A DELETE flushes the rows acknowledged before it first, so it sees them
	// in files (#1207 d1).
	deleteHandler.SetFlusher(deleteFlusher(arrowBuffer, walWriter))
	deleteHandler.SetFieldSchema(fieldSchemaRegistry)
	deleteHandler.RegisterRoutes(server.GetApp())
	if clusterCoordinator != nil {
		deleteHandler.SetCoordinator(clusterCoordinator)
		// DELETE records are applied to pending files with the DELETE's own
		// rewrite (#1207 d1).
		clusterCoordinator.SetDeleteRewriter(deleteHandler.RewriteForRecords)
	} else {
		deleteHandler.SetRetiredReads(retiredReads)
	}
	// Settle the DELETE journal (files a DELETE replaced and could not
	// remove, rewrites whose manifest change had an unknown outcome) at start
	// and every minute, whether or not DELETE is enabled now. On a shared
	// object store only the primary writer acts, decided at every tick.
	retiredCtx, retiredCancel := context.WithCancel(context.Background())
	shutdownCoordinator.RegisterHook("delete-retired-drainer", func(_ context.Context) error {
		retiredCancel()
		return nil
	}, shutdown.PriorityHTTPServer)
	// Re-home (#1825): DELETE leaves a job's files alone, and the swap is
	// wired and the jobs a stopped process left are taken up, here: after
	// the query and DELETE handlers exist, before the drainer below and
	// before the readers start (continuous queries, retention, the Iceberg
	// export, the HTTP and Flight SQL servers). The compaction schedulers
	// are already started; they are kept off a job's files by the registry,
	// seeded above, not by this order. A job found part way has its file
	// removed without waiting for reads, because none from before the stop
	// is alive.
	deleteHandler.SetRehomeOwns(rehomeOwns)
	rehomeHandler.SetSwap(&api.RehomeSwap{
		LocalCluster: rehomeLocalOn,
		Registry:     rehomeRegistry,
		Reads:        queryHandler.Reads(),
		// The export itself is bound once its scheduler exists (SetExport,
		// below); from the configuration alone a job found at start knows
		// to wait for it.
		ExportExpected: cfg.Iceberg.Enabled,
		// Tiered storage is built further down too (SetTiering), and may
		// turn out not to run (no licence).
		TieringExpected: cfg.TieredStorage.Enabled,
		ColdConfigured:  cfg.TieredStorage.Enabled && cfg.TieredStorage.Cold.Enabled,
		// The names the query engine reports for files in cold storage, read
		// the way a query reads them: a job on a cold file leaves it out of
		// reads by that name, and checks first that it is the name Arc
		// builds. This connection has the cold store's credentials.
		ColdFileNames: api.ColdFileNamesFromEngine(db.DB()),
		Refusal: func() string {
			switch {
			case cfg.Cluster.Enabled && !rehomeClusterInScope:
				return "moving a file's rows on a cluster needs a shared object store (S3, Azure or GCS) as primary storage or local storage with cluster.replication_enabled, and edge sync off; with the Iceberg export on, it also needs compactor failover (cluster.failover_enabled, with a licence that includes it), in this version"
			case cfg.EdgeSync.Enabled || cfg.EdgeSync.Import.Active() || cfg.EdgeSync.Spoke.Active():
				return "moving a file's rows is not available with edge sync in this version"
			}
			return ""
		},
		RewriteLock: deleteHandler.WithRewriteLock,
		OtherExclusions: func(ctx context.Context, prefix string) ([]string, error) {
			if otherExclusions == nil {
				return nil, nil
			}
			if strict, ok := otherExclusions.(api.StrictExcluder); ok {
				return strict.ExcludedForStrict(ctx, prefix)
			}
			return otherExclusions.ExcludedFor(ctx, prefix), nil
		},
		CompactionOpen: func(prefix string) bool {
			return compactionManager != nil && compactionManager.OpenJobs.Open(prefix)
		},
		BackupRunning: func() bool {
			running := rehomeBackupRunning.Load()
			return running != nil && (*running)()
		},
		FilePublished:    queryHandler.FilePublished,
		InvalidateCaches: invalidateQueryCaches,
		InvalidateLocalCaches: func() {
			db.ClearHTTPCache()
			queryHandler.InvalidateCaches()
		},
		ClearMisfiled: func(path string) {
			if compactionManager != nil {
				compactionManager.ClearMisfiled("", path)
			}
		},
	})
	if rehomeLocalOn {
		// Before Recover: on a cluster node, staged directories are this
		// node's part of cluster jobs, settled by SweepLocal once synced, and
		// a job journaled before it was one is undone. Every member, in
		// scope or not: a node out of scope still does its part of a job
		// in flight (#1859).
		rehomeHandler.SetCluster(clusterCoordinator, clusterCoordinator.ReadReady)
	}
	if err := rehomeHandler.Recover(context.Background()); err != nil {
		log.Fatal().Err(err).Msg("Could not take up the re-home jobs found at start")
	}
	if rehomeLocalOn {
		// Every node's part of a job on its own disk (#1860); the puller
		// records a job here before an output of it lands.
		clusterCoordinator.SetRehomeParticipant(rehomeHandler.ParticipateLocal)
		clusterCoordinator.SetRehomeLocalRecorder(rehomeHandler.RecordLocal)
	}
	if rehomeClusterOn {
		// Every node's part of a job's states, and what the read lease does
		// to reads and caches: losing it stops the reads in flight and those
		// that have not bound yet; retaking it drops the caches first.
		clusterCoordinator.SetRehomeParticipant(rehomeHandler.ParticipateCluster)
		stopReads := func() { queryHandler.StopReads("this node lost its cluster read lease") }
		resumeReads := func() {
			db.ClearHTTPCache()
			queryHandler.InvalidateCaches()
			queryHandler.ResumeReads()
		}
		rehomeLeaseLost.Store(&stopReads)
		rehomeLeaseSynced.Store(&resumeReads)
		// Staged compaction's read fences (#1852): this node's part of a
		// fence (drop the caches a phase needs, wait for the reads from
		// before, drop again), and the pruner's caches bumped the first
		// time a read here sees a job switched to its output.
		dropFor := func(outputs []clusterraft.FileEntry) {
			if len(outputs) == 0 {
				return
			}
			measurements := map[[2]string]bool{}
			for _, o := range outputs {
				queryHandler.FilePublished(o.Database, o.Measurement, o.PartitionTime)
				measurements[[2]string{o.Database, o.Measurement}] = true
			}
			for m := range measurements {
				// An hour that is never the current one moves the
				// measurement's stamp, as re-home does.
				queryHandler.FilePublished(m[0], m[1], time.Unix(0, 0).UTC())
			}
			db.ClearHTTPCache()
			queryHandler.InvalidateCaches()
		}
		clusterCoordinator.SetReadFenceFunc(func(ctx context.Context, outputs []clusterraft.FileEntry) error {
			dropFor(outputs)
			reads := queryHandler.Reads()
			if err := reads.Wait(ctx, reads.Flip()); err != nil {
				return err
			}
			if n := reads.Hung(); n > 0 {
				log.Error().Int("hung_reads", n).
					Msg("Queries on this node are still running more than 30 s after their deadline (stuck in the query engine, or streaming to a slow client); compaction no longer waits for them. They fail if a file they read was removed")
			}
			dropFor(outputs)
			return nil
		})
		clusterCoordinator.SetOnCompactionSwitched(func(o clusterraft.FileEntry) {
			queryHandler.FilePublished(o.Database, o.Measurement, o.PartitionTime)
		})
	}
	if rehomeClusterInScope {
		// The driver, on the primary writer.
		rehomeHandler.SetCluster(clusterCoordinator, clusterCoordinator.ReadReady)
		rehomeHandler.StartClusterTakeover()
	}
	if rehomeLocalOn {
		rehomeHandler.StartLocalSweep()
	}
	deleteHandler.StartRetiredDrainer(retiredCtx)
	if cfg.Delete.Enabled {
		log.Info().
			Int("confirmation_threshold", cfg.Delete.ConfirmationThreshold).
			Int("max_rows_per_delete", cfg.Delete.MaxRowsPerDelete).
			Bool("time_pruning", cfg.Delete.TimePruning).
			Msg("Delete operations enabled")
	} else {
		log.Info().Msg("Delete operations DISABLED (set delete.enabled=true in arc.toml to enable)")
	}

	// Register Databases handler
	databasesHandler := api.NewDatabasesHandler(storageBackend, &cfg.Delete, authManager, logger.Get("databases"))
	// A database delete and a re-home job on one of its files keep each
	// other out (#1825).
	databasesHandler.SetRehomeBlock(rehomeBlock)
	if hubNamespaceRemover != nil {
		databasesHandler.SetOnSpokeNamespaceRemoved(hubNamespaceRemover)
	}
	databasesHandler.SetFieldSchema(fieldSchemaRegistry)
	databasesHandler.SetOnFilesRemoved(invalidateQueryCaches)
	databasesHandler.SetOnPathsChanged(notifyIcebergPaths)
	databasesHandler.SetFlusher(deleteFlusher(arrowBuffer, walWriter))
	if registrationOutbox != nil {
		databasesHandler.SetPendingRegistrations(registrationOutbox)
	}
	if clusterCoordinator != nil {
		if localClusterWithoutReplication(true, cfg.Storage.Backend, cfg.Cluster.SharedStorageMode, cfg.Cluster.ReplicationEnabled) {
			log.Warn().Str("role", clusterCoordinator.Role()).Msg(localClusterWithoutReplicationWarning())
		}
		// Gated to the primary writer in every cluster: even nodes that share
		// no hot storage share the cold tier, and a database delete removes
		// every cold object under the database and the database's manifest
		// entries for every node (#1599).
		databasesHandler.SetCoordinator(clusterCoordinator)
		// A node that ingests creates a database itself only if it may: a
		// standby writer forwards it to the primary or refuses it (#1985).
		databasesHandler.SetCreateAdmission(clusterCoordinator)
		// Database existence in the cluster state (#1988): every node finds a
		// database with no files yet, and the primary writer backfills the
		// registry once from its own markers.
		databasesHandler.SetDatabaseRegistry(clusterCoordinator)
		clusterCoordinator.SetLocalDatabaseLister(databasesHandler.LocalMarkedDatabases)
		// The listings forward from a node that cannot serve queries, as the
		// query routes do; a create, from a node that does not ingest, to
		// the writer; a delete, from any node but the primary writer, to it
		// (#1986).
		if router := clusterCoordinator.GetRouter(); router != nil {
			databasesHandler.SetRouter(router)
		}
	}
	// Guarded the same way every other SetAuthAndRBAC call is: assigning a nil
	// *auth.RBACManager into the handler's RBACChecker interface would make its
	// `rbacManager == nil` guards false for a typed nil.
	if authManager != nil && rbacManager != nil {
		databasesHandler.SetRBACManager(rbacManager)
	}
	databasesHandler.RegisterRoutes(server.GetApp())

	// Register Debug handler — admin-auth memory diagnostics
	debugHandler := api.NewDebugHandler(db, authManager, logger.Get("debug"))
	debugHandler.RegisterRoutes(server.GetApp())

	// Register Retention handler
	var retentionHandler *api.RetentionHandler
	if cfg.Retention.Enabled {
		var err error
		retentionHandler, err = api.NewRetentionHandler(storageBackend, db, &cfg.Retention, licenseClient, authManager, logger.Get("retention"))
		if err != nil {
			log.Fatal().Err(err).Msg("Failed to initialize retention handler")
		}
		retentionHandler.SetOnFilesRemoved(invalidateQueryCaches)
		// Retention claims a file before deleting it, against the re-home
		// jobs in flight (#1825).
		retentionHandler.SetRehomeClaim(rehomeClaim)
		retentionHandler.SetOnPathsChanged(notifyIcebergPaths)
		if hubRemovalMarker != nil {
			retentionHandler.SetOnSpokeFilesRemoved(hubRemovalMarker)
		}
		retentionHandler.RegisterRoutes(server.GetApp())
		if clusterCoordinator != nil {
			retentionHandler.SetCoordinator(clusterCoordinator)
			// Cluster-wide retention policies (#1324): the lister answers
			// the cluster's adoption, the mirror keeps this node's table
			// equal to the cluster's once adopted.
			retentionHandler.SetClusterSource(clusterCoordinator)
			clusterCoordinator.SetLocalPolicyLister(clusterraft.PolicyKindRetention, retentionHandler.LocalPolicyLister())
			clusterCoordinator.RunPolicyMirror(clusterraft.PolicyKindRetention, retentionHandler.MirrorClusterPolicies)
		}
		shutdownCoordinator.RegisterHook("retention", func(ctx context.Context) error {
			return retentionHandler.Close()
		}, shutdown.PriorityDatabase)
		log.Info().Str("db_path", cfg.Retention.DBPath).Msg("Retention policies enabled")
	} else {
		log.Info().Msg("Retention policies DISABLED")
		if clusterCoordinator != nil {
			// Retention runs nothing here, but this node's database may
			// still hold the policies of when it did: they count in the
			// cluster's adoption (their IDs above all).
			clusterCoordinator.SetLocalPolicyLister(clusterraft.PolicyKindRetention, api.RetentionTableLister(authManager, cfg.Retention.DBPath))
		}
	}

	// Iceberg export (opt-in). Publishes Arc's existing Parquet as Iceberg tables via a
	// periodic reconciler that walks storage — works in OSS and cluster, no tiering/Raft
	// dependency. Wired OUTSIDE the cluster block so it runs in standalone mode.
	// Set by the Iceberg block, used once tiering is set up (see below).
	var icebergStart func()
	var icebergExporter *iceberg.Exporter
	var icebergWalk *iceberg.StorageWalkSource
	if cfg.Iceberg.Enabled {
		icebergDBPath := cfg.Iceberg.CatalogDBPath
		if icebergDBPath == "" {
			icebergDBPath = cfg.Auth.DBPath // shared SQLite DB
		}
		// Borrow the auth manager's handle when the catalog lives in the shared
		// database (the default), rather than opening yet another connection pool
		// against one file — SQLite has a single writer, so independent pools only
		// contend for the same lock (#329/#562). An operator who points
		// iceberg.catalog_db_path at its own file still gets a dedicated handle.
		var (
			icebergDB     *sql.DB
			icebergOwnsDB bool
		)
		if authManager.SharesDBPath(icebergDBPath) {
			icebergDB = authManager.GetDB()
		} else {
			var err error
			icebergDB, icebergOwnsDB, err = sharedSQLiteHandle(nil, icebergDBPath)
			if err != nil {
				log.Fatal().Err(err).Str("path", icebergDBPath).Msg("Failed to open Iceberg catalog DB")
			}
		}
		warehouse := icebergWarehouseURI(cfg.Iceberg.Warehouse, storageBackend)
		exporter, err := iceberg.NewExporter(icebergDB, storageBackend, warehouse, cfg.Iceberg.NamespacePrefix, cfg.Iceberg.RetainSnapshots, logger.Get("iceberg"))
		if err != nil {
			log.Fatal().Err(err).Msg("Failed to initialize Iceberg exporter")
		}
		// How long a published table version outlives the next one, and how
		// often ingest publishes one (#1751). Set on every node: it only ever
		// keeps more.
		icebergSharedWarehouse := cfg.Cluster.SharedStorageMode || cluster.IsSharedObjectStore(storageBackend)
		// #1752: a REST catalog load can export a table as soon as
		// load_export_min_interval after its last ingest export.
		// Only where it can act: the REST catalog is the only caller, and a
		// load pulls forward only an append. Elsewhere it changes nothing,
		// not even version retention (icebergLoadTopology says why).
		icebergLoadTopology := icebergLoadInterval(cfg.Iceberg.LoadExportMinInterval, clusterCoordinator != nil, icebergSharedWarehouse)
		icebergLoadEvery := icebergLoadEffective(icebergLoadTopology, cfg.Iceberg.RESTCatalogEnabled, cfg.Iceberg.IngestAppendEnabled)
		icebergIngestEvery := icebergIngestInterval(cfg.Iceberg.IngestExportInterval, clusterCoordinator != nil) +
			icebergArrivalInterval(cfg.Iceberg.IngestExportInterval, clusterCoordinator != nil)
		// Versions are kept by the shortest time two ingest exports of a
		// table can be apart: with loads on, that is the load interval.
		icebergCommitSpacing := icebergIngestEvery
		if icebergLoadEvery > 0 && icebergLoadEvery < icebergCommitSpacing {
			icebergCommitSpacing = icebergLoadEvery
		}
		exporter.SetVersionRetention(time.Duration(cfg.Iceberg.MinVersionAge)*time.Second, icebergCommitSpacing)
		// #1676: where new tables are created. Colocated needs the warehouse
		// to be the storage root, which only the resolved values can tell.
		if err := exporter.SetLayout(cfg.Iceberg.Layout); err != nil {
			log.Fatal().Err(err).Msg("Invalid Iceberg export layout")
		}
		if cfg.Iceberg.Layout == config.IcebergLayoutColocated {
			log.Info().Msg("Iceberg export creates new tables in each measurement's directory (iceberg.layout=colocated); existing tables keep their location")
			if clusterCoordinator != nil && !cluster.IsSharedObjectStore(storageBackend) {
				log.Warn().Msg("Iceberg export with iceberg.layout=colocated on a cluster with node-local storage: table metadata " +
					"is written only on the exporting node; another node's database DELETE removes it there once every node runs a build " +
					"that applies the database-drop notice (#1731), and the emptied directories stay")
			}
		}
		exporter.ConfigureNamespaceMigrationDryRun(cfg.Iceberg.NamespaceMigrationDryRun)
		if cfg.Iceberg.NamespaceMigrationDryRun {
			log.Info().Msg("Iceberg dotted-namespace migration is in dry-run mode; set iceberg.namespace_migration_dry_run=false after reviewing the migration plan to apply it")
		}
		// #835: reclaim the manifest files that expired snapshots and dropped
		// transactions leave behind. Grace is derived from the reconcile interval
		// (floored at an hour inside the exporter) so an unreachable manifest is
		// only deleted once it is far older than any commit or reader in flight.
		icebergOrphanGrace := iceberg.OrphanGraceFor(time.Duration(cfg.Iceberg.ReconcileInterval) * time.Second)
		exporter.ConfigureOrphanSweep(cfg.Iceberg.OrphanSweepEnabled, icebergOrphanGrace)
		if !cfg.Iceberg.OrphanSweepEnabled {
			log.Warn().Msg("Iceberg orphan metadata sweep is disabled (iceberg.orphan_sweep_enabled=false): the manifest files of expired snapshots are retained indefinitely and are copied into every backup")
		}
		// A shared bucket, with or without shared_storage_mode (#1609): every node sees the
		// same tables and the export moves with the compactor lease, so the published
		// version, not this node's catalog row, is current (#939). Every other node too: its
		// catalog can be restored behind its warehouse, on S3 (#1609) and local storage (#1613).
		icebergTopo := icebergTopologyFor(cfg.Cluster.SharedStorageMode, cluster.IsSharedObjectStore(storageBackend),
			clusterCoordinator != nil, clusterCoordinator != nil && clusterCoordinator.HasCompactorFailover(), compactionGate != nil)
		exporter.SetWarehouseAuthoritative(icebergTopo.authoritative)
		// A catalog row whose metadata another node's database DROP removed is forgotten,
		// not refused, on a shared bucket with a coordinator (#1611); a standalone node keeps
		// the #637 error. Same condition as the manifest barrier.
		exporter.SetForgetDroppedRows(icebergTopo.barrier)
		// #639 item 3: database deletion clears the Iceberg catalog too.
		databasesHandler.SetIcebergDropper(exporter)
		// #1626: the warehouse's directories in the storage root are not
		// databases: not listed, not deletable, not written to. One layout for
		// the listings, the writers and the export walk.
		warehouseLayout := exporter.WarehouseLayout()
		databasesHandler.SetWarehouseLayout(warehouseLayout)
		queryHandler.SetWarehouseLayout(warehouseLayout)
		// The writers' name was set right after the storage backend, from
		// the same URI; this is the same value.
		storage.SetWarehouseRootName(warehouseLayout.RootName())
		if name := warehouseLayout.RootName(); name != "" {
			log.Info().Str("warehouse_dir", name).Msg("Iceberg warehouse is a subdirectory of the storage root: it is not listed as a database, and writes to a database of that name are refused")
		}
		{
			wctx, wcancel := context.WithTimeout(context.Background(), 10*time.Second)
			iceberg.WarnWarehouseShadowing(wctx, storageBackend, warehouseLayout, logger.Get("iceberg"))
			wcancel()
		}
		icebergSource := iceberg.NewStorageWalkSource(storageBackend, cfg.Iceberg.NamespacePrefix, logger.Get("iceberg"))
		icebergSource.SetWarehouseLayout(warehouseLayout)
		// A compacted file is exported only once its compaction has replaced
		// the sources; until then the crash-recovery manifest names it (#638).
		// Read through a manager of its own rather than the compaction
		// manager's: compaction may be disabled while a manifest from an
		// earlier run still sits in storage, and the reads must be fresh.
		icebergSource.SetPendingOutputs(compaction.NewManifestManager(storageBackend, logger.Get("compaction")).PendingOutputsUnder)
		log.Info().Msg("Iceberg export leaves in-flight compaction outputs out of the table until their sources are deleted")
		// The files Arc's own reads leave out (a compaction's inputs once its
		// output is in place, a file a row DELETE replaced, a local copy the
		// cluster deleted) are left out of the table too, so external readers
		// count each row once, as Arc does (#939 A0).
		if openCompactions != nil {
			strict, ok := openCompactions.(api.StrictExcluder)
			if !ok {
				log.Fatal().Msgf("Iceberg export: the query layer's file exclusions (%T) cannot be read strictly", openCompactions)
			}
			icebergSource.SetExclusions(strict)
		}
		// Shared bucket: the exclusions above come from this node's manifest, so a listed file
		// it does not know yet waits for it to catch up before export (#939, #1609).
		if icebergTopo.barrier {
			icebergSource.SetManifestBarrier(func(p string) bool {
				node := clusterCoordinator.GetRaftNode()
				if node == nil || node.FSM() == nil {
					return true
				}
				return node.FSM().HasFile(p)
			}, clusterCoordinator.SyncManifest)
		}
		// On a local-storage cluster a delete reaches this disk after the
		// manifest; files the cluster deleted stay out of the table meanwhile.
		if clusterCoordinator != nil && storageBackend.Type() == "local" {
			// Not the source of a re-home job this node records (#1870): from
			// the latch until its own step records the job latched, its
			// record still leaves the outputs out, and reading the source as
			// deleted would publish neither.
			icebergSource.SetDeletedHere(func(p string) bool {
				return clusterCoordinator.LocalCopyDeleted(p) && !rehomeRegistry.ClusterSource(p)
			})
			if !clusterCoordinator.TracksLocalCopies() {
				log.Warn().Msg("Iceberg export on a local-storage cluster without local copy tracking (cluster.replication_enabled, cluster.replication_catchup_enabled and cluster.raft_data_dir): a pass that runs between a compaction, DELETE or retention removing a file from the manifest and this node unlinking it publishes the deleted file next to the one holding its rows, so external readers can see those rows twice")
			}
		}
		// On an edge-sync hub, received data lives one level deeper
		// ({spoke}/{db}/{meas}/…), so the walk must expand spoke namespaces or
		// it exports {spoke}/{db} as a single table unioning every measurement
		// beneath it (#634). Same expander the compaction manager uses (#619);
		// nil on a non-hub, where the walk is already at the right depth.
		if spokeRegistry != nil {
			icebergSource.SetNamespaceExpander(receivedNamespaces(spokeRegistry))
			log.Info().Msg("Iceberg export will expand edge-sync spoke namespaces into per-measurement tables")
		}
		// Writer gate: in cluster mode reuse the compaction gate; nil in OSS (single node, always
		// runs). SINGLE-WRITER REQUIREMENT: the reconciler writes version-hint.text / v<N>.json
		// to the shared warehouse non-transactionally, so exactly one node must run it. The
		// compaction failover lease (Phase 5) guarantees that. In a Phase-4 static-role cluster
		// with MULTIPLE compaction-capable nodes and no lease, CanCompact() is true on each of
		// them — configure only ONE compaction-capable node when iceberg export is enabled, or
		// two nodes will race on the warehouse files.
		//
		// In shared-storage mode (#939) the exported tables live in the one bucket every node
		// sees, so the gate is the compactor lease itself, with no static-role fallback: before
		// the first lease is assigned no node exports. Config refuses shared-storage Iceberg
		// without cluster.failover_enabled, which is what assigns the lease.
		//
		// A shared bucket without shared_storage_mode (#1609) takes the lease gate too when
		// compactor failover exists; without it, the compaction gate and a warning.
		var icebergGate iceberg.WriterGate
		switch icebergTopo.gate {
		case icebergGateLease:
			icebergGate = icebergLeaseGate{clusterCoordinator}
		case icebergGateCompaction:
			icebergGate = icebergWriterGate{compactionGate}
		case icebergGateNone:
		default:
			// A nil gate always runs: an unknown kind must not fail open.
			log.Fatal().Int("gate", int(icebergTopo.gate)).Msg("Iceberg export: unknown gate kind")
		}
		if icebergTopo.warnNoElection && compactionGate.CanCompact() {
			log.Warn().Msg(icebergNoElectionWarning)
		}
		icebergPassesAtOnce := icebergReconcileConcurrency(cfg.Iceberg.ReconcileConcurrency, clusterCoordinator != nil, icebergTopo.warnNoElection, storageBackend.Type() != "local")
		if n := cfg.Iceberg.ReconcileConcurrency; n > 1 && icebergPassesAtOnce == 1 {
			log.Info().Int("iceberg.reconcile_concurrency", n).
				Msg("Iceberg export reconciles one table at a time on this node: reconcile passes of several tables at once are for standalone nodes")
		} else {
			// The value in effect: unset, it depends on the storage.
			log.Info().Int("reconcile_passes_at_once", icebergPassesAtOnce).Int("iceberg.reconcile_concurrency", n).
				Msg("Iceberg export: reconcile passes of different tables that run at once")
		}
		icebergScheduler := iceberg.NewScheduler(iceberg.SchedulerConfig{
			Exporter: exporter,
			Source:   icebergSource,
			Interval: time.Duration(cfg.Iceberg.ReconcileInterval) * time.Second,
			Gate:     icebergGate,
			Logger:   logger.Get("iceberg"),
			// 0 leaves RequestIngestReconcile and its bookkeeping off (#1750).
			// On a cluster node the reports are files reaching it from other
			// nodes (#1756).
			IngestInterval: icebergIngestInterval(cfg.Iceberg.IngestExportInterval, clusterCoordinator != nil) +
				icebergArrivalInterval(cfg.Iceberg.IngestExportInterval, clusterCoordinator != nil),
			// An ingest request adds only the files ingest reported, without
			// listing the measurement (#1751).
			IngestAppend: cfg.Iceberg.IngestAppendEnabled,
			// How many tables' ingest appends run at once (#1778). Without the
			// ingest trigger (a cluster node, interval 0) nothing reads it.
			IngestConcurrency: cfg.Iceberg.IngestExportConcurrency,
			// How many tables' reconcile passes run at once (#1786): one on a
			// cluster node.
			ReconcileConcurrency: icebergPassesAtOnce,
			// A REST catalog load pulls its table's ingest export forward
			// (#1752). 0: off.
			LoadInterval: icebergLoadEvery,
		})
		if cfg.Iceberg.LoadExportMinInterval > 0 {
			switch {
			case icebergLoadTopology == 0:
				log.Warn().Msg("iceberg.load_export_min_interval is ignored on a cluster over a shared bucket: there every ingest export is a pass of the table")
			case !cfg.Iceberg.RESTCatalogEnabled:
				log.Warn().Msg("iceberg.load_export_min_interval has no effect without iceberg.rest_catalog_enabled: only a REST catalog table load pulls an export forward")
			case !cfg.Iceberg.IngestAppendEnabled:
				log.Warn().Msg("iceberg.load_export_min_interval has no effect with iceberg.ingest_append_enabled = false: a load pulls forward only an append")
			default:
				log.Info().Int("load_export_min_interval_s", cfg.Iceberg.LoadExportMinInterval).
					Msg("Iceberg: a REST catalog table load waits up to 2 s for the files reported before it")
			}
		}
		// #1825: a re-home job keeps the file it replaces until the published
		// table does not name it, and the export commits that file's removal
		// with the files that replace it.
		exporter.SetReplaced(func(database, measurement string) map[string][]string {
			prefix := database + "/" + measurement + "/"
			out := rehomeRegistry.Replaced(prefix)
			// Cluster jobs past their latch (#1870): on a shared store this
			// node keeps no record of them.
			if src := rehomeClusterSrc.Load(); src != nil {
				for k, v := range src.Replaced(prefix) {
					if out == nil {
						out = map[string][]string{}
					}
					if _, ok := out[k]; !ok {
						out[k] = v
					}
				}
			}
			return out
		})
		// Jobs that ended with their export wait waived (#1845 item 1): the
		// old file's removal still commits with its new files, and the record
		// goes once the published table does not name the old file.
		exporter.SetReplacedWaived(func(database, measurement string) map[string][]string {
			return rehomeRegistry.ReplacedWaived(database + "/" + measurement + "/")
		}, func(database, measurement, source string) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			if err := rehomeRegistry.ReplacedDone(ctx, database, measurement, source); err != nil {
				log.Warn().Err(err).Str("database", database).Str("measurement", measurement).Str("source", source).
					Msg("Could not remove a waived re-home job's record; the next pass of the table tries again")
			}
		})
		rehomeHandler.SetExport(func(ctx context.Context, database, measurement, fileKey string) (api.RehomeExportAnswer, error) {
			a, err := icebergScheduler.ReconcileAndConfirm(ctx, database, measurement, fileKey)
			if err != nil {
				return api.RehomeExportAnswer{}, err
			}
			clear, why := a.Verdict(fileKey != "")
			return api.RehomeExportAnswer{Clear: clear, Why: why, NotExporter: a.Blocked == iceberg.NotExportingReason}, nil
		})
		// The published table read without a pass, whichever node exports
		// (#1870): on a shared warehouse every node waits for the same table.
		rehomeHandler.SetExportCheck(func(ctx context.Context, database, measurement, fileKey string) (bool, bool, error) {
			a, err := icebergScheduler.CheckPublished(ctx, database, measurement, fileKey)
			if err != nil {
				return false, false, err
			}
			if a.Blocked != "" {
				return false, false, errors.New(a.Blocked)
			}
			return a.Published, a.Named, a.Err
		})
		// #1731: with node-local warehouses (not icebergTopo.barrier, which is a shared bucket or
		// shared_storage_mode), a database DELETE on the writer drops only the writer's tables.
		// Every node drops its own on the writer's replicated notice, once its delete workers
		// unlinked the database's files; skipped while the manifest has files under the database
		// again (a replayed notice, a database recreated at once). Wired here, not at start: a
		// notice applied meanwhile waits in the scheduler for its loop.
		if clusterCoordinator != nil && !icebergTopo.barrier {
			icebergScheduler.SetDropGuard(clusterCoordinator.IcebergDatabaseHasFiles)
			clusterCoordinator.SetIcebergDatabaseDropper(icebergScheduler.RequestDropDatabase)
			log.Info().Msg("Iceberg export on node-local storage: this node drops its own Iceberg tables of a database deleted on the cluster")
		}
		// Per-table export lag series on /metrics (#1772), opt-in: they carry
		// database and measurement names.
		if n := cfg.Iceberg.ExportLagTableSeries; n > 0 {
			icebergScheduler.EnableExportLagTables()
			metrics.Get().SetIcebergTableLagSource(icebergScheduler, n)
			ev := log.Info().Int("tables", n)
			if authManager == nil || cfg.Auth.MetricsPublic {
				ev.Msg("Iceberg export lag per table on /metrics: these series name databases and measurements, and /metrics is served without a token")
			} else {
				ev.Msg("Iceberg export lag per table on /metrics: these series name databases and measurements, readable by any valid token")
			}
		}
		// Started after tiering is set up (below), so the first pass already sees the cold tier.
		icebergStart = icebergScheduler.Start
		icebergExporter, icebergWalk = exporter, icebergSource
		// A finished compaction asks for its measurement now: the table drops
		// the deleted inputs within a pass instead of up to
		// iceberg.reconcile_interval later (#1722). Requests before the loop
		// starts wait for its first pass; on a node the gate keeps off they
		// are dropped.
		if compactionManager != nil {
			compactionManager.SetOnMeasurementCompacted(icebergScheduler.RequestReconcile)
		}
		// Row DELETE, retention, tiering moves, delete_after_sync and a partial
		// database delete report the storage paths they changed (#1727). They
		// are served only on the node that exports: on a cluster's primary
		// writer, where those mostly run, the gate drops them and the timed
		// passes cover them.
		// Stored when the export starts (icebergStart below): a scheduler that
		// never starts (no cold tier) would collect requested paths forever.
		requestPaths := icebergScheduler.RequestReconcilePaths
		startScheduler := icebergStart
		icebergStart = func() {
			startScheduler()
			icebergPathsChanged.Store(&requestPaths)
			// An ingest flush asks for its measurement's table, so a new file
			// is exported after at most iceberg.ingest_export_interval and not
			// at the next timed pass (#1750). Installed when the export
			// starts, like the path requests above: a scheduler that never
			// starts would only collect them.
			//
			// On a cluster node the files that reach it from other nodes
			// report (#1756, SetIcebergFileArrived below), and its own
			// flushes only on local storage (#1902): the node that flushes is
			// usually not the one that exports, and the gate drops its
			// request, but on the exporter its own files are otherwise left
			// to the timed pass. Not on a shared bucket: there every node's
			// registration already reports as an arrival, the exporter's own
			// included, and a request served before that registration lands
			// would cost a Raft barrier.
			if clusterCoordinator != nil && icebergArrivalInterval(cfg.Iceberg.IngestExportInterval, true) > 0 {
				// #1756: a file that reaches this node from another (pulled
				// onto local storage, or registered in a shared bucket) asks
				// for an export of its table; the scheduler's gate drops the
				// request unless this node exports.
				// The append path needs a per-file check this storage has only
				// when local; on a shared bucket every arrival would fall back
				// to a full pass, so ask for one directly.
				appendOn := cfg.Iceberg.IngestAppendEnabled && storageBackend.Type() == "local"
				clusterCoordinator.SetIcebergFileArrived(func(database, measurement, storagePath string, sizeBytes int64) {
					if appendOn {
						icebergScheduler.RequestIngestAppend(database, measurement, storagePath, sizeBytes)
						return
					}
					icebergScheduler.RequestIngestReconcile(database, measurement)
				})
			}
			if icebergOwnFlushReports(cfg.Iceberg.IngestExportInterval, clusterCoordinator != nil, storageBackend.Type()) {
				if cfg.Iceberg.IngestAppendEnabled {
					// The append path (#1751): each file the flush registers
					// is named to the export, which adds just those. Reported
					// at registration and not at the write: a request served
					// between the two would find no file and list the whole
					// measurement.
					arrowBuffer.SetOnFileRegistered(func(database, measurement, storagePath string, sizeBytes int64) {
						icebergScheduler.RequestIngestAppend(database, measurement, storagePath, sizeBytes)
					})
				} else {
					arrowBuffer.AddOnFilePublished(func(database, measurement string, _ time.Time) {
						icebergScheduler.RequestIngestReconcile(database, measurement)
					})
				}
				// A file ingest deletes after storing it (the late-landed copy
				// of a failed flush) may be in the table already: take it out
				// now, not at the next timed pass.
				arrowBuffer.SetOnFileRemoved(icebergScheduler.RequestReconcile)
			}
			// In a cluster the writer's own requests are dropped here at the
			// gate: the exporter node's coordinator tells it what its listing
			// lost (local unlinks, shared-bucket manifest deletes by reason,
			// rewrites landing), #1728.
			if clusterCoordinator != nil {
				clusterCoordinator.SetIcebergPathCallbacks(icebergScheduler.RequestReconcilePathsHot, icebergScheduler.RequestReconcilePathsLater, icebergScheduler.RequestReconcilePaths)
			}
		}
		// #1886: the loop stops in a hook, the final flush's files are
		// exported by a component after the WAL, Glue flushes after that,
		// and the export's own SQLite handle closes last (iceberg_shutdown.go).
		// A borrowed handle belongs to the auth manager, which closes it at
		// PriorityAuth.
		icebergStop := &icebergShutdown{
			sched:   icebergScheduler,
			timeout: shutdownTimeout,
			glue:    cfg.Iceberg.Glue.Enabled,
			logger:  logger.Get("iceberg"),
		}
		if clusterCoordinator != nil && (cfg.Cluster.SharedStorageMode || cluster.IsSharedObjectStore(storageBackend)) {
			icebergStop.before = icebergManifestCatchUp(clusterCoordinator, icebergGate, logger.Get("iceberg"))
		}
		var closeIcebergDB func() error
		if icebergOwnsDB {
			closeIcebergDB = icebergDB.Close
		}
		registerIcebergShutdown(shutdownCoordinator, icebergStop, closeIcebergDB)
		log.Info().Str("warehouse", warehouse).Int("interval_s", cfg.Iceberg.ReconcileInterval).Msg("Iceberg export enabled")
		if cfg.Iceberg.RESTCatalogEnabled {
			var awaitFresh func(ctx context.Context, database, measurement string)
			if icebergLoadEvery > 0 {
				awaitFresh = icebergScheduler.AwaitFreshForRead
			}
			registerIcebergRESTCatalog(server.GetApp(), exporter, authManager, rbacManager, spokeRegistry, storageBackend,
				icebergCatalogServable(cfg.Cluster.SharedStorageMode || cluster.IsSharedObjectStore(storageBackend), icebergGate), awaitFresh)
		}
		// #1690 option B: Glue sync starts and stops with the export.
		if cfg.Iceberg.Glue.Enabled {
			icebergStart = wireIcebergGlue(exporter, storageBackend, icebergGate, cfg.Iceberg.Glue, cfg.Iceberg.Layout, shutdownCoordinator, shutdownTimeout, icebergStart)
		}
	}

	// Register Continuous Query handler
	var cqHandler *api.ContinuousQueryHandler
	if cfg.ContinuousQuery.Enabled {
		var err error
		cqHandler, err = api.NewContinuousQueryHandler(db, storageBackend, arrowBuffer, &cfg.ContinuousQuery, authManager, logger.Get("cq"))
		if err == nil {
			cqHandler.SetFieldSchema(fieldSchemaRegistry)
			cqHandler.SetOpenCompactions(openCompactions)
			// The same count of reads in flight as queries (#1825).
			cqHandler.SetReads(queryHandler.Reads())
		}
		if err != nil {
			log.Fatal().Err(err).Msg("Failed to initialize continuous query handler")
		}
		if clusterCoordinator != nil {
			cqHandler.SetCoordinator(clusterCoordinator)
			// Cluster-wide continuous queries (#1324): the lister answers
			// the cluster's adoption; the mirror keeps this node's tables
			// equal to the cluster's once adopted and keeps every node's
			// scheduler jobs on the cluster's CQs.
			cqHandler.SetClusterSource(clusterCoordinator)
			clusterCoordinator.SetLocalPolicyLister(clusterraft.PolicyKindCQ, cqHandler.LocalPolicyLister())
			clusterCoordinator.RunPolicyMirror(clusterraft.PolicyKindCQ, cqHandler.MirrorClusterPolicies)
		}
		cqHandler.RegisterRoutes(server.GetApp())
		shutdownCoordinator.RegisterHook("continuous-query", func(ctx context.Context) error {
			return cqHandler.Close()
		}, shutdown.PriorityDatabase)
		log.Info().Str("db_path", cfg.ContinuousQuery.DBPath).Msg("Continuous queries enabled")
	} else {
		log.Info().Msg("Continuous queries DISABLED")
		if clusterCoordinator != nil {
			// Runs none here, but its database may still hold continuous
			// queries of when it did: they count in the cluster's adoption.
			clusterCoordinator.SetLocalPolicyLister(clusterraft.PolicyKindCQ, api.CQTableLister(authManager, cfg.ContinuousQuery.DBPath))
		}
	}

	// Shared-storage mode without a running cluster coordinator: every
	// singleton scheduler wired below (CQ, retention, tiering) would get a
	// nil gate and run against the shared bucket as if this were the only
	// node — the duplicate-singleton hazard the startup validation refuses
	// for cluster.enabled=false. The coordinator is nil here despite
	// cluster.enabled=true when the license lacks clustering or the
	// coordinator failed to initialize or start; each of those logs
	// "running in standalone mode", which is exactly wrong on a shared bucket.
	if cfg.Cluster.SharedStorageMode && clusterCoordinator == nil {
		log.Fatal().
			Msg("cluster.shared_storage_mode=true but the cluster coordinator is not running (see the errors above); without it retention, CQ and tiering migration would run on this node unconditionally against the shared bucket")
	}
	if !cfg.Cluster.SharedStorageMode && objectStoreCluster(cfg.Cluster.Enabled, cfg.Storage.Backend) && clusterCoordinator == nil {
		// Licensed for clustering, so the coordinator failed to start (Raft,
		// TLS): refused, as shared-storage mode refuses it above. Without
		// the licence the node is plainly standalone and only warned (#1606).
		if licenseHasClustering(licenseClient) {
			log.Fatal().Str("backend", cfg.Storage.Backend).Msg(objectStoreClusterCoordinatorFailedError)
		}
		log.Warn().Str("backend", cfg.Storage.Backend).Msg(objectStoreClusterNoCoordinatorWarning)
	}

	// Initialize CQ Scheduler (Enterprise feature - requires valid license)
	// Scheduler is enabled when continuous_query.enabled=true AND license allows it
	var cqScheduler *scheduler.CQScheduler
	if cfg.ContinuousQuery.Enabled && cqHandler != nil {
		if licenseClient != nil && licenseClient.CanUseCQScheduler() {
			var err error
			var cqGate scheduler.WriterGate
			if clusterCoordinator != nil {
				cqGate = newWriterClusterGate(clusterCoordinator)
			}
			cqScheduler, err = scheduler.NewCQScheduler(&scheduler.CQSchedulerConfig{
				CQHandler:     cqHandler,
				LicenseClient: licenseClient,
				ClusterGate:   cqGate,
				Logger:        logger.Get("cq-scheduler"),
			})
			if err != nil {
				log.Error().Err(err).Msg("Failed to create CQ scheduler")
			} else {
				if err := cqScheduler.Start(); err != nil {
					log.Error().Err(err).Msg("Failed to start CQ scheduler")
				} else {
					shutdownCoordinator.RegisterHook("cq-scheduler", func(ctx context.Context) error {
						cqScheduler.Stop()
						return nil
					}, shutdown.PriorityScheduler)
					cqHandler.SetScheduler(cqScheduler)
					log.Info().Int("job_count", cqScheduler.JobCount()).Msg("CQ scheduler started")
				}
			}
		} else if licenseClient == nil {
			log.Info().Msg("CQ automatic scheduling requires enterprise license")
		} else {
			log.Info().Msg("CQ automatic scheduling not included in license tier")
		}
	}

	// Initialize Retention Scheduler (Enterprise feature - requires valid license)
	// Scheduler is enabled when retention.enabled=true AND license allows it
	var retentionScheduler *scheduler.RetentionScheduler
	if cfg.Retention.Enabled && retentionHandler != nil {
		if licenseClient != nil && licenseClient.CanUseRetentionScheduler() {
			var err error
			var retentionGate scheduler.WriterGate
			if clusterCoordinator != nil {
				retentionGate = newWriterClusterGate(clusterCoordinator)
			}
			retentionScheduler, err = scheduler.NewRetentionScheduler(&scheduler.RetentionSchedulerConfig{
				RetentionHandler: retentionHandler,
				LicenseClient:    licenseClient,
				ClusterGate:      retentionGate,
				Schedule:         cfg.Scheduler.RetentionSchedule,
				Logger:           logger.Get("retention-scheduler"),
			})
			if err != nil {
				log.Error().Err(err).Msg("Failed to create retention scheduler")
			} else {
				if err := retentionScheduler.Start(); err != nil {
					log.Error().Err(err).Msg("Failed to start retention scheduler")
				} else {
					shutdownCoordinator.RegisterHook("retention-scheduler", func(ctx context.Context) error {
						retentionScheduler.Stop()
						return nil
					}, shutdown.PriorityScheduler)
					log.Info().Str("schedule", cfg.Scheduler.RetentionSchedule).Msg("Retention scheduler started")
				}
			}
		} else if licenseClient == nil {
			log.Info().Msg("Retention automatic scheduling requires enterprise license")
		} else {
			log.Info().Msg("Retention automatic scheduling not included in license tier")
		}
	}

	// Register Scheduler status handler (always register, shows status even if schedulers not running)
	// Note: We must explicitly pass nil interfaces when schedulers are nil, because
	// a nil *CQScheduler passed to an interface is not a nil interface (Go quirk)
	var cqSchedulerInterface api.CQSchedulerInterface
	if cqScheduler != nil {
		cqSchedulerInterface = cqScheduler
	}
	var retentionSchedulerInterface api.RetentionSchedulerInterface
	if retentionScheduler != nil {
		retentionSchedulerInterface = retentionScheduler
	}
	schedulerHandler := api.NewSchedulerHandler(cqSchedulerInterface, retentionSchedulerInterface, licenseClient, authManager, logger.Get("scheduler-api"))
	schedulerHandler.RegisterRoutes(server.GetApp())

	// Initialize Reconciliation (Phase 5 manifest-vs-storage drift cleanup).
	// Enterprise feature riding on FeatureClustering — no separate license
	// flag, since standalone Arc has no manifest. Off by default; once
	// enabled, runs on cron with conservative grace window + blast cap.
	var reconciliationScheduler *reconciliation.Scheduler
	if cfg.Reconciliation.Enabled && clusterCoordinator != nil {
		gate, backendKind := newReconciliationTopology(clusterCoordinator, storageBackend, cfg.Cluster.ReplicationEnabled, cfg.Cluster.ReplicationCatchUpEnabled)
		for _, msg := range reconciliationStartupWarnings(gate.shared, cfg.Cluster.ReplicationEnabled, cfg.Cluster.ReplicationCatchUpEnabled, clusterCoordinator.HasCompactorFailover()) {
			log.Warn().Msg(msg)
		}
		recCfg := reconciliation.Config{
			Enabled:     true,
			BackendKind: backendKind,
			// The coordinator's id, not the raw config value: it generates
			// one when cluster.node_id is unset, and it is what every
			// producer of OriginNodeID stamps into manifest entries. The raw
			// value left such a node without reconciliation at all (#957).
			LocalNodeID:              clusterCoordinator.LocalNodeID(),
			GraceWindow:              time.Duration(cfg.Reconciliation.GraceWindowSeconds) * time.Second,
			ClockSkewAllowance:       time.Duration(cfg.Reconciliation.ClockSkewAllowanceSeconds) * time.Second,
			PerPrefixTimeout:         time.Duration(cfg.Reconciliation.PerPrefixTimeoutSeconds) * time.Second,
			MaxRunDuration:           time.Duration(cfg.Reconciliation.MaxRunDurationSeconds) * time.Second,
			MaxManifestSize:          cfg.Reconciliation.MaxManifestSize,
			MaxDeletesPerRun:         cfg.Reconciliation.MaxDeletesPerRun,
			BatchSize:                cfg.Reconciliation.BatchSize,
			DeletePreManifestOrphans: cfg.Reconciliation.DeletePreManifestOrphans,
			ManifestOnlyDryRun:       cfg.Reconciliation.ManifestOnlyDryRun,
			SamplePathsCap:           cfg.Reconciliation.SamplePathsCap,
			MaxRootWalkDatabases:     cfg.Reconciliation.MaxRootWalkDatabases,
			RecheckConcurrency:       cfg.Reconciliation.RecheckConcurrency,
		}
		reconciler, err := reconciliation.NewReconciler(recCfg, clusterCoordinator, storageBackend, gate, auditLogger, logger.Get("reconciliation"))
		if err == nil && registrationOutbox != nil {
			// A file pending registration is unregistered, not an orphan (#1212).
			reconciler.SetPendingFilter(registrationOutbox.HoldsRegistration)
		}
		if err == nil {
			// The export may have published an orphan the sweep deletes (#1728).
			reconciler.SetOnPathsDeleted(notifyIcebergPaths)
		}
		if err == nil {
			// A committed compaction output moving into place here is not an
			// orphan entry (#1207 d2a2a).
			reconciler.SetHeldFilter(func(p string) bool {
				return clusterCoordinator.CompactionOutputHeld(p) || clusterCoordinator.RehomeOwnsPath(p)
			})
			// And the files a re-home job owns (#1825).
			reconciler.SetCompactionOwnedFilter(func(p string) bool {
				return clusterCoordinator.CompactionOwns(p) || clusterCoordinator.RehomeOwnsPath(p)
			})
			// On a shared object store the sweep runs on the active
			// compactor, which has no outbox: what the writers have pending,
			// asked of each and read from their published lists, is not an
			// orphan, and a writer that cannot tell holds the sweep (#1214).
			// The reconciler uses it only with BackendShared.
			reconciler.SetRemotePendingSource(func(ctx context.Context) reconciliation.RemotePending {
				paths, held := clusterCoordinator.PendingRegistrationsElsewhere(ctx)
				return reconciliation.RemotePending{Paths: paths, Held: held}
			})
			// A compaction output manifest repair adopts is not an orphan
			// either, whichever of the two gets to it first (#1214).
			reconciler.SetAdoptableFilter(clusterCoordinator.ReconcilerKeeps)
		}
		if err != nil {
			log.Error().Err(err).Msg("Failed to create reconciler — feature disabled")
		} else {
			reconciliationScheduler, err = reconciliation.NewScheduler(reconciliation.SchedulerConfig{
				Reconciler: reconciler,
				Schedule:   cfg.Reconciliation.Schedule,
				Logger:     logger.Get("reconciliation-scheduler"),
			})
			if err != nil {
				log.Error().Err(err).Msg("Failed to create reconciliation scheduler")
				reconciliationScheduler = nil
			} else if err := reconciliationScheduler.Start(); err != nil {
				log.Error().Err(err).Msg("Failed to start reconciliation scheduler")
				reconciliationScheduler = nil
			} else {
				shutdownCoordinator.RegisterHook("reconciliation-scheduler", func(ctx context.Context) error {
					reconciliationScheduler.Stop()
					return nil
				}, shutdown.PriorityScheduler)
				log.Info().Str("schedule", cfg.Reconciliation.Schedule).
					Str("backend_kind", string(recCfg.BackendKind)).
					Bool("dry_run_only", cfg.Reconciliation.ManifestOnlyDryRun).
					Msg("Reconciliation scheduler started")
			}
		}
	} else if cfg.Reconciliation.Enabled && clusterCoordinator == nil {
		log.Warn().Msg("Reconciliation requires Enterprise clustering (cluster.enabled=true) — feature disabled")
	}

	// Always register the handler so /api/v1/reconciliation/status reports
	// the disabled state when the scheduler isn't running.
	var reconciliationSchedulerInterface api.ReconciliationSchedulerInterface
	if reconciliationScheduler != nil {
		reconciliationSchedulerInterface = reconciliationScheduler
	}
	reconciliationHandler := api.NewReconciliationHandler(reconciliationSchedulerInterface, licenseClient, authManager, logger.Get("reconciliation-api"))
	reconciliationHandler.RegisterRoutes(server.GetApp())

	// Register Cluster handler (always register, shows status even if clustering not enabled)
	clusterHandler := api.NewClusterHandler(clusterCoordinator, authManager, licenseClient, logger.Get("cluster-api"))
	clusterHandler.RegisterRoutes(server.GetApp())

	// /ready/write answers whether a load balancer should send writes here.
	// Without a coordinator the node is the whole deployment, so the default
	// (accept whenever ready) is already right and nothing is wired.
	if clusterCoordinator != nil {
		server.SetWriteReadiness(clusterCoordinator.MayAcceptIngest)
		server.SetReadReadiness(clusterCoordinator.ReadReady)
	}

	// MQTT API handlers are registered unconditionally. Both MQTTHandler
	// (stats/health) and MQTTSubscriptionHandler (CRUD/lifecycle) nil-guard
	// every endpoint when manager is nil, returning a stable, documented shape
	// instead of letting some routes 404 and others 503. Most return 503 with
	// "MQTT subsystem disabled" — except MQTTHandler.handleHealth, which
	// returns 200 with `{"status":"disabled","healthy":false}` so uptime
	// monitors don't page operators about a configured-off subsystem.
	// Regression tests in internal/api/mqtt_test.go and
	// internal/api/mqtt_subscriptions_test.go pin the disabled-response shape.
	mqttHandler := api.NewMQTTHandler(mqttManager, authManager, logger.Get("mqtt-api"))
	mqttHandler.RegisterRoutes(server.GetApp())

	mqttSubHandler := api.NewMQTTSubscriptionHandler(mqttManager, authManager, logger.Get("mqtt-subscriptions-api"))
	mqttSubHandler.RegisterRoutes(server.GetApp())

	// Initialize Tiered Storage (Enterprise feature - requires valid license)
	// 2-tier system: Hot (local) -> Cold (S3/Azure archive)
	var tieringManager *tiering.Manager
	if cfg.TieredStorage.Enabled {
		if licenseClient == nil {
			log.Warn().Msg("Tiered storage requires enterprise license - feature disabled")
		} else if !licenseClient.CanUseTieredStorage() {
			log.Warn().Msg("License does not include tiered_storage feature - feature disabled")
		} else {
			// Open SQLite database for tiering metadata (shared with other features)
			// Share the auth manager's SQLite handle when there is one. Tiering
			// and auth are enabled independently (this block is gated on the
			// license, not on cfg.Auth.Enabled), so authManager may be nil —
			// sharedSQLiteHandle falls back to a dedicated handle we own.
			tieringDBPath := cfg.Auth.DBPath // Shared SQLite database
			tieringDB, tieringOwnsDB, err := sharedSQLiteHandle(authManager, tieringDBPath)
			if err != nil {
				log.Error().Err(err).Msg("Failed to open tiering database - feature disabled")
			} else {
				// Create cold tier backend (S3, Azure or GCS)
				//
				// coldBackend is only ever assigned from a successful
				// storage.NewBackend, which never returns a typed nil inside a
				// non-nil interface (#713) — the factory owns that guarantee
				// now, so neither branch has to hand-roll it. It still matters
				// here: every "coldBackend != nil" downstream — the startup
				// tier scan's cold sync, the drainer's existence probe, the
				// query router's cold glob — would otherwise pass and then
				// dereference a nil receiver.
				//
				// Only s3, azure and gcs are accepted, each with its own logger name
				// and its own error wording. There is no default case, and what
				// makes that safe is a CONJUNCTION, not one flag: config.Load
				// refuses an invalid value with "tiered_storage.cold.backend %q
				// is invalid" only when tiered_storage.enabled AND
				// tiered_storage.cold.enabled are both true -- deliberately, so
				// that an OSS or unlicensed node carrying a leftover
				// cold.enabled=true still boots. The runtime claim therefore
				// rests on this whole block sitting inside
				// "if cfg.TieredStorage.Enabled" (cmd/arc/main.go:3987). Were that
				// outer gate ever to move, an unvalidated cold.Backend would
				// reach this switch, fall through in silence and leave
				// coldBackend nil, with nothing louder than cold_enabled=false
				// in a later log line to say so.
				var coldBackend storage.Backend
				cold := cfg.TieredStorage.Cold

				if cold.Enabled {
					switch cold.Backend {
					case "s3":
						coldSpec := storage.BackendSpec{
							Type: "s3",
							S3: storage.S3Config{
								Region:    cold.S3Region,
								Bucket:    cold.S3Bucket,
								Endpoint:  cold.S3Endpoint,
								AccessKey: cold.S3AccessKey,
								SecretKey: cold.S3SecretKey,
								UseSSL:    cold.S3UseSSL,
								PathStyle: cold.S3PathStyle,
								Prefix:    cold.S3Prefix,
								// Validated at load (#2045).
								CACertFile: cold.S3CACertFile,
							},
						}
						if b, err := storage.NewBackend(coldSpec, logger.Get("tiering-cold-s3")); err != nil {
							// Identifiers in structured fields: this site logs
							// and CONTINUES with a nil cold backend, so this
							// one line is all the operator gets, and
							// installErrSanitizer masks quoted spans inside
							// the error itself.
							log.Error().Err(err).
								Str("bucket", cold.S3Bucket).
								Str("prefix", cold.S3Prefix).
								Msg("Failed to create cold tier S3 backend for tiering: the cold tier is unusable on this node until the configuration is fixed")
						} else {
							coldBackend = b
						}

					case "azure":
						coldSpec := storage.BackendSpec{
							Type: "azure",
							Azure: storage.AzureBlobConfig{
								ConnectionString:   cold.AzureConnectionString,
								AccountName:        cold.AzureAccountName,
								AccountKey:         cold.AzureAccountKey,
								SASToken:           cold.AzureSASToken,
								ContainerName:      cold.AzureContainer,
								Prefix:             cold.AzurePrefix,
								Endpoint:           cold.AzureEndpoint,
								UseManagedIdentity: cold.AzureUseManagedIdentity,
							},
						}
						if b, err := storage.NewBackend(coldSpec, logger.Get("tiering-cold-azure")); err != nil {
							// Same reason as the cold S3 site above.
							log.Error().Err(err).
								Str("container", cold.AzureContainer).
								Str("prefix", cold.AzurePrefix).
								Msg("Failed to create cold tier Azure backend for tiering: the cold tier is unusable on this node until the configuration is fixed")
						} else {
							coldBackend = b
						}

					case "gcs":
						// Role cold: Application Default Credentials resolve
						// on first use, as the S3 and Azure chains do, so a
						// node without credentials yet still builds the tier
						// and its reads fail loudly rather than skip it.
						coldSpec := storage.BackendSpec{
							Type: "gcs",
							GCS: storage.GCSConfig{
								Bucket:          cold.GCSBucket,
								Prefix:          cold.GCSPrefix,
								CredentialsFile: cold.GCSCredentialsFile,
								Endpoint:        cold.GCSEndpoint,
								Role:            storage.GCSRoleCold,
							},
						}
						if b, err := storage.NewBackend(coldSpec, logger.Get("tiering-cold-gcs")); err != nil {
							// Same reason as the cold S3 site above.
							log.Error().Err(err).
								Str("bucket", cold.GCSBucket).
								Str("prefix", cold.GCSPrefix).
								Str("endpoint", cold.GCSEndpoint).
								Msg("Failed to create cold tier GCS backend for tiering: the cold tier is unusable on this node until the configuration is fixed, and queries that need cold data answer 503")
						} else {
							coldBackend = b
						}
					}
				}

				// The backend is constructed separately from the tiering manager,
				// so register its lifecycle independently. Do this before creating
				// the manager as well: a manager-construction error must not leave
				// the backend's transport open until process teardown.
				registerTieringColdBackendShutdown(shutdownCoordinator, coldBackend)

				// Where nodes share data — one hot bucket, or per-node disks
				// kept in step by file replication — only the primary writer
				// among them moves and deletes files (the gate retention and
				// CQ use); every node still syncs its tier metadata each cycle
				// because queries route from it; and every hot copy tiering
				// removes leaves the cluster manifest first, so peer
				// replication does not pull it back. A hot bucket is shared
				// whether or not cluster.shared_storage_mode is set: without
				// the flag it is the single-writer form of Pattern 2, whose
				// primary the writer-failover manager elects (#1603). So the
				// bucket is recognised from the backend that was built, as
				// reconciliation (IsSharedObjectStore) and the manifest delete
				// callbacks (the storage type) already decide it.
				//
				// A local-storage cluster without replication is neither
				// shipped pattern (cluster_topology.go, #1599). Its writers
				// stay ungated, each migrating the hot files on its own
				// disk. Its readers and compactors, which hold none, are
				// gated: they only sync, as in the shipped patterns, and so
				// retire the cold rows a writer removed rather than report
				// them as lost. The cold store is shared either way: the
				// cold mark requires one store on every node (#1552). The
				// manifest seam is wired whenever a coordinator exists, since
				// files are registered in the manifest either way.
				var tieringGate tiering.ClusterGate
				var tieringManifest tiering.ManifestCoordinator
				if clusterCoordinator != nil {
					tieringManifest = &tieringManifestAdapter{
						coordinator: clusterCoordinator,
						logger:      logger.Get("tiering-manifest"),
					}
					if tieringGateWired(cfg.Cluster.SharedStorageMode, cfg.Cluster.ReplicationEnabled,
						cluster.IsSharedObjectStore(storageBackend), cfg.Storage.Backend, clusterCoordinator.Role()) {
						tieringGate = newWriterClusterGate(clusterCoordinator)
					}
				}

				// Create tiering manager
				tieringManager, err = tiering.NewManager(&tiering.ManagerConfig{
					HotBackend:    storageBackend,
					ColdBackend:   coldBackend,
					DB:            tieringDB,
					Config:        &cfg.TieredStorage,
					LicenseClient: licenseClient,
					ClusterGate:   tieringGate,
					Manifest:      tieringManifest,
					// The same database ApplyPendingRestoresWith marks (#1550).
					ColdMetadataMarkerPath: tiering.ColdMetadataMarkerPath(tieringDBPath),
					// From config, not from clusterCoordinator: a cluster node
					// whose coordinator failed to start, or whose licence lacks
					// clustering, still shares storage with nodes that do (#1550).
					ClusteredDeployment: cfg.Cluster.Enabled || cfg.Cluster.SharedStorageMode,
					Logger:              logger.Get("tiering"),
				})
				if err != nil {
					log.Error().Err(err).Msg("Failed to create tiering manager - feature disabled")
					if tieringOwnsDB {
						tieringDB.Close()
					}
				} else {
					// #1825: a re-home job's files stay on the hot tier while
					// it runs. Before Start, so the startup scan and the first
					// cycle already see a job found at start.
					tieringManager.SetOwnedFilter(rehomeOwns)
					// /health "tiering": cold rows whose object is gone (#1551).
					// ColdMissingObjects is nil until a cold sync has checked.
					server.SetColdMissingObjects(tieringManager.ColdMissingObjects)
					// /health and the gauge: what the cold store answered
					// this node's writes (#2055). coldBackend is nil when the
					// cold tier is off or failed to build; a nil interface
					// does not assert, so nothing is wired then.
					if wh, ok := coldBackend.(storage.WriteHealthReporter); ok {
						server.SetStorageWriteHealth("cold", wh.WriteHealth)
					}
					// The cluster's cold mark is trusted only for the cold
					// store it was seeded from (#1552).
					if clusterCoordinator != nil {
						clusterCoordinator.SetColdMarkIdentity(tieringManager.ColdBackendIdentity)
					}
					// Cluster-wide tiering policies (#1324): once the cluster
					// has seeded them, every node reads and writes the same
					// policies through Raft instead of its own table.
					if clusterCoordinator != nil {
						if src := cluster.NewTieringPolicySource(clusterCoordinator); src != nil {
							tieringManager.GetPolicies().SetClusterSource(src)
							clusterCoordinator.SetLocalPolicyLister(clusterraft.PolicyKindTiering, cluster.TieringLocalLister(tieringManager.GetPolicies(), cfg.TieredStorage.DefaultHotMaxAgeDays))
							clusterCoordinator.MirrorTieringPolicies(tieringManager.GetPolicies())
						}
					}
					// The startup tier scan runs in the background below, and
					// it writes through the same SQLite handle the shutdown
					// step may close. Its context and completion channel are
					// created here so that step can cancel and join it FIRST —
					// relying on a separate step for that would depend on
					// registration order, and getting it wrong means a scan
					// writing into a closed database, one logged warning per
					// file. scanDone is closed on every path, including the
					// one that never starts the scan — a defer would not do,
					// it being function-scoped to main and so running only
					// after the shutdown step had already blocked on it.
					scanCtx, cancelScan := context.WithTimeout(context.Background(), tieringManager.ScanBudget())
					scanDone := make(chan struct{})

					// Registered as soon as the manager exists, not only once
					// Start succeeds: NewManager already owns a goroutine (the
					// tier-event drainer), so a Start that fails — an
					// unparseable migration_schedule, say — must still get a
					// Stop, or that goroutine outlives the SQLite handle this
					// block closes below.
					//
					// A component at the same priority as cluster-coordinator
					// and registered after it; sortComponentsByPriority is
					// stable, so the coordinator's delete drain runs while the
					// drainer is still alive to apply what it reports. Nothing
					// else enforces that order — keep this block below the
					// cluster block. A component rather than a hook because
					// the arrow-buffer flush is a component, and its final
					// files are recorded through this manager's SQLite handle:
					// as a hook this ran first and, where the handle is owned
					// (auth disabled), closed it under those writes.
					registerTieringShutdown(shutdownCoordinator, func() error {
						cancelScan()
						<-scanDone
						stopErr := tieringManager.Stop()
						// tiering.Manager never closes its DB — it may be
						// borrowed. Close it here only when this block
						// opened it.
						if tieringOwnsDB {
							if closeErr := tieringDB.Close(); closeErr != nil && stopErr == nil {
								stopErr = closeErr
							}
						}
						return stopErr
					})

					// Let the cluster layer keep this node's tier rows in step
					// with its own disk: the replication puller reports what it
					// pulled, and the local-delete workers report what they
					// unlinked — that second half only where storage is
					// per-node, since the delete callback does nothing locally
					// on a shared bucket. Without this, only locally-flushed
					// files have rows between tier scans, and on a node that
					// does not ingest a measurement the query layer loses
					// partition pruning for it — or, where a cold row exists
					// and a hot one does not, omits this node's local files
					// from the read entirely.
					//
					// Wired HERE, before the startup scan below is launched,
					// so there is no moment at which a file can land on disk
					// after the scan's walk has passed its directory and
					// before anything records pulls. The rest of the tiering
					// wiring is further down, with the handlers.
					if clusterCoordinator != nil {
						clusterCoordinator.SetTierRecorder(tieringManager)
					}

					// #2079: the cold store gets the same startup write check
					// as the primary, on the nodes that can migrate to it. A
					// failure does not stop Arc (migration copies before it
					// releases the hot copy, so nothing is lost by a refused
					// cold write); it turns migration to cold off, because a
					// store that takes writes but will not serve them back
					// (SSE-KMS without kms:Decrypt) would strand what moved.
					if cfg.Storage.StartupWriteCheck && coldBackend != nil && nodeCapabilities.CanIngest {
						if err := runStartupWriteCheck(coldBackend, cfg, "cold", log.Logger); err != nil {
							var wc *storage.WriteCheckError
							if errors.As(err, &wc) && wc.Class == storage.ErrClassTransient {
								// The cold store was down, not refusing: as
								// before, cycles fail until it is back.
								log.Error().Err(err).Msg("Startup write check could not reach the cold tier; migration to cold stays on and its cycles fail until the store answers")
							} else {
								reason := err.Error()
								if wc != nil {
									reason = wc.Summary()
								}
								tieringManager.BlockColdWrites(reason)
								log.Error().Err(err).Msg("Startup write check failed on the cold tier: migration to cold is off on this node until a restart, and files stay hot. Fix the permissions on the cold store (for an SSE-KMS bucket: kms:GenerateDataKey and kms:Decrypt on its key) and restart, or set storage.startup_write_check=false to migrate without the check")
							}
						}
					}

					// Start tiering manager
					if err := tieringManager.Start(); err != nil {
						// Routes, multi-tier query routing and flush-path
						// registration are all still wired below, and the
						// tier-event drainer is running — what is missing is
						// the migration scheduler, so nothing moves to cold
						// and nothing scans on a schedule.
						log.Error().Err(err).
							Msg("Failed to start tiering manager: queries still route across tiers and files are still registered, but no migration or scheduled scan will run")
						cancelScan()
						close(scanDone)
					} else {
						log.Info().
							Str("schedule", cfg.TieredStorage.MigrationSchedule).
							Bool("cold_enabled", cfg.TieredStorage.Cold.Enabled).
							Int("default_hot_days", cfg.TieredStorage.DefaultHotMaxAgeDays).
							Msg("Tiered storage enabled")

						// Bring the tier metadata in line with what is on disk
						// once at boot. Nothing else did: the scan runs from
						// the migration schedule (02:00 by default) and from
						// POST /api/v1/tiering/scan, so files that arrived
						// while this node was down — or, on a replicating
						// cluster node, the whole set it holds for
						// measurements it does not ingest — had no tier rows
						// until the next cycle, and the query layer routes
						// reads from those rows. In the background: the
						// listing is proportional to the storage root and
						// nothing else waits on it.
						go func() {
							defer close(scanDone)
							defer cancelScan()
							result, err := tieringManager.ScanTiers(scanCtx)
							switch {
							case errors.Is(err, context.Canceled):
								// The node is shutting down: the shutdown step
								// cancels this scan before joining it. Neither
								// budget is at fault, and telling the operator
								// to raise one would be wrong - the scan was
								// interrupted, not short of time.
								log.Warn().
									Int("scanned", result.FilesScanned).
									Msg("Startup tier scan was cancelled because the node is shutting down; the next start will scan again")
							case err != nil && result.Truncated,
								err == nil && result.Truncated:
								// Name the key, and say what a partial scan
								// costs. Pointing at the next migration cycle
								// was misleading: every path now shares this
								// budget, so the cycle will truncate in the
								// same place, and the manual endpoint carries
								// the same number too (#1154).
								log.Warn().Err(err).
									Dur("scan_timeout", tieringManager.ScanBudget()).
									Int("scanned", result.FilesScanned).
									Int("registered", result.FilesRegistered).
									Msg("Startup tier scan ran out of its budget and stopped part way; tier rows are incomplete and no stale hot row was retired, which costs this node partition pruning. Raise tiered_storage.scan_timeout above the time a full scan takes here. GET /api/v1/tiering/status reports this under last_scan")
							case err != nil:
								log.Warn().Err(err).
									Msg("Startup tier scan did not complete; the next migration cycle will scan again")
							default:
								log.Info().
									Int("scanned", result.FilesScanned).
									Int("registered", result.FilesRegistered).
									Int("hot_retired", result.HotRetired).
									Int("cold_synced", result.ColdSynced).
									Msg("Startup tier scan completed")
							}
							// If the scan changed any row — on a node booting
							// with none, measurements go from nothing to cold
							// (the sync runs first) to hot and cold — a query
							// that ran mid-scan has cached a transform built on
							// the earlier state for up to the cache TTL. A
							// migration cycle drops the query caches for the
							// same reason; so does this, at most once per boot.
							//
							// Runs for a TRUNCATED scan too: the rows it wrote
							// before stopping are real, and this used to return
							// on the error above and leave the query caches
							// serving the pre-scan answer indefinitely.
							if result.ColdSynced+result.HotRowsWritten+result.HotRetired > 0 {
								queryHandler.InvalidateCaches()
							}
						}()
					}
				}
			}
		}
	} else if clusterCoordinator != nil {
		// Tiering is off here, so this node holds no tiering policy that
		// ever applied: it answers the cluster's collect with none (#1324).
		// A node whose tiering manager failed to start registers nothing
		// and so holds the collect until it is fixed, rather than having
		// its policies dropped.
		clusterCoordinator.SetLocalPolicyLister(clusterraft.PolicyKindTiering, cluster.EmptyPolicyLister)
	}

	// A replicating local-storage cluster node reads a daily file that
	// another node migrated to cold only through its own cold row and cold
	// backend: the primary's manifest delete unlinks every replica, and its
	// sweep does the same for files migrated before the manifest was kept in
	// step. Keyed on what was actually built, not on config: a tiering
	// manager that failed to start, or a cold backend that failed to
	// construct, leaves this node just as unable to read cold.
	if clusterCoordinator != nil && cfg.Cluster.ReplicationEnabled && !cfg.Cluster.SharedStorageMode {
		coldReadable := tieringManager != nil && tieringManager.GetBackendForTier(tiering.TierCold) != nil
		if !coldReadable {
			log.Warn().
				Bool("tiering_enabled", cfg.TieredStorage.Enabled).
				Bool("cold_enabled", cfg.TieredStorage.Cold.Enabled).
				Msg("This replicating cluster node has no usable cold tier: a daily file any node migrates to cold is removed from local storage cluster-wide and would be unreadable here; enable tiering with the same cold backend on every node")
		}
	}

	// Register Tiering API handlers (always register, handlers check if manager is nil)
	if tieringManager != nil {
		if clusterCoordinator != nil {
			// The manifest repair never registers, and the stale-local
			// sweep never removes, a path tiering records as cold: a hot
			// copy its delete missed (#1207, #1071). A metadata error
			// answers cold: both then leave the path alone.
			clusterCoordinator.SetColdPathCheck(tierColdCheck(tieringManager.GetMetadata().GetFile))
		}
		if retentionHandler != nil {
			retentionHandler.SetTieringManager(tieringManager)
		}
		spokeDeleteTiering.Store(tieringManager)
		tieringHandler := api.NewTieringHandler(tieringManager, authManager, licenseClient, logger.Get("tiering-api"))
		tieringHandler.RegisterRoutes(server.GetApp())

		tieringPoliciesHandler := api.NewTieringPoliciesHandler(tieringManager, authManager, licenseClient, logger.Get("tiering-policies-api"))
		// A policy PUT for a database that does not exist answers 404, by the
		// rule GET /api/v1/databases/:name answers with (#1626).
		tieringPoliciesHandler.SetDatabaseCheck(databasesHandler.CheckDatabase)
		tieringPoliciesHandler.RegisterRoutes(server.GetApp())

		// Wire tiering manager to query handler for multi-tier query routing
		queryHandler.SetTieringManager(tieringManager)
		// DELETE rewrites immutable files outside the ingest/replication writers;
		// keep tier metadata synchronized with the new path.
		deleteHandler.SetTieringManager(tieringManager)
		// A completed migration moves files between tiers, so cached pruned
		// partition paths (pruner + SQL transform caches) go stale and must
		// be dropped — same reason compaction invalidates them (#662).
		tieringManager.SetOnMigrationComplete(queryHandler.InvalidateCaches)
		tieringManager.SetOnPathsChanged(notifyIcebergPaths)
		// In a cluster, cold removals on this node reach the Iceberg exporter
		// (another node) as a Raft notice (#1728), gathered into one per
		// burst and proposed off the caller's path. A failed notice costs
		// the export iceberg.cold_rescan_interval, as before.
		if clusterCoordinator != nil {
			tieringManager.SetOnColdRemoved(clusterCoordinator.NoteIcebergColdRemoved)
		}
		// Around every chunk of hot copies a migration releases, and when a
		// replica records a pulled file's move to cold: a cold listing cached
		// before the copy, or a hot glob cached before the release, would
		// otherwise answer for a TTL without the moved file.
		tieringManager.SetOnReadCachesStale(func() {
			queryHandler.InvalidateCachesQuiet()
			if cfg.Query.EnableS3Cache {
				db.ClearHTTPCache()
			}
		})
		// #687: on an edge-sync hub, tiering deletes of hot spoke files must
		// mark their sync receipts first, or the spoke re-uploads duplicates.
		// Wiring this also lifts the migrator's spoke-namespace gate.
		if hubReceiptMarker != nil {
			tieringManager.SetOnHotFilesRemoved(hubInPlaceMarker)
			hubColdTier.Store(tieringManager)
			log.Info().Msg("Tiering hot-file removals wired to edge-sync receipt marking; spoke cold migration enabled")
		}
		log.Info().Msg("Tiering manager wired to query handler for multi-tier queries")

		// Wire tiering manager to databases handler for cold-tier database/measurement listing
		databasesHandler.SetTieringManager(tieringManager)
		log.Info().Msg("Tiering manager wired to databases handler for cold-tier listing")

		// Wire tiering manager to arrow buffer for automatic file registration
		arrowBuffer.SetTieringManager(tieringManager)
		if registrationOutbox != nil {
			// Parked refused files leave the tiering metadata (#1207 S4b).
			registrationOutbox.SetParkingTieringDrop(tieringManager.DeleteFile)
		}
		log.Info().Msg("Tiering manager wired to arrow buffer for auto-registration")

		// The cluster layer's tier recorder is wired where the manager is
		// built, before its startup scan is launched — see that block.

		// Configure DuckDB with cold tier S3 credentials for direct S3 queries
		// This is needed because DuckDB's httpfs extension needs credentials to query S3 directly
		cold := cfg.TieredStorage.Cold
		// Only when the cold backend was built (all three): a cold tier whose
		// construction failed is unusable, and #603's rule is that it is then
		// ABSENT from /health rather than reported by a secret nothing reads
		// through. Queries that need it answer 503 (refuseReadWithoutColdTier).
		coldBuilt := tieringManager.ColdBackend() != nil
		// Configure DuckDB for cold-tier S3 whenever cold tiering targets S3.
		// Empty access/secret keys are valid: ConfigureS3 then provisions a
		// CREDENTIAL_CHAIN secret so IAM roles / IRSA / env credentials work for
		// tiered queries. A half-supplied key pair is rejected by ConfigureS3.
		if coldBuilt && cold.Enabled && cold.Backend == "s3" {
			if err := db.ConfigureS3(&database.S3Config{
				Region:    cold.S3Region,
				Endpoint:  cold.S3Endpoint,
				AccessKey: cold.S3AccessKey,
				SecretKey: cold.S3SecretKey,
				UseSSL:    cold.S3UseSSL,
				PathStyle: cold.S3PathStyle,
				Bucket:    cold.S3Bucket,
				Prefix:    cold.S3Prefix,
			}); err != nil {
				log.Warn().Err(err).Msg("Failed to configure DuckDB with cold tier S3 credentials")
			} else {
				log.Info().Msg("DuckDB configured with cold tier S3 credentials for multi-tier queries")
			}
		}

		// Configure DuckDB for cold-tier Azure (scoped secret, separate from the
		// primary Azure secret). Empty account key → credential chain (managed
		// identity / env). Mirrors the cold-tier S3 path above.
		if coldBuilt && cold.Enabled && cold.Backend == "azure" {
			if err := db.ConfigureAzure(&database.AzureConfig{
				ConnectionString: cold.AzureConnectionString,
				AccountName:      cold.AzureAccountName,
				AccountKey:       cold.AzureAccountKey,
				SASToken:         cold.AzureSASToken,
				Container:        cold.AzureContainer,
				Prefix:           cold.AzurePrefix,
				Endpoint:         cold.AzureEndpoint,
			}); err != nil {
				log.Warn().Err(err).Msg("Failed to configure DuckDB with cold tier Azure credentials")
			} else {
				log.Info().Msg("DuckDB configured with cold tier Azure credentials for multi-tier queries")
			}
		}

		// Cold-tier GCS (#1105): an Arc-managed bearer-token secret from the
		// cold tier's own identity, scoped to its bucket and prefix.
		if coldBuilt && cold.Enabled && cold.Backend == "gcs" {
			if err := db.ConfigureGCS(&database.GCSConfig{
				Bucket:          cold.GCSBucket,
				Prefix:          cold.GCSPrefix,
				CredentialsFile: cold.GCSCredentialsFile,
				Endpoint:        cold.GCSEndpoint,
			}); err != nil {
				log.Warn().Err(err).Msg("Failed to configure DuckDB with cold tier GCS credentials")
			} else {
				log.Info().Msg("DuckDB configured with cold tier GCS credentials for multi-tier queries")
			}
		}
	}
	// delete_after_sync may run from here: the cache invalidator exists and
	// tiering, if on, is wired (its move claim and tier rows are in place).
	spokeDeleteReady.Store(true)

	// Iceberg export, once tiering is set up: with a cold tier, files migrated to it stay in the
	// tables (#939), so the export must see the cold tier from its first pass. Exporting without
	// it would drop every migrated file from the tables, so an unavailable cold tier keeps the
	// export from starting and the tables keep their last snapshot.
	var icebergExportStarted bool // reported by telemetry
	if icebergStart != nil {
		startExport := true
		if cfg.TieredStorage.Enabled && cfg.TieredStorage.Cold.Enabled {
			var cold storage.Backend
			if tieringManager != nil {
				cold = tieringManager.GetBackendForTier(tiering.TierCold)
			}
			if cold == nil {
				startExport = false
				log.Error().Msg("Iceberg export not started: tiered_storage.cold is enabled but the cold tier is unavailable, and exporting without it would drop migrated files from the tables")
			} else if err := wireIcebergCold(icebergWalk, icebergExporter, cold, tieringManager, cfg.Iceberg.ColdRescanInterval); err != nil {
				startExport = false
				log.Error().Err(err).Msg("Iceberg export not started: cannot track the cold tier")
			} else {
				// Every Arc path that changes the cold tier (a tiering cycle, cold retention, a
				// cold DELETE, a database delete) fires this; the export lists cold again.
				tieringManager.SetOnMigrationComplete(func() {
					queryHandler.InvalidateCaches()
					icebergWalk.InvalidateCold("")
				})
				log.Info().Int("cold_rescan_interval_s", cfg.Iceberg.ColdRescanInterval).
					Msg("Iceberg export tracks files migrated to the S3 cold tier")
			}
		}
		if startExport {
			icebergStart()
			icebergExportStarted = true
		} else {
			rehomeHandler.SetExportNotStarted("the Iceberg export is not started on this node: tiered_storage.cold is enabled and the export cannot track the cold tier (the server log has the reason)")
		}
	}
	// #1825: everything a re-home job may need is bound now, or known absent:
	// the Iceberg export above, tiering here. Jobs found at start past their
	// commit are taken up from this point, and new ones accepted.
	if tieringManager != nil {
		rehomeHandler.SetTiering(tieringManager)
	}
	rehomeHandler.Wired()

	// Telemetry starts here, once the Iceberg export above is decided: the
	// first report says whether it started on this node, and a node that
	// exits earlier on a bad configuration reports nothing.
	if telemetryCollector != nil {
		telemetryCollector.SetFeatures(telemetryFeatures(cfg, icebergExportStarted, clusterCoordinator != nil))
		telemetryCollector.Start()
		log.Info().
			Str("instance_id", telemetryCollector.GetInstanceID()).
			Dur("interval", time.Duration(cfg.Telemetry.IntervalSeconds)*time.Second).
			Msg("Telemetry enabled")
	}
	// A node whose cold tier is configured and not running (no licence, or
	// cold storage unreachable at start) would refuse every job's published
	// step, holding each for 15 minutes before it reverts (#1869): it does not
	// take part, so the cluster refuses jobs up front.
	if clusterCoordinator != nil && rehomeCfgInScope && cfg.TieredStorage.Enabled && cfg.TieredStorage.Cold.Enabled &&
		(tieringManager == nil || tieringManager.ColdTierMissing()) {
		clusterCoordinator.SetRehomeInScope(false)
		log.Warn().Msg("Re-home: this node's cold tier is configured but not running (no licence, or cold storage unreachable at start), so it does not take part in moving a file's rows, and no such job starts on the cluster until it does (restart once the cold tier is reachable)")
	}

	// Initialize Backup/Restore (OSS feature — no license required)
	if cfg.Backup.Enabled {
		// Pass the Iceberg catalog path so a catalog the operator moved out of the
		// shared database is still backed up. NewManager ignores it when it
		// resolves to the same file. Only when Iceberg is enabled: otherwise the
		// catalog does not exist and there is nothing to copy.
		icebergCatalogDBPath := ""
		icebergWarehousePath := ""
		if cfg.Iceberg.Enabled {
			icebergCatalogDBPath = cfg.Iceberg.CatalogDBPath
			if icebergCatalogDBPath == "" {
				icebergCatalogDBPath = cfg.Auth.DBPath
			}
			// The warehouse may live outside the storage root, where the data
			// listing cannot see it; the backup manager walks it itself (#637).
			rawWarehouse := cfg.Iceberg.Warehouse
			if rawWarehouse == "" {
				rawWarehouse = iceberg.DefaultWarehouse(storageBackend)
			}
			if p, ok := iceberg.LocalWarehousePath(rawWarehouse); ok {
				icebergWarehousePath = p
			} else if cfg.Storage.Backend != "s3" {
				// An S3 warehouse is inside the storage root (config refuses any other, #939),
				// so the storage listing carries its table metadata like any other object.
				log.Warn().Str("warehouse", rawWarehouse).
					Msg("iceberg.warehouse is not a local path; backups cannot include its table metadata")
			}
		}
		// Backup destinations (#1085 stage B2b-1, a set with per-database
		// routing since B2b-2). A configured target replaces the local
		// directory entirely; with none, BackupPath is the destination exactly
		// as before. config.Load has already validated every target, bounded
		// each key prefix, refused the same database on two targets, and
		// refused an overlap with primary storage, with the cold tier and
		// between any two targets — see
		// config.checkBackupDestinationOverlap, which records what that
		// refusal actually protects against: a backup that re-copies itself
		// every run, and the reconciliation sweep deleting the backups.
		var backupTargets []backup.Target
		for _, name := range cfg.Backup.TargetNamesSorted() {
			t := cfg.Backup.Targets[name]
			keyPrefix, err := t.KeyPrefix()
			if err != nil {
				// Unreachable: validateBackupTargets asks for the same prefix
				// at load and refuses a bad one. Fatal rather than silently
				// reserving no key headroom, which would turn an overlong key
				// from a reported skip into a failed write. Per target, so a
				// routed target with an unusable prefix is as loud as the
				// default one.
				log.Fatal().Err(err).Str("target", t.Name).Msg("Backup target prefix is unusable")
			}
			backupTargets = append(backupTargets, backup.Target{
				Name:      t.Name,
				Spec:      t.BackendSpec(),
				KeyPrefix: keyPrefix,
				Remote:    t.IsRemote(),
			})
		}

		// Backup owner identity (#1085 stage B2b-1). The CLUSTER when
		// clustered — a per-node identity would make every writer failover
		// orphan its own cluster's backups — and a persisted per-instance UUID
		// standalone. Stored BESIDE the shared database, never inside it, so a
		// restore cannot make this instance a continuation of the one the
		// backup came from; see internal/backup/identity.go.
		//
		// A failure here is a warning, not a Fatal: an unidentified instance
		// writes manifests with no owner and reads every manifest as its own,
		// which is exactly the behaviour of every Arc before this change. It
		// must never stop a node from booting.
		backupInstanceID := ""
		if cfg.Cluster.Enabled {
			// TRIMMED, and warned about when empty. This string reaches every
			// manifest and is compared byte-for-byte, so a stray space on one
			// node makes two nodes of one cluster read each other's backups as
			// foreign — and an empty cluster name yields an empty identity,
			// which means "unidentified" and silently disables the filter,
			// where the standalone path at least warns.
			//
			// Note the switch this implies: turning clustering off moves a
			// node from the cluster name to its own minted UUID, so its own
			// earlier backups then read as foreign. They are still listable
			// with include_foreign=true and still restorable; the docs say so.
			backupInstanceID = strings.TrimSpace(cfg.Cluster.ClusterName)
			if backupInstanceID == "" {
				log.Warn().Msg("cluster.enabled is true but cluster.cluster_name is empty: backups will be written without an owner, so every backup at the destination will be listed as this cluster own. Set cluster.cluster_name")
			}
		} else if id, idErr := backup.LoadOrCreateInstanceID(cfg.Auth.DBPath); idErr != nil {
			log.Warn().Err(idErr).Msg("Could not resolve this instance backup identity: backups will be written without an owner and every backup at the destination will be listed as this instance own")
		} else {
			backupInstanceID = id
		}

		// Built once: the ready log below reports its size, and rebuilding it
		// there would walk every target a second time to answer a question
		// this map already answers.
		backupRouting := cfg.Backup.RoutingMap()

		backupManager, err := backup.NewManager(&backup.ManagerConfig{
			DataStorage:            storageBackend,
			BackupPath:             cfg.Backup.LocalPath,
			Targets:                backupTargets,
			DefaultTarget:          cfg.Backup.DefaultTarget,
			Routing:                backupRouting,
			OperationTimeout:       cfg.Backup.OperationTimeout,
			InstanceID:             backupInstanceID,
			SQLiteDBPath:           cfg.Auth.DBPath,
			IcebergCatalogDBPath:   icebergCatalogDBPath,
			IcebergWarehousePath:   icebergWarehousePath,
			IcebergNamespacePrefix: cfg.Iceberg.NamespacePrefix,
			ConfigPath:             cfg.ConfigFile,
			Logger:                 logger.Get("backup"),
		})
		if err != nil {
			// This stays "log and skip the whole backup API", and with a
			// remote target that is still right rather than merely unchanged:
			// neither NewS3Backend nor NewAzureBlobBackend fails on an
			// unreachable store — each probes once with a 10 s timeout and
			// only WARNS (s3.go, azure.go) — so an error here is a
			// configuration or credential-shape failure, which is as loud and
			// as permanent as "the local backup directory is unwritable" was.
			// An unreachable target therefore boots with the API up and
			// reports per operation, which is the required behaviour.
			log.Error().Err(err).Str("target", cfg.Backup.DefaultTarget).Msg("Failed to initialize backup manager")
		} else {
			backupHandler := api.NewBackupHandler(backupManager, authManager, cfg.Backup.OperationTimeout, logger.Get("backup-api"))
			backupHandler.SetWriteCheckBody(writeCheckBody(cfg))
			// Destination write checks (#2080): in the background, so a slow
			// or unreachable bucket cannot hold up the boot; cancelled at
			// shutdown so a clean stop does not read as a failed check. A
			// failure is logged and shown by GET /api/v1/backup/targets; it
			// neither refuses to start nor blocks backups.
			if why := destinationWriteCheckSkip(cfg, licenseHasClustering(licenseClient)); why != "" {
				log.Info().Str("reason", why).Msg("Backup destination write checks skipped at startup")
			} else {
				skip := map[string]bool{}
				for name, t := range cfg.Backup.Targets {
					if !t.StartupWriteCheck {
						skip[name] = true
					}
				}
				wcCtx, wcCancel := context.WithCancel(context.Background())
				shutdownCoordinator.RegisterHook("backup-write-check", func(context.Context) error {
					wcCancel()
					return nil
				}, shutdown.PriorityBuffer)
				backupManager.StartupWriteChecks(wcCtx, skip, writeCheckBody(cfg))
			}
			// Files a restore wrote are read at once, not after the query
			// caches' TTL (#1764).
			backupManager.SetOnDataRestored(queryHandler.InvalidateCaches)
			// A backup or restore and a re-home job keep each other out
			// (#1825).
			backupHandler.SetRehomeBlock(rehomeBlock)
			backupRunning := func() bool {
				p := backupManager.GetProgress()
				return p != nil && p.Status == "running"
			}
			rehomeBackupRunning.Store(&backupRunning)
			// Cluster safety (#1083). Only when the coordinator exists: an
			// interface holding a typed nil *Coordinator is not == nil (#713),
			// and both setters would then keep a pointer whose methods panic.
			// The two hooks are independent of each other and of tiering:
			// clusterCoordinator and tieringManager are each nil in supported
			// modes (OSS standalone, cluster without tiering, standalone with
			// tiering), so each gets its own guard.
			if clusterCoordinator != nil {
				backupHandler.SetCoordinator(clusterCoordinator)
				// The manifest hook only where a Raft manifest exists. Without
				// one (cluster.raft_data_dir unset) GetFileManifest is nil and
				// every manifest write is a silent no-op, and the backup
				// manager must not read that as "nothing is data".
				if clusterCoordinator.HasRaft() {
					backupManager.SetClusterManifest(&backupClusterManifest{coordinator: clusterCoordinator})
				} else {
					log.Warn().Msg("Cluster coordinator has no Raft file manifest: backups run without the manifest cross-check and restores register nothing")
				}
			}
			if icebergExporter != nil {
				// A restore that stages a catalog pauses the export until the
				// restart that applies it (#1813).
				backupManager.SetIcebergExportPauser(icebergExporter)
			}
			if tieringManager != nil {
				backupManager.SetTierRecorder(tieringManager)
				// The known-database check of a scoped backup (#1084) asks
				// the same tier metadata whether a database is fully cold.
				backupManager.SetTierLookup(tieringManager)
				// And the cold-file marker (#1085 stage B3) asks it how many
				// files a backup is NOT carrying, since only hot storage is
				// copied.
				//
				// Note what this does NOT cover, because it is the case where
				// the marker would be most useful. The tiering block above is
				// gated on the LICENCE, not only on cfg.TieredStorage.Enabled,
				// so on a node without it tieringManager is nil, this line is
				// never reached and the field is absent — on a deployment whose
				// files are already out of hot storage and which has stopped
				// migrating. A licence that lapses while the process RUNS keeps
				// reporting, because the manager is already built and only the
				// migration cycle re-checks; it is the restart after a lapse
				// that goes quiet. Fixing that would mean building a tiering
				// MetadataStore (and running its schema) on an unlicensed node,
				// which is the boundary the licence pattern exists to hold, so
				// the behaviour stays and the field doc says so instead.
				backupManager.SetColdCounter(tieringManager)
				// And the cold tier itself (#1086 stage C): the store a backup
				// reads cold objects from and a restore writes them back to.
				// Same licence hole as the counter above — an unlicensed node
				// wires neither, so its backups silently carry no cold data.
				backupManager.SetColdSource(tieringManager)
			}
			backupHandler.RegisterRoutes(server.GetApp())
			// backup_path is logged only when it IS the destination. Logging
			// "./data/backups" beside a configured S3 target would say the
			// backup goes somewhere it does not, and that directory is not
			// even created in that configuration.
			ready := log.Info()
			if len(backupTargets) > 0 {
				names := make([]string, 0, len(backupTargets))
				for _, t := range backupTargets {
					names = append(names, t.Name)
				}
				ready = ready.
					Str("backup_default_target", cfg.Backup.DefaultTarget).
					Strs("backup_targets", names).
					Int("routed_databases", len(backupRouting))
			} else {
				ready = ready.Str("backup_path", cfg.Backup.LocalPath)
			}
			ready.
				Bool("owner_identity", backupInstanceID != "").
				Bool("cluster_gate", clusterCoordinator != nil).
				Bool("tier_recorder", tieringManager != nil).
				Bool("tier_lookup", tieringManager != nil).
				Bool("cold_counter", tieringManager != nil).
				// NOT tieringManager != nil like its neighbours: cold can be
				// configured and disabled, or its backend can have failed to
				// build while tiering is otherwise up, and a startup line
				// claiming a cold source in either case would be the kind of
				// lie that takes an operator a long afternoon.
				Bool("cold_source", tieringManager != nil && tieringManager.ColdBackend() != nil).
				// The file include_config copies and restore_config
				// overwrites (#1466), and whether a config restore could
				// write it at all: never on a cluster node (#1083), and not
				// where the file or its directory is not this process's,
				// such as a package's root-owned /etc/arc.
				Str("config_file", cfg.ConfigFile).
				Bool("config_restore", clusterCoordinator == nil && backupManager.ConfigRestoreBlocker("") == nil).
				Msg("Backup/restore enabled")
			if cfg.ConfigFile == "" {
				log.Warn().Msg("Arc started without a config file: backups do not include a config, and restore_config is refused")
			}
		}
	}

	// Register audit API routes (audit logger initialized earlier, before API routes)
	if auditLogger != nil {
		auditHandler := api.NewAuditHandler(auditLogger, authManager, licenseClient, logger.Get("audit-api"))
		auditHandler.RegisterRoutes(server.GetApp())
	}

	// Mark /ready=503 BEFORE the HTTP listener drain begins so the load
	// balancer (Pattern 2 multi-writer) stops routing new requests here
	// before the listener actually closes. Priority 5 < PriorityHTTPServer=10
	// so this hook fires first.
	//
	// The sleep is load-bearing: shutdown hooks run sequentially with no
	// inter-hook wait, so without it the next hook (http-server, priority
	// 10) would call app.Shutdown() within microseconds — before the LB
	// has had time to poll /ready and observe the 503. The 10-second
	// default matches the typical LB health-check cycle (HAProxy + nginx
	// + Traefik default to ~5-10s polls). Operators with faster or
	// slower polls should configure their LB termination grace
	// accordingly; a future PR may expose this as an env var
	// (ARC_SHUTDOWN_READY_DRAIN_SECONDS) if customers ask.
	//
	// In-flight requests that arrived BEFORE MarkNotReady drain in the
	// http-server hook: they get its grace to complete, after which the
	// queries still running are cancelled (#1644); only NEW requests get
	// rejected by the LB once it observes the 503.
	// Drain grace: 10s in clustered mode gives the LB one poll cycle to
	// observe /ready=503 and stop routing before the listener closes.
	// In standalone mode there's no LB / no peer cluster — the grace
	// just delays every shutdown for no benefit (local dev, integration
	// tests). Skip it entirely. (Gemini PR #463 round 6.)
	readyDrainGrace := 10 * time.Second
	if !cfg.Cluster.Enabled {
		readyDrainGrace = 0
	}
	shutdownCoordinator.RegisterHook("ready-flag-off", func(ctx context.Context) error {
		server.MarkNotReady()
		// At most half of the hooks' remaining share: the HTTP drain after
		// this needs a grace too (#1644). The hooks get 40% of
		// server.shutdown_timeout, so the full 10 s needs 50 s or more; at
		// the default 30 s the LB gets 6 s, less than one 10 s poll cycle.
		grace := readyDrainGraceWithin(ctx, readyDrainGrace)
		if grace == 0 {
			return nil
		}
		// time.NewTimer + defer Stop instead of time.After: if ctx.Done
		// wins the select, time.After would leak the underlying timer
		// until the deadline expires. Bounded leak in a shutdown hook,
		// but using the standard idiom anyway.
		timer := time.NewTimer(grace)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
			// Coordinator timeout — yield immediately so http-server hook
			// can still run within the remaining budget. Better an
			// undrained close than a deadlocked shutdown.
		}
		return nil
	}, 5)

	var flightSQLServer *api.FlightSQLServer
	if cfg.FlightSQL.Enabled {
		flightSQLServer, err = api.NewFlightSQLServer(queryHandler, api.FlightSQLServerConfig{
			Host:        cfg.Server.Host,
			Port:        cfg.FlightSQL.Port,
			TLSEnabled:  cfg.Server.TLSEnabled,
			TLSCertFile: cfg.Server.TLSCertFile,
			TLSKeyFile:  cfg.Server.TLSKeyFile,
			Version:     Version,
			Middleware:  flightSQLMiddleware,
		}, logger.Get("flight-sql"))
		if err != nil {
			log.Fatal().Err(err).Msg("Failed to initialize Flight SQL server")
		}
		// Bound now, served once the HTTP server is up: a port conflict
		// exits before the node reports ready. Like an HTTP start failure,
		// the exit skips the shutdown hooks.
		if err := flightSQLServer.Listen(); err != nil {
			log.Fatal().Err(err).Msg("Failed to start Flight SQL server")
		}
		shutdownCoordinator.RegisterHook("flight-sql-server", func(ctx context.Context) error {
			return flightSQLServer.Shutdown(ctx)
		}, shutdown.PriorityHTTPServer-1)
	}

	// Register HTTP server shutdown hook (first to stop accepting new
	// requests). It drains within ctx's deadline, which is the hooks' share
	// of server.shutdown_timeout (SetComponentReserve above): a grace for
	// in-flight requests, then the queries still running are cancelled and
	// the connections still open are closed (api.Server.ShutdownContext).
	// It used to drain for the whole budget, so one long query left no time
	// for the buffer flush or the WAL close (#1644). The debug-pprof hook
	// (registered earlier in main, same priority) uses srv.Close() instead
	// of Shutdown(ctx) to avoid letting a long /debug/pprof/profile?seconds=N
	// capture starve this hook.
	shutdownCoordinator.RegisterHook("http-server", func(ctx context.Context) error {
		return server.ShutdownContext(ctx, shutdownTimeout)
	}, shutdown.PriorityHTTPServer)

	// Clear credential material that earlier versions could leave in stored
	// error messages (tiering, retention, continuous query and MQTT history,
	// the edge-sync ledger), in every SQLite file that may hold them. After
	// every subsystem has created its tables and before the node is marked
	// ready, so no reader sees the old text. Once per column (credscrub
	// keeps a marker), bounded, never fatal.
	scrubStoredCredentialText(authManager, []string{cfg.Auth.DBPath, cfg.Retention.DBPath, cfg.ContinuousQuery.DBPath}, logger.Get("credscrub"))

	// Mark /ready=200 so the load balancer (Pattern 2 multi-writer) starts
	// routing traffic here. By this point WAL recovery has completed
	// (cmd/arc/main.go:701-724), the Arrow buffer is initialised, the
	// cluster coordinator is up, and all background schedulers are running.
	// In single-writer deployments this is also the signal to Kubernetes
	// readiness probes / any LB doing httpchk that the node is healthy.
	// Every route is registered by now: check that none sits ahead of the
	// audit middleware (#1630). Logged, never fatal.
	if auditMiddleware != nil {
		checkAuditCoverage(server.GetApp(), auditMiddleware, authPublicRoutes, authPublicPrefixes, log.Logger)
	}

	server.MarkReady()

	// Start server
	if err := server.Start(); err != nil {
		log.Fatal().Err(err).Msg("Failed to start HTTP server")
	}
	if flightSQLServer != nil {
		if err := flightSQLServer.Serve(); err != nil {
			log.Fatal().Err(err).Msg("Failed to start Flight SQL server")
		}
	}

	protocol := "HTTP"
	if cfg.Server.TLSEnabled {
		protocol = "HTTPS"
	}
	log.Info().
		Int("port", cfg.Server.Port).
		Str("protocol", protocol).
		Str("version", Version).
		Bool("fips_mode", fips.Enabled()).
		Msg("Arc is ready!")

	// Wait for shutdown signal
	sig := shutdownCoordinator.WaitForSignal()
	log.Info().Str("signal", sig.String()).Msg("Initiating graceful shutdown...")

	// Perform graceful shutdown of all components
	shutdownErr := shutdownCoordinator.Shutdown()
	// The coordinator skips its remaining components once its deadline
	// passes, the compaction wait among them: no compaction child may
	// outlive this process (#1887).
	if compactionManager != nil {
		killLeftoverCycles(compactionManager, log.Logger)
	}
	if err := shutdownErr; err != nil {
		log.Error().Err(err).Msg("Shutdown completed with errors")
		if code := exitCode.Load(); code != 0 {
			os.Exit(int(code))
		}
		os.Exit(1)
	}

	log.Info().Msg("Arc shutdown complete")
	if code := exitCode.Load(); code != 0 {
		log.Warn().Int32("exit_code", code).Msg("Exiting non-zero so the restart policy starts this writer again")
		os.Exit(int(code))
	}
}

// exitCode, when set, is the process exit status after a graceful shutdown.
var exitCode atomic.Int32

// exitCodeInstanceClaimed: another writer took over this writer process's
// batches (stream takeover, #1207). The process must be restarted: its next
// instance is not claimed. A restart policy that restarts only on failure
// (systemd Restart=on-failure, Kubernetes) restarts it.
const exitCodeInstanceClaimed = 3

// scrubStoredCredentialText runs credscrub over each distinct SQLite file in
// paths. The auth database is reached through the auth manager's handle when
// there is one; any other file is opened only if it already exists, since a
// file this node never created holds no old text.
func scrubStoredCredentialText(authManager *auth.AuthManager, paths []string, logger zerolog.Logger) {
	seen := map[string]bool{}
	for _, p := range paths {
		if p == "" || strings.HasPrefix(p, ":memory:") || strings.HasPrefix(p, "file::memory:") {
			continue
		}
		key := p
		if abs, err := filepath.Abs(p); err == nil {
			key = abs
		}
		if seen[key] {
			continue
		}
		seen[key] = true
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		if authManager.SharesDBPath(p) {
			_, _ = credscrub.Run(ctx, authManager.GetDB(), logger)
			cancel()
			continue
		}
		if _, err := os.Stat(p); err != nil {
			cancel()
			continue
		}
		sep := "?"
		if strings.Contains(p, "?") {
			sep = "&"
		}
		db, err := sql.Open("sqlite3", p+sep+"_busy_timeout=5000&_journal_mode=WAL")
		if err != nil {
			logger.Warn().Err(err).Str("path", p).Msg("Could not open a database to clear stored error text")
			cancel()
			continue
		}
		db.SetMaxOpenConns(1)
		_, _ = credscrub.Run(ctx, db, logger)
		cancel()
		_ = db.Close()
	}
}

// sharedSQLiteHandle returns the SQLite handle a feature should use for the
// shared metadata database, preferring the auth manager's existing connection.
//
// Arc keeps auth, audit, tiering and MQTT metadata in one SQLite file
// (cfg.Auth.DBPath). Each additional sql.Open on that file is a separate
// connection pool competing for SQLite's single write lock, so features borrow
// the auth manager's handle whenever there is one.
//
// authManager may legitimately be nil: auth, audit, tiering and MQTT are each
// enabled independently, so a feature can be on while auth is off. In that case
// the caller gets its own handle and owns it — the returned bool reports
// ownership, and only an owner may Close.
func sharedSQLiteHandle(authManager *auth.AuthManager, dbPath string) (db *sql.DB, owned bool, err error) {
	if authManager != nil {
		return authManager.GetDB(), false, nil
	}

	// No auth manager to borrow from, so open a dedicated handle. Everything
	// below mirrors auth.NewAuthManager's setup: with auth disabled nothing
	// else performs it, and this file holds audit logs and tiering metadata.

	// Create the parent directory. sql.Open is lazy — it validates the DSN but
	// does not touch the filesystem — so a missing directory would otherwise
	// surface much later as a confusing "feature disabled" warning from the
	// caller's first query rather than an error here.
	if err := os.MkdirAll(filepath.Dir(dbPath), 0700); err != nil {
		return nil, false, fmt.Errorf("failed to create database directory: %w", err)
	}

	// Pre-create the file 0600. SQLite creates it with the process umask
	// (typically 0644, world-readable) on first write, and the Chmod that
	// normally tightens it lives inside the auth-enabled branch — which by
	// definition has not run here.
	f, err := os.OpenFile(dbPath, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, false, fmt.Errorf("failed to create database file: %w", err)
	}
	f.Close()

	walBase := dbPath
	if resolved, err := filepath.EvalSymlinks(dbPath); err == nil {
		walBase = resolved
	} else {
		log.Warn().Err(err).Str("db_path", dbPath).
			Msg("Could not resolve SQLite DB symlinks; WAL/SHM permissions may not be hardened if the path is a symlink")
	}
	// SQLite creates these siblings lazily on the first write. Pre-create them
	// so a later write cannot create world-readable files under the process
	// umask.
	for _, ext := range []string{"-wal", "-shm"} {
		sidecar := walBase + ext
		sf, err := os.OpenFile(sidecar, os.O_CREATE|os.O_RDWR, 0600)
		if err != nil {
			return nil, false, fmt.Errorf("failed to create database %s: %w", ext, err)
		}
		if err := sf.Close(); err != nil {
			return nil, false, fmt.Errorf("failed to close database %s: %w", ext, err)
		}
		if err := os.Chmod(sidecar, 0600); err != nil {
			return nil, false, fmt.Errorf("failed to set database %s permissions: %w", ext, err)
		}
	}

	db, err = sql.Open("sqlite3", dbPath+"?_journal_mode=WAL&_busy_timeout=5000")
	if err != nil {
		return nil, false, err
	}

	// Fail here rather than leaving a broken handle for the caller to discover
	// on its first query, where the error reads as "feature disabled".
	if err := db.Ping(); err != nil {
		db.Close()
		return nil, false, fmt.Errorf("failed to open database %s: %w", dbPath, err)
	}

	// Tighten the main database even when it predates this handle. The sidecars
	// were pre-created and their modes tightened above, including existing files.
	if err := os.Chmod(dbPath, 0600); err != nil {
		db.Close()
		return nil, false, fmt.Errorf("failed to set database file permissions: %w", err)
	}

	db.SetMaxOpenConns(1) // SQLite has a single writer
	db.SetMaxIdleConns(1)
	db.SetConnMaxLifetime(time.Hour)
	return db, true, nil
}

// icebergPathsChanged is the Iceberg scheduler's RequestReconcilePaths once
// Iceberg export is set up (#1727). The paths that remove, move or rewrite
// data files are wired before the scheduler exists, so they report through
// notifyIcebergPaths, which does nothing while it is unset (Iceberg off).
var icebergPathsChanged atomic.Pointer[func(keys []string)]

// notifyIcebergPaths tells the Iceberg export which storage keys or prefixes
// just changed, so the tables naming them are reconciled now rather than at
// the next timed pass.
func notifyIcebergPaths(keys []string) {
	if fn := icebergPathsChanged.Load(); fn != nil {
		(*fn)(keys)
	}
}

// spokeLocalDeleter deletes a spoke's own copy of a synced file the hub proved
// it holds (edge sync phase 3a, delete_after_sync). A file already gone is
// success; a file whose size differs from the ledger's is kept; spoke tiering's
// move claim keeps it off a file being migrated; the hot tier row goes with
// the file. The agent drops the query caches once per batch afterwards. Not
// ready until startup has wired tiering and the cache invalidator.
func spokeLocalDeleter(backend storage.Backend, tm *atomic.Pointer[tiering.Manager], ready *atomic.Bool) edgesync.LocalDeleter {
	return func(ctx context.Context, path string, wantSize int64) error {
		if !ready.Load() {
			return edgesync.ErrDeleterNotReady
		}
		size, err := backend.StatFile(ctx, path)
		if err != nil {
			return fmt.Errorf("stat: %w", err)
		}
		if size < 0 {
			return nil
		}
		if size != wantSize {
			return fmt.Errorf("%w: local size %d, synced size %d", edgesync.ErrLocalChanged, size, wantSize)
		}
		mgr := tm.Load()
		if mgr != nil {
			release, err := mgr.ClaimForDelete(ctx, path)
			if err != nil {
				return err
			}
			defer release()
		}
		if err := backend.Delete(ctx, path); err != nil {
			if after, serr := backend.StatFile(ctx, path); serr != nil || after >= 0 {
				return fmt.Errorf("delete: %w", err)
			}
		}
		if mgr != nil {
			if err := mgr.DeleteFile(ctx, path); err != nil {
				log.Warn().Err(err).Str("path", path).Msg("delete_after_sync: deleted the local file but not its tier row")
			}
		}
		spokeDeleted.add(path)
		return nil
	}
}

// spokeDeleted collects the paths delete_after_sync removed until its batch
// ends (flushSpokeDeleted, from the AfterDeletes hooks): one Iceberg request
// per batch, not per file, which would commit the table once per file.
var spokeDeleted pathBatch

type pathBatch struct {
	mu    sync.Mutex
	paths []string
}

func (b *pathBatch) add(p string) {
	b.mu.Lock()
	b.paths = append(b.paths, p)
	b.mu.Unlock()
}

func (b *pathBatch) take() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := b.paths
	b.paths = nil
	return out
}

// flushSpokeDeleted reports a finished delete_after_sync batch to the
// Iceberg export (#1727).
func flushSpokeDeleted() {
	if paths := spokeDeleted.take(); len(paths) > 0 {
		notifyIcebergPaths(paths)
	}
}

// coordinatorManifest adapts the cluster coordinator to edgesync.ClusterManifest
// (#1667). The catch-up is bounded short: it runs inside a spoke's reconcile
// or upload request, and a failure only makes the spoke retry.
type coordinatorManifest struct{ c *cluster.Coordinator }

const hubManifestSyncTimeout = 5 * time.Second

func (m coordinatorManifest) Sync(ctx context.Context) error {
	return m.c.SyncManifestWithin(ctx, hubManifestSyncTimeout)
}

func (m coordinatorManifest) Lists(path string) bool {
	_, ok := m.c.GetFileEntry(path)
	return ok
}

// hubCompactedMarker groups storage paths ("{spoke}/{source path}") by spoke
// namespace and applies one HubIndex compacted-mark to each, under a bounded
// context. Any failure is returned, so the caller (compaction keeps its
// manifest, tiering aborts, DELETE reports the file failed) can retry.
func hubCompactedMarker(mark func(ctx context.Context, spokeID string, sourcePaths []string) error, logger zerolog.Logger) func(paths []string) error {
	return func(inputs []string) error {
		byNamespace := make(map[string][]string)
		for _, in := range inputs {
			first, rest, found := strings.Cut(in, "/")
			if !found || first == "" || rest == "" {
				continue
			}
			byNamespace[first] = append(byNamespace[first], rest)
		}
		markCtx, markCancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer markCancel()
		var firstErr error
		for ns, paths := range byNamespace {
			if err := mark(markCtx, ns, paths); err != nil {
				logger.Warn().Err(err).Str("namespace", ns).Int("paths", len(paths)).
					Msg("Could not mark receipts compacted; the caller retries, aborts or reports the file failed")
				if firstErr == nil {
					firstErr = err
				}
			}
		}
		return firstErr
	}
}

// hubRemovalMarkerFor returns a marker that records hub-side removal of
// spoke files with the given reason (#1186, #1666): paths are storage paths,
// "{spoke}/{source path}", grouped by namespace. A path outside any spoke
// namespace costs one indexed probe and matches nothing.
func hubRemovalMarkerFor(idx *edgesync.HubIndex, reason string) func(ctx context.Context, paths []string) error {
	return func(ctx context.Context, paths []string) error {
		byNamespace := make(map[string][]string)
		for _, p := range paths {
			first, rest, found := strings.Cut(p, "/")
			if !found || first == "" || rest == "" {
				continue
			}
			byNamespace[first] = append(byNamespace[first], rest)
		}
		for ns, rest := range byNamespace {
			if err := idx.MarkRemoved(ctx, ns, rest, reason); err != nil {
				return err
			}
		}
		return nil
	}
}

// receivedNamespaces returns a Discoverer namespace excluder backed by the
// hub's spoke registry: on a dual-role (hub+spoke) node, top-level segments
// matching registered spoke IDs are OTHER edges' data held here as a hub,
// and this node's own sync must not forward them upstream (an undocumented,
// unbounded relay otherwise — 2026-08-19 audit M2). A namespace left behind
// by a DELETED registration is not excluded; deleting a registration keeps
// the files deliberately, so document that dual-role operators should keep
// registrations for as long as the data sits in storage.
func receivedNamespaces(registry *edgesync.Registry) func(ctx context.Context) (map[string]struct{}, error) {
	return func(ctx context.Context) (map[string]struct{}, error) {
		spokes, err := registry.List(ctx)
		if err != nil {
			return nil, err
		}
		out := make(map[string]struct{}, len(spokes))
		for _, sp := range spokes {
			out[sp.SpokeID] = struct{}{}
		}
		return out, nil
	}
}

// createWALRecoveryCallback creates a reusable WAL recovery callback function.
// This callback replays recovered WAL records through the ArrowBuffer for re-ingestion.
// storageFoldsNames reports which folds storage applies to names, letter case
// and Unicode normalization, which decides which existing edge-sync spoke IDs
// that collide are refused (#740). Only a local backend applies any; when its
// probe fails the answer is both, so a collision that may be real is refused
// rather than allowed.
func storageFoldsNames(backend storage.Backend, log zerolog.Logger) edgesync.NameFolds {
	if backend.Type() != "local" {
		return edgesync.NameFolds{} // object stores compare keys byte for byte
	}
	local, ok := backend.(interface{ GetBasePath() string })
	if !ok {
		// A local backend whose root cannot be probed: assume the worst.
		log.Warn().Msg("Local storage does not expose its root, so name folding cannot be probed; treating it as folding both")
		return edgesync.AllNameFolds
	}
	folds, err := edgesync.ProbeNameFolding(local.GetBasePath())
	if err != nil {
		log.Warn().Err(err).Msg("Could not tell whether local storage folds name case or Unicode normalization; treating it as folding both, so spoke IDs that collide that way are refused for sync")
	}
	return folds
}

func createWALRecoveryCallback(arrowBuffer *ingest.ArrowBuffer, walLogger zerolog.Logger) wal.RecoveryCallback {
	return func(ctx context.Context, records []map[string]interface{}) error {
		if len(records) == 0 {
			return nil
		}
		for _, rec := range records {
			database, measurement := ingest.WALRowTarget(rec)
			if measurement == "" {
				continue // Skip records without measurement
			}

			// Build columnar record from recovered data: the same columns
			// WALRowsToColumns reads (target keys left out).
			columns := make(map[string][]interface{})
			for key, value := range rec {
				if ingest.IsWALRowTargetKey(rec, key) {
					continue
				}
				columns[key] = []interface{}{value}
			}

			// Replay, not NoWAL: these rows are still in the WAL file (recovery
			// keeps it until the barrier flush succeeds), so a failed flush must
			// not report them lost (#1377). No identity: the entry is untracked.
			if err := arrowBuffer.WriteColumnarDirectReplay(ctx, database, measurement, columns, ""); err != nil {
				walLogger.Error().Err(err).Str("measurement", measurement).Msg("Failed to replay WAL record")
				return err
			}
		}
		walLogger.Info().Int("records", len(records)).Msg("WAL recovery: replayed records")
		return nil
	}
}

// Validate before splitting: a boundary must not hide an invalid mixed-target
// entry or allow an earlier chunk to be accepted before a missing target.
func validateTrackedWALRecoveryRows(records []map[string]interface{}) error {
	_, _, err := ingest.ValidateWALRows(records)
	return err
}

// createTrackedWALRecoveryCallback restores one bounded row batch as a columnar
// buffer write. Its identity covers exactly this batch, allowing a later pass
// to skip durable ranges even if the file-delete barrier did not complete.
func createTrackedWALRecoveryCallback(arrowBuffer *ingest.ArrowBuffer, walLogger zerolog.Logger) wal.TrackedRecoveryCallback {
	return func(ctx context.Context, records []map[string]interface{}, walIdentity string) error {
		if len(records) == 0 {
			return nil
		}

		database, measurement, columns, err := ingest.WALRowsToColumns(records)
		if err != nil {
			return err
		}

		if err := arrowBuffer.WriteColumnarDirectReplay(ctx, database, measurement, columns, walIdentity); err != nil {
			walLogger.Error().Err(err).Str("measurement", measurement).Msg("Failed to replay tracked WAL row entry")
			return err
		}
		walLogger.Info().Int("records", len(records)).Msg("WAL recovery: replayed tracked row entry")
		return nil
	}
}

// createColumnarRecoveryCallback creates a WAL recovery callback for columnar entries
// written via the zero-copy AppendRaw path.
func createColumnarRecoveryCallback(arrowBuffer *ingest.ArrowBuffer, walLogger zerolog.Logger) wal.ColumnarRecoveryCallbackWithTagColumns {
	return func(ctx context.Context, database, measurement string, columns map[string][]interface{}, walIdentity string, tagColumns []string) error {
		if database == "" {
			database = "default"
		}
		// Inherit the replayed entry's identity: a whole entry becomes exactly
		// one buffer write, so a checkpoint for it covers precisely these
		// records. When rows of the entry were already checkpointed by a
		// multi-hour flush (#1492), recovery hands over only the other rows,
		// each range under its own row-range identity, as for split row
		// entries.
		if err := arrowBuffer.WriteColumnarDirectReplayWithTagColumns(ctx, database, measurement, columns, walIdentity, tagColumns); err != nil {
			walLogger.Error().Err(err).Str("database", database).Str("measurement", measurement).Msg("Failed to replay columnar WAL entry")
			return err
		}
		rowCount := 0
		for _, col := range columns {
			rowCount = len(col)
			break
		}
		walLogger.Info().Str("database", database).Str("measurement", measurement).Int("rows", rowCount).Msg("WAL recovery: replayed columnar entry")
		return nil
	}
}

// runCompactSubcommand handles the "compact" subcommand for subprocess-based compaction.
// This is invoked by the parent process to run compaction jobs in isolation,
// ensuring DuckDB memory is fully released when the subprocess exits.
func runCompactSubcommand(args []string) {
	fs := flag.NewFlagSet("compact", flag.ExitOnError)
	jobStdin := fs.Bool("job-stdin", false, "Read job configuration from stdin")
	if err := fs.Parse(args); err != nil {
		fmt.Fprintf(os.Stderr, "error: failed to parse flags: %v\n", err)
		os.Exit(1)
	}

	var configData []byte
	var err error

	if *jobStdin {
		// Read config from stdin (preferred - avoids argument list too long errors)
		configData, err = io.ReadAll(os.Stdin)
		if err != nil {
			fmt.Fprintf(os.Stderr, "error: failed to read config from stdin: %v\n", err)
			os.Exit(1)
		}
	} else {
		// The job carries storage credentials (#1104), so it is read only from
		// stdin, never from argv where any process listing would show it.
		fmt.Fprintln(os.Stderr, "error: --job-stdin flag required")
		os.Exit(1)
	}

	var cfg compaction.SubprocessJobConfig
	if err := json.Unmarshal(configData, &cfg); err != nil {
		fmt.Fprintf(os.Stderr, "error: invalid job config: %v\n", err)
		os.Exit(1)
	}

	// Run compaction job
	result, err := compaction.RunSubprocessJob(&cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}

	// Output result as JSON to stdout for parent process to parse
	if err := json.NewEncoder(os.Stdout).Encode(result); err != nil {
		fmt.Fprintf(os.Stderr, "error: failed to encode result: %v\n", err)
		os.Exit(1)
	}
}

// shutdownFunc adapts a plain func() error to shutdown.Shutdownable, so a
// cleanup step can be ordered among components rather than hooks. The
// coordinator runs every hook before any component, so ordering a step
// relative to a registered component (e.g. after the arrow-buffer flush at
// PriorityBuffer) requires registering it as a component too.
type shutdownFunc func() error

func (f shutdownFunc) Close() error { return f() }

// coldGCSField returns v when this node will build a GCS cold tier
// (tiering on, cold on, backend gcs), else "". A leftover gcs_bucket must not
// load httpfs at boot (an air-gapped host may not have it cached), widen the
// allowlist or turn the file cache on.
func coldGCSField(cfg *config.Config, v string) string {
	ts := cfg.TieredStorage
	if !ts.Enabled || !ts.Cold.Enabled || ts.Cold.Backend != "gcs" {
		return ""
	}
	return v
}

// licenseHasClustering mirrors the cluster block's licence gate.
func licenseHasClustering(lc *license.Client) bool {
	if lc == nil {
		return false
	}
	lic := lc.GetLicense()
	return lic != nil && lic.HasFeature(license.FeatureClustering)
}

// completionDirFor is the compaction completion-manifest directory of a
// cluster node, "" outside a cluster. Every cluster node gets one, whatever
// its storage: until #1207 only replication did, so on shared storage no
// watcher ran and compaction never updated the cluster manifest (outputs
// unregistered, consumed inputs still listed). An explicit
// compaction.completion_dir wins over {temp_directory}/.completion/pending.
func completionDirFor(cfg *config.Config) string {
	if !cfg.Cluster.Enabled {
		return ""
	}
	if cfg.Compaction.CompletionDir != "" {
		return cfg.Compaction.CompletionDir
	}
	return filepath.Join(cfg.Compaction.TempDirectory, ".completion", "pending")
}

// newRegistrationOutbox builds the outbox that announces this node's flushed
// files to the cluster manifest (#1206, #1209), or returns nil where nothing
// would ever drain it: no cluster, no clustering licence, or no Raft manifest.
// Also nil on a role that cannot ingest: a reader or compactor WAL holds only
// entries received from a writer before #888, and announcing their flushes
// would spread duplicate rows to every node.
func newRegistrationOutbox(cfg *config.Config, clusteringLicensed bool, logger zerolog.Logger) *cluster.RegistrationOutbox {
	if !cfg.Cluster.Enabled || cfg.Cluster.RaftDataDir == "" || !clusteringLicensed {
		return nil
	}
	if !cluster.ParseRole(cfg.Cluster.Role).GetCapabilities().CanIngest {
		return nil
	}
	r, err := cluster.NewRegistrationOutbox(cfg.Cluster.RaftDataDir, cfg.Cluster.ClusterName, logger)
	if err != nil {
		logger.Error().Err(err).Msg("Failed to open the file registration journal; files flushed before the cluster is up are not announced, and later ones go through a registrar that does not retry")
		return nil
	}
	return r
}

// walRecoveryAfterPreBarrier, when set, runs in the periodic WAL recovery pass
// right after its pre-barrier. Nil in every build Arc ships: only the
// test-only build tag arc_seam_1938 (seam_1938_pass_pause.go) sets it, to
// pause a pass in a binary run of #1938's W3 window.
var walRecoveryAfterPreBarrier func()

// The coordinator is what a DELETE asks to flush the other nodes (#1265).
var _ api.PeerFlusher = (*cluster.Coordinator)(nil)

// noWALDeleteFlusher is the ingest buffer of a node without a WAL as a
// DELETE's flush sees it. A DELETE refuses while an earlier flush failure is
// outstanding because those rows wait for WAL recovery, which would bring
// them back after it. Without a WAL there is no recovery: the rows of a
// failed flush are gone, and the latch, which only recovery clears, would
// refuse every DELETE on this node, and in shared storage on every node,
// until a restart. So FlushFailureState reports neither reason; its
// generation is still the buffer's, so a flush failing between that read and
// the DELETE's flush refuses the DELETE (#1938), as one failing during the
// flush always did.
type noWALDeleteFlusher struct{ *ingest.ArrowBuffer }

func (f noWALDeleteFlusher) FlushFailureState() (flushFailed, recoveryPending bool, generation uint64) {
	_, _, generation = f.ArrowBuffer.FlushFailureState()
	return false, false, generation
}

// deleteFlusher is the buffer a DELETE flushes before it scans.
func deleteFlusher(buffer *ingest.ArrowBuffer, walWriter *wal.Writer) cluster.DeleteScopeFlusher {
	if walWriter == nil {
		return noWALDeleteFlusher{buffer}
	}
	return buffer
}

// walCoverageHold returns the registration hold source for the WAL (#1207
// S4c), or nil on a node without a registration outbox.
func walCoverageHold(outbox *cluster.RegistrationOutbox) func() wal.CoverageHold {
	if outbox == nil {
		return nil
	}
	return outbox.CoverageHold
}

// walAckTimeout maps wal.ack_timeout_seconds to WriterConfig.AckTimeout: 0
// in the config is "no bound", which the writer spells as a negative value
// (its own zero means the default).
func walAckTimeout(seconds int) time.Duration {
	if seconds <= 0 {
		return -1
	}
	return time.Duration(seconds) * time.Second
}

// enableWALCoverage turns on ingest coverage ids (#1207) where they can be used:
// cluster.wal_coverage on a Pattern-1 node (local storage) that writes a WAL
// and announces its files through the journaled registration outbox. Before
// recovery, so replayed entries keep their coverage.
func enableWALCoverage(cfg *config.Config, buffer *ingest.ArrowBuffer, walWriter *wal.Writer, outbox *cluster.RegistrationOutbox, logger zerolog.Logger) {
	if !cfg.Cluster.WALCoverage {
		return
	}
	switch {
	case cfg.Cluster.SharedStorageMode:
		logger.Warn().Msg("cluster.wal_coverage is for local-storage clusters; ignored with shared storage")
		return
	case walWriter == nil:
		logger.Warn().Msg("cluster.wal_coverage needs the WAL; ignored with the WAL disabled")
		return
	case outbox == nil:
		logger.Warn().Msg("cluster.wal_coverage needs a clustered writer with its registration journal; ignored")
		return
	}
	if err := buffer.EnableCoverage(); err != nil {
		logger.Warn().Err(err).Msg("cluster.wal_coverage could not be enabled")
	}
}

// The registrar must stop after ArrowBuffer finishes its final writes
// (PriorityBuffer), but before WAL cleanup and the cluster coordinator stop.
func registerFileRegistrarShutdown(coordinator *shutdown.Coordinator, stop func()) {
	coordinator.Register("file-registrar", shutdownFunc(func() error {
		stop()
		return nil
	}), shutdown.PriorityBuffer+1)
}

// The cluster coordinator owns Raft. It must stop after the file registrar
// has drained (so the final flush's files land in the manifest) and after the
// tick-driven schedulers that ask it whether they may run — those are hooks
// at PriorityScheduler and so already stopped, and compaction's running cycle
// is waited for by an earlier component (priorityCompactionWait, #1887), as
// is the completion watcher's final drain. Registered as a component for
// the first reason: every hook runs before any component, so a hook here
// would have stopped Raft before the buffer flushed (#1014).
func registerClusterCoordinatorShutdown(coordinator *shutdown.Coordinator, stop func() error) {
	coordinator.Register("cluster-coordinator", shutdownFunc(stop), shutdown.PriorityCompaction)
}

// Tiering stops at the same priority as the cluster coordinator and must be
// registered AFTER it: the coordinator's delete drain reports unlinks the
// tiering drainer applies, and sortComponentsByPriority is stable. Also a
// component because the final arrow-buffer flush records its files through
// tiering's SQLite handle, which this step closes when it owns it.
func registerTieringShutdown(coordinator *shutdown.Coordinator, stop func() error) {
	coordinator.Register("tiering", shutdownFunc(stop), shutdown.PriorityCompaction)
}

// registerTieringColdBackendShutdown closes the separately constructed cold
// storage backend after tiering has stopped using it.
func registerTieringColdBackendShutdown(coordinator *shutdown.Coordinator, backend storage.Backend) {
	if backend != nil {
		coordinator.Register("tiering-cold-storage", backend, shutdown.PriorityStorage)
	}
}

// tieringManifestAdapter implements tiering.ManifestCoordinator over the
// cluster coordinator the way retention builds its manifest deletes
// (internal/api/retention.go): JSON DeleteFilePayload ops in one batch,
// applied on the leader or forwarded to it. Lives in main.go so tiering has
// no compile-time dependency on the cluster or raft packages.
type tieringManifestAdapter struct {
	coordinator *cluster.Coordinator
	logger      zerolog.Logger
}

func (a *tieringManifestAdapter) DeleteFilesFromManifest(ctx context.Context, paths []string, reason string) error {
	ops := make([]clusterraft.BatchFileOp, 0, len(paths))
	for _, p := range paths {
		payload, err := json.Marshal(clusterraft.DeleteFilePayload{Path: p, Reason: reason})
		if err != nil {
			return fmt.Errorf("marshal manifest delete for %q: %w", p, err)
		}
		ops = append(ops, clusterraft.BatchFileOp{Type: clusterraft.CommandDeleteFile, Payload: payload})
	}
	// A leader election mid-cycle is ordinary, and the forward path reports
	// it at once rather than waiting one out, so retry briefly — four
	// attempts, 1 s + 2 s + 4 s apart, about 7 s — before treating it as the
	// quorum loss the migrator stops on. A rejection that carries a Raft
	// apply code is not retried: quorum loss is not transient.
	err := tiering.RetryTransient(ctx, 4, time.Second, func() error {
		return a.coordinator.BatchFileOpsInManifestContext(ctx, ops)
	}, func(err error) bool {
		return errors.Is(err, cluster.ErrNoLeaderKnown) || errors.Is(err, cluster.ErrLeaderUnreachable)
	})
	if err != nil && clusterraft.IsManifestChanged(err) {
		// A file of the batch was taken by a compaction or a re-home job
		// between the migrator's check and this proposal (#1869): the
		// migrator drops it and proposes the rest again.
		return fmt.Errorf("%w: %v", tiering.ErrManifestChanged, err)
	}
	if err != nil {
		a.logger.Error().Err(err).
			Int("count", len(ops)).
			Str("reason", reason).
			Bool("manifest_apply", errors.Is(err, clusterraft.ErrManifestApply)).
			Msg("Failed to remove tiered files from the cluster manifest")
	}
	return err
}

func (a *tieringManifestAdapter) ManifestEntriesByDatabase(database string) []string {
	entries := a.coordinator.GetFileManifestByDatabase(database)
	paths := make([]string, 0, len(entries))
	for _, entry := range entries {
		if entry != nil {
			paths = append(paths, entry.Path)
		}
	}
	return paths
}

// HasRewriteSibling: the migrator leaves a file a DELETE replaced (the
// manifest lists another member of its rewrite family instead) out of cold.
func (a *tieringManifestAdapter) HasRewriteSibling(path string) bool {
	return a.coordinator.HasRewriteSibling(path)
}

var _ tiering.RewriteSiblingChecker = (*tieringManifestAdapter)(nil)

// The cluster's cold mark (#1552): tiering raises it before every cold write
// and seeds it from a cold listing.
func (a *tieringManifestAdapter) ColdWrite(ctx context.Context, marks map[string]int32, write func() error) error {
	return a.coordinator.ColdWrite(ctx, marks, write)
}

func (a *tieringManifestAdapter) ColdMarkSeedState() (fenced, seeded bool) {
	return a.coordinator.ColdMarkSeedState()
}

func (a *tieringManifestAdapter) SeedColdMarks(ctx context.Context, marks map[string]int32, backend string) error {
	return a.coordinator.SeedColdMarks(ctx, marks, backend)
}

var _ tiering.ColdMarker = (*tieringManifestAdapter)(nil)

// ColdMarkBackend: the cold store the cluster's cold mark was seeded from,
// which a reader compares with its own before retiring cold rows (#1563).
func (a *tieringManifestAdapter) ColdMarkBackend() (backend string, seeded, conflict bool) {
	return a.coordinator.ColdMarkBackend()
}

var _ tiering.ColdStoreIdentity = (*tieringManifestAdapter)(nil)

func (a *tieringManifestAdapter) CompactionOwns(path string) bool {
	return a.coordinator.CompactionOwns(path)
}

func (a *tieringManifestAdapter) ManifestEntry(path string) (int64, bool) {
	entry, ok := a.coordinator.GetFileEntry(path)
	if !ok || entry == nil {
		return 0, false
	}
	return entry.SizeBytes, true
}

// writerClusterGate implements scheduler.WriterGate (satisfies both
// scheduler.RetentionClusterGate and scheduler.CQClusterGate aliases) and
// tiering.ClusterGate. Only the primary writer node runs scheduled
// mutations (retention, CQ, tiering migration) to prevent duplicate writes.
// Lives in main.go to avoid a compile-time dependency between the
// scheduler/tiering and cluster packages.
type writerClusterGate struct {
	coordinator *cluster.Coordinator
}

func newWriterClusterGate(c *cluster.Coordinator) *writerClusterGate {
	return &writerClusterGate{coordinator: c}
}

func (g *writerClusterGate) IsPrimaryWriter() bool {
	return g.coordinator.IsPrimaryWriter()
}

func (g *writerClusterGate) Role() string {
	return string(g.coordinator.GetRole())
}

// compactionClusterGate implements compaction.ClusterGate. When the
// coordinator has a compactor failover manager (Phase 5), it checks the
// FSM's active compactor lease instead of the static role. When failover
// is not configured (no coordinator, or coordinator without failover),
// it falls back to the static role check from Phase 4.
//
// This type sits in main.go so the compaction package has no compile-time
// dependency on the cluster package.
type compactionClusterGate struct {
	role         cluster.NodeRole
	capabilities cluster.RoleCapabilities
	// coordinator is non-nil when clustering is enabled. When the
	// coordinator has a compactor failover manager, CanCompact checks
	// the FSM lease instead of the static role.
	coordinator *cluster.Coordinator
}

func newCompactionClusterGate(roleString string) *compactionClusterGate {
	role := cluster.ParseRole(roleString)
	return &compactionClusterGate{
		role:         role,
		capabilities: role.GetCapabilities(),
	}
}

// setCoordinator enables the dynamic FSM lease check for Phase 5 failover.
// Called after the coordinator is created and started.
func (g *compactionClusterGate) setCoordinator(c *cluster.Coordinator) {
	g.coordinator = c
}

// CanCompact reports whether this node should run compaction.
//
// Phase 5 (failover enabled): checks the FSM's active compactor lease.
// Phase 4 (no failover): checks the static role capability.
func (g *compactionClusterGate) CanCompact() bool {
	if g.coordinator != nil && g.coordinator.GetActiveCompactorID() != "" {
		// Failover system is active — use the FSM lease.
		return g.coordinator.IsActiveCompactor()
	}
	// No failover or no lease assigned yet — fall back to static role.
	return g.capabilities.CanCompact
}

// LeaseHolder implements api.CompactionGate (#1152): the node ID holding the
// compactor lease, or "" when this cluster manages no lease — no coordinator,
// or compactor failover never assigned one (cluster.failover_enabled defaults
// to false). The trigger endpoint needs the distinction because CanCompact is
// false for two reasons with different remedies: a lease held elsewhere, which
// the operator can move, versus a static-role refusal with no lease to move.
func (g *compactionClusterGate) LeaseHolder() string {
	if g.coordinator == nil {
		return ""
	}
	return g.coordinator.GetActiveCompactorID()
}

// CompactionPauseReason implements the scheduler's optional pauseReporter
// (#1087): the cluster-wide compaction pause in force, or "" when compaction
// is not paused or there is no coordinator. Deliberately NOT folded into
// CanCompact: Scheduler.Start treats a false CanCompact as permanent role
// gating and never arms cron, so a node that took the compactor lease during
// a pause would stay idle after the resume.
func (g *compactionClusterGate) CompactionPauseReason() string {
	if g.coordinator == nil {
		return ""
	}
	return g.coordinator.CompactionPauseReason()
}

// Role returns the node's role string for log messages.
func (g *compactionClusterGate) Role() string {
	return string(g.role)
}

// icebergWarehouseURI is the warehouse the exporter is given: the storage root
// when unset, so table metadata lands alongside the data (file:// for local;
// s3://bucket/prefix for object storage), and a bare path as the file:// URI
// of its absolute directory, so new tables get file:// locations (#1616).
// Tables created before keep the bare locations in their catalog rows, which
// the exporter resolves too.
func icebergWarehouseURI(configured string, backend storage.Backend) string {
	warehouse := configured
	if warehouse == "" {
		warehouse = iceberg.DefaultWarehouse(backend)
	}
	return iceberg.NormalizeLocalWarehouse(warehouse)
}

// icebergWriterGate adapts the compaction cluster gate to iceberg.WriterGate: the Iceberg
// reconciler is a singleton writer-only operation, so it runs where compaction runs (the
// active compactor). In OSS the compaction gate is nil, so the adapter is not constructed and
// the reconciler runs unconditionally (single node).
type icebergWriterGate struct{ inner compaction.ClusterGate }

func (g icebergWriterGate) CanRun() bool { return g.inner.CanCompact() }

// icebergLeaseGate is the shared-storage Iceberg gate: only the node holding the compactor
// lease exports, and no node does while no lease is assigned (see its use for why).
type icebergLeaseGate struct{ c *cluster.Coordinator }

func (g icebergLeaseGate) CanRun() bool { return g.c.IsActiveCompactor() }

// reconciliationClusterGate implements reconciliation.Gate. The two halves
// of a reconcile run (storage scan, manifest sweep) have different gating
// rules depending on the storage backend topology:
//
//   - Shared storage (S3, Azure, MinIO): one node sweeps the bucket. Both
//     halves gate on IsActiveCompactor — reuses the failover-managed
//     compactor lease as a single-sweeper election with no new state.
//     Without compactor failover nothing assigns or moves that lease, so
//     unless one is already held no node reconciles;
//     reconciliationStartupWarnings says so at startup.
//     Shared is decided from the BUILT backend (cluster.IsSharedObjectStore),
//     the predicate the pending-registration publisher uses, never from the
//     config spelling: a string list missed "azblob" and ran every node of
//     such a cluster as BackendLocal against the one container.
//   - Local storage: every node walks its own disk against the full
//     manifest; inside the reconciler the per-file OriginNodeID scopes
//     only the orphan-manifest direction to entries this node originated.
//     BatchFileOpsInManifest leader-forwards on its own, so the storage
//     scan is always allowed; the manifest sweep is held until file
//     replication has converged on this node (#959): a node restored with
//     an empty data disk is still pulling back the files it originated,
//     and until it has them the sweep would see them missing and propose
//     their deletion — which every other node would then carry out on its
//     replica. The hold is armed only when the catch-up walker runs, since
//     with it disabled readiness would never be reached (the query gate
//     follows the same rule); the reconciler reports a held sweep as
//     manifest_sweep_held and runs the storage half regardless.
//
// This type lives in main.go so the reconciliation package has no
// compile-time dependency on the cluster package.
type reconciliationClusterGate struct {
	coordinator reconciliationGateCoordinator
	shared      bool // the built backend is a shared object store — one-node-sweeps semantics
	// holdSweepUntilCaughtUp arms the local-storage manifest-sweep hold:
	// file replication and its catch-up walker are both enabled.
	holdSweepUntilCaughtUp bool
}

// reconciliationGateCoordinator is what the gate needs from the cluster
// coordinator, kept narrow so the gate can be tested with a fake.
type reconciliationGateCoordinator interface {
	IsActiveCompactor() bool
	ReplicationReady() bool
	GetRole() cluster.NodeRole
}

func newReconciliationClusterGate(c reconciliationGateCoordinator, shared, replicationEnabled, catchUpEnabled bool) *reconciliationClusterGate {
	return &reconciliationClusterGate{
		coordinator:            c,
		shared:                 shared,
		holdSweepUntilCaughtUp: !shared && replicationEnabled && catchUpEnabled,
	}
}

// newReconciliationTopology builds the reconciler's gate and backend kind from
// the storage backend main.go actually constructed. Both come from one
// decision so the gate and the reconciler can never disagree about whether
// the store is shared.
func newReconciliationTopology(c reconciliationGateCoordinator, backend storage.Backend, replicationEnabled, catchUpEnabled bool) (*reconciliationClusterGate, reconciliation.BackendKind) {
	shared := cluster.IsSharedObjectStore(backend)
	kind := reconciliation.BackendLocal
	if shared {
		kind = reconciliation.BackendShared
	}
	return newReconciliationClusterGate(c, shared, replicationEnabled, catchUpEnabled), kind
}

// reconciliationStartupWarnings lists what an operator must know about how
// this node's reconciler is gated. The scheduler logs a gated tick only at
// Debug, so a configuration that can never run has to be named here.
func reconciliationStartupWarnings(shared, replicationEnabled, catchUpEnabled, hasCompactorFailover bool) []string {
	var out []string
	if shared && !hasCompactorFailover {
		out = append(out, "reconciliation is enabled on shared storage, where it runs only on the node holding the compactor lease, and this node runs no compactor failover to assign or move that lease. Unless a lease is already held from an earlier failover-enabled run, no node will reconcile. Compactor failover needs cluster.failover_enabled, a Raft data directory and the writer_failover licence feature.")
	}
	if !shared && replicationEnabled && !catchUpEnabled {
		out = append(out, "cluster.replication_catchup_enabled=false: the reconciler's orphan-manifest sweep is not held until file replication has converged on this node, and a node restored with an empty data disk does not pull back the files it originated. Keep reconciliation in dry run after such a restore, or re-enable the catch-up walker.")
	}
	return out
}

func (g *reconciliationClusterGate) ShouldRunStorageScan() bool {
	if g.shared {
		return g.coordinator.IsActiveCompactor()
	}
	return true
}

func (g *reconciliationClusterGate) ShouldRunManifestSweep() bool {
	if g.shared {
		return g.coordinator.IsActiveCompactor()
	}
	if g.holdSweepUntilCaughtUp {
		return g.coordinator.ReplicationReady()
	}
	return true
}

func (g *reconciliationClusterGate) Role() string {
	return string(g.coordinator.GetRole())
}

// backupClusterManifest adapts the cluster coordinator to backup.ClusterManifest
// (#1083). internal/backup cannot import internal/cluster, so the Raft types
// are mapped here: a ManifestFile becomes a raft.FileEntry stamped with this
// node as origin and the hot tier, and both directions go through one batched
// Raft entry per call. The backup manager chunks by count and bytes before
// calling (its caps mirror the file registrar's), because this node is
// routinely a Raft follower whose batches are forwarded inside a 1 MiB frame;
// TestBackupClusterManifest_ChunksFitTheForwardFrame pins that fit.
//
// Wired only when the coordinator has a Raft manifest (HasRaft). Every write
// here still checks, because BatchFileOpsInManifestContext reports success
// without one and a restore must not believe its files were registered.
type backupClusterManifest struct {
	coordinator *cluster.Coordinator
}

// StagedOutputKey and CompactionOwns: committed object-store compactions
// (#1207 d2a2b), see backup.StagedOutputs.
func (b *backupClusterManifest) StagedOutputKey(path string) (string, bool) {
	return b.coordinator.StagedOutputKey(path)
}

func (b *backupClusterManifest) CompactionOwns(path string) bool {
	return b.coordinator.CompactionOwns(path)
}

// errNoRaftManifest is returned by every write when the coordinator has no
// Raft manifest, instead of the coordinator's own nil-success.
var errNoRaftManifest = errors.New("cluster coordinator has no Raft file manifest (cluster.raft_data_dir unset)")

// Retry budget for a manifest batch refused only because no leader is known
// or reachable (an election in progress). The file registrar's drain retries
// the same errors for its shutdown budget; a restore has longer, since the
// alternative is aborting a run of thousands of files over a few seconds of
// leader election. Permanent refusals (no quorum, a rejected command) return
// at once.
const (
	backupManifestRetryBudget = 15 * time.Second
	backupManifestRetryDelay  = 250 * time.Millisecond
)

// Sync blocks until this node's FSM has caught up with the leader.
func (b *backupClusterManifest) Sync(ctx context.Context) error {
	if !b.coordinator.HasRaft() {
		return errNoRaftManifest
	}
	return b.coordinator.SyncManifest(ctx)
}

// LocalNodeID is the origin stamped on every entry BatchRegister builds.
func (b *backupClusterManifest) LocalNodeID() string {
	return b.coordinator.LocalNodeID()
}

// PauseCompaction takes the cluster-wide compaction pause for a restore
// (#1087). The coordinator handle satisfies backup.CompactionPause; a nil
// interface is returned on error so the manager never holds a typed nil.
func (b *backupClusterManifest) PauseCompaction(ctx context.Context, reason string) (backup.CompactionPause, error) {
	if !b.coordinator.HasRaft() {
		return nil, errNoRaftManifest
	}
	h, err := b.coordinator.PauseCompaction(ctx, reason)
	if err != nil {
		return nil, err
	}
	return h, nil
}

// newCompactionQuiescer builds the hook the coordinator runs on this node
// when a cluster-wide compaction pause lands (#1087). It returns once no
// compaction cycle is running and the completion watcher has no
// sources_deleted manifest left to commit, polling every 250 ms; the cycle
// stops at its next batch boundary on its own (the pause gate) and the
// watcher keeps applying during the pause, which is the drain. It returns an
// error when ctx ends or when the pause ends before this node quiesced, so
// the coordinator does not ack a pause that is no longer in force.
//
// Once no cycle is running no subprocess is alive (the cycle finalizer waits
// for every worker, each waits for its subprocess), so an output_written
// manifest still pending at that point is stuck: its subprocess died between
// the two commit phases and nothing advances it. It is logged with its job
// IDs and does not hold the ack: the watcher will not delete its inputs from
// the manifest, so it cannot race the restore.
//
// manager and watcher may each be nil (compaction disabled; the watcher is
// built only with replication): a node with neither quiesces at once. When
// expectWatcher is true (this node runs compaction with replication, so its
// commits go through a watcher) and the watcher is nil, its construction
// failed: the node then NEVER reports idle, because nothing can tell whether
// a phase-2 commit is pending, and the restore times out naming it.
// quiescerCluster is the coordinator's side of the quiescer.
type quiescerCluster interface {
	CompactionPaused() bool
	FinalizingCompactions() int
}

func newCompactionQuiescer(coordinator quiescerCluster, manager *compaction.Manager, watcher *compaction.CompletionWatcher, expectWatcher bool, logger zerolog.Logger) func(ctx context.Context) error {
	return func(ctx context.Context) error {
		if expectWatcher && watcher == nil {
			return errors.New("compaction completion watcher not available on this node, so its pending compaction commits cannot be checked; the node will not acknowledge the pause")
		}
		ticker := time.NewTicker(250 * time.Millisecond)
		defer ticker.Stop()
		warnedStuck := false
		for {
			if coordinator != nil && !coordinator.CompactionPaused() {
				return errors.New("the compaction pause ended before this node quiesced")
			}
			idle := manager == nil || !manager.IsCycleRunning()
			// A committed object-store compaction drains through the pause:
			// its finisher deletes input objects a restore may bring back
			// (#1207 d2a2b). Any node's job counts, its compactor may be gone.
			if idle && coordinator != nil && coordinator.FinalizingCompactions() > 0 {
				idle = false
			}
			if idle {
				if w := watcher; w != nil {
					sourcesDeleted, outputWritten, err := w.PendingCommits()
					if err != nil {
						return fmt.Errorf("could not read the pending compaction commits: %w", err)
					}
					if sourcesDeleted > 0 {
						idle = false
					} else if len(outputWritten) > 0 && !warnedStuck {
						warnedStuck = true
						logger.Warn().
							Strs("job_ids", outputWritten).
							Msg("Compaction completion manifests are stuck at output_written with no cycle running: their subprocess ended between the two commit phases, nothing advances them and the inputs they name stay registered. They do not hold up the compaction pause")
					}
				}
			}
			if idle {
				return nil
			}
			select {
			case <-ctx.Done():
				detail := "a compaction cycle is still running"
				if manager == nil || !manager.IsCycleRunning() {
					detail = "sources_deleted completion manifests are still pending"
					if coordinator != nil && coordinator.FinalizingCompactions() > 0 {
						detail = "committed compactions are still being finished"
					}
				}
				return fmt.Errorf("compaction did not quiesce before the deadline (%s): %w", detail, ctx.Err())
			case <-ticker.C:
			}
		}
	}
}

// ManifestFiles returns the hot data-file entries of the manifest, one FSM
// read. Cold entries are left out: tiering removes a migrated file's entry
// today, so there should be none, but one that did appear would be reported
// by the backup as a file this node lacks, which it does not — the file moved.
func (b *backupClusterManifest) ManifestFiles() []backup.ManifestFile {
	entries := b.coordinator.GetFileManifest()
	out := make([]backup.ManifestFile, 0, len(entries))
	for _, e := range entries {
		// Cold entries stay OUT, and this filter is load-bearing for the cold
		// backup walk (#1086 stage C) as well as for the reason below.
		// crossCheckManifest treats this set as the authority on what is
		// registered data; a cold entry appearing here would make it hold back
		// or re-delete the very files the cold walk exists to carry. Cold files
		// are enumerated from the cold store and reconciled against tier rows
		// instead, and they are deliberately never registered in the Raft
		// manifest. Do not "fix" the cold walk by letting cold entries through
		// here.
		if e == nil || e.Tier == "cold" {
			continue
		}
		out = append(out, backup.ManifestFile{
			Path:          e.Path,
			SHA256:        e.SHA256,
			SizeBytes:     e.SizeBytes,
			Database:      e.Database,
			Measurement:   e.Measurement,
			PartitionTime: e.PartitionTime,
			CreatedAt:     e.CreatedAt,
		})
	}
	return out
}

// BatchRegister applies one batch of register operations. Every path is
// validated here first, because the FSM refuses the WHOLE batch for one bad
// path and would name none of them; a refusal here names the path so the
// restore's report is actionable. CreatedAt comes from the sidecar (the
// manifest entry the backup saw, or the backup time on a standalone source)
// and is never zero: the FSM refuses a zero created_at rather than fill it in,
// since time.Now inside Apply would diverge replicas.
//
// Registering a path the manifest already lists is not a no-op: the FSM fires
// its registration callback on every register (one enqueue and a stat per
// peer), and a changed SHA fires the content-change callback too, so since
// #907 every peer re-pulls that file from this node.
func (b *backupClusterManifest) BatchRegister(ctx context.Context, files []backup.ManifestFile) error {
	if !b.coordinator.HasRaft() {
		return errNoRaftManifest
	}
	ops, err := buildRegisterOps(files, b.coordinator.LocalNodeID())
	if err != nil {
		return err
	}
	return applyManifestBatchWithRetry(ctx, func(ctx context.Context) error {
		return b.coordinator.BatchFileOpsInManifestContext(ctx, ops)
	}, backupManifestRetryBudget, backupManifestRetryDelay)
}

// buildRegisterOps maps sidecar rows onto register operations stamped with
// originNodeID. Pure, so the frame-fit test can size what the manager sends.
func buildRegisterOps(files []backup.ManifestFile, originNodeID string) ([]clusterraft.BatchFileOp, error) {
	ops := make([]clusterraft.BatchFileOp, 0, len(files))
	for _, f := range files {
		if err := clusterraft.ValidateManifestPath(f.Path); err != nil {
			return nil, fmt.Errorf("register %s: the cluster manifest refuses the path: %w", f.Path, err)
		}
		createdAt := f.CreatedAt
		if createdAt.IsZero() {
			createdAt = time.Now().UTC()
		}
		payload, err := json.Marshal(clusterraft.RegisterFilePayload{File: clusterraft.FileEntry{
			Path:          f.Path,
			SHA256:        f.SHA256,
			SizeBytes:     f.SizeBytes,
			Database:      f.Database,
			Measurement:   f.Measurement,
			PartitionTime: f.PartitionTime,
			OriginNodeID:  originNodeID,
			Tier:          "hot",
			CreatedAt:     createdAt,
		}})
		if err != nil {
			return nil, fmt.Errorf("register %s: marshal payload: %w", f.Path, err)
		}
		ops = append(ops, clusterraft.BatchFileOp{Type: clusterraft.CommandRegisterFile, Payload: payload})
	}
	return ops, nil
}

// BatchDelete applies one batch of delete operations stamped with reason. On
// a local backend the coordinator's FSM delete callback hands each path to the
// local-delete workers on every node; on a shared backend that callback takes
// no action and the backup manager removes the objects itself, after this
// returns (manifest before storage).
func (b *backupClusterManifest) BatchDelete(ctx context.Context, paths []string, reason string) error {
	if !b.coordinator.HasRaft() {
		return errNoRaftManifest
	}
	ops := make([]clusterraft.BatchFileOp, 0, len(paths))
	for _, p := range paths {
		payload, err := json.Marshal(clusterraft.DeleteFilePayload{Path: p, Reason: reason})
		if err != nil {
			return fmt.Errorf("delete %s: marshal payload: %w", p, err)
		}
		ops = append(ops, clusterraft.BatchFileOp{Type: clusterraft.CommandDeleteFile, Payload: payload})
	}
	return applyManifestBatchWithRetry(ctx, func(ctx context.Context) error {
		return b.coordinator.BatchFileOpsInManifestContext(ctx, ops)
	}, backupManifestRetryBudget, backupManifestRetryDelay)
}

// applyManifestBatchWithRetry runs apply, retrying for up to budget (and
// while ctx lives) when the refusal is only that no leader is known or
// reachable, as file_registrar.go's drain does. Any other error, including
// a quorum loss, returns at once; the last transient error is returned when
// the budget runs out.
func applyManifestBatchWithRetry(ctx context.Context, apply func(context.Context) error, budget, delay time.Duration) error {
	deadline := time.Now().Add(budget)
	for {
		err := apply(ctx)
		if err == nil || !cluster.IsTransientLeaderError(err) {
			return err
		}
		if ctx.Err() != nil || !time.Now().Before(deadline) {
			return err
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return err
		case <-timer.C:
		}
	}
}

// edgeSyncHoldPath keeps a cluster node's stale-local sweep away from a path
// edge sync is about to register (#1071); nil without a coordinator.
func edgeSyncHoldPath(c *cluster.Coordinator) func(string) func() {
	if c == nil {
		return nil
	}
	return func(path string) func() { return c.HoldLocalPaths([]string{path}) }
}

// edgeSyncHoldPaths is edgeSyncHoldPath for a whole bundle import.
func edgeSyncHoldPaths(c *cluster.Coordinator) func([]string) func() {
	if c == nil {
		return nil
	}
	return c.HoldLocalPaths
}

// tierColdCheck answers whether tiering records path as cold on this node; a
// metadata error answers cold, so callers leave the path alone.
func tierColdCheck(get func(ctx context.Context, path string) (*tiering.FileMetadata, error)) func(context.Context, string) bool {
	return func(ctx context.Context, path string) bool {
		f, err := get(ctx, path)
		return err != nil || (f != nil && f.Tier == tiering.TierCold)
	}
}

// clusterOpenCompactions adapts the cluster coordinator to api.OpenCompactions.
type clusterOpenCompactions struct{ c *cluster.Coordinator }

func (o clusterOpenCompactions) ExcludedFor(ctx context.Context, prefix string) []string {
	return o.c.OpenExcludedFor(ctx, prefix)
}
func (o clusterOpenCompactions) ExcludedForStrict(ctx context.Context, prefix string) ([]string, error) {
	return o.c.OpenExcludedForStrict(ctx, prefix)
}
func (o clusterOpenCompactions) Open(prefix string) bool { return o.c.OpenAny(prefix) }
func (o clusterOpenCompactions) Generation() uint64      { return o.c.OpenGeneration() }

// wireIcebergCold gives the Iceberg export the S3 cold tier (#939): the source lists it next to
// the primary, asking tiering's tier record which copy is current for a key on both tiers, and the
// exporter registers cold files under their cold URIs.
func wireIcebergCold(src *iceberg.StorageWalkSource, exp *iceberg.Exporter, cold storage.Backend, tm *tiering.Manager, rescanSeconds int) error {
	meta := tm.GetMetadata()
	isCold := func(ctx context.Context, key string) (bool, error) {
		f, err := meta.GetFile(ctx, key)
		if err != nil {
			return false, err
		}
		return f != nil && f.Tier == tiering.TierCold, nil
	}
	if err := src.SetColdTier(cold, isCold, time.Duration(rescanSeconds)*time.Second); err != nil {
		return err
	}
	return exp.SetColdTier(cold)
}

// telemetryInstanceID is the telemetry id to send (#1885): the configured one
// (already a canonical UUID), or "" for the id file. On a cluster with a
// node id it is derived per node (UUIDv5 of the node id under the configured
// UUID): one value set in a multi-replica template would otherwise make every
// replica one instance, and a StatefulSet's node ids are stable.
func telemetryInstanceID(configured string, clusterEnabled bool, nodeID string) string {
	// nodeID comes from telemetryNodeName: cluster.node_id, or the host name.
	if configured == "" || !clusterEnabled || strings.TrimSpace(nodeID) == "" {
		return configured
	}
	ns, err := uuid.Parse(configured)
	if err != nil {
		return configured // config validated it; not reached
	}
	return uuid.NewSHA1(ns, []byte(strings.TrimSpace(nodeID))).String()
}

// telemetryNodeName is the per-node name telemetryInstanceID derives from:
// cluster.node_id when set, otherwise the host name, which is stable on a
// StatefulSet pod and on a VM. The coordinator fills in a node id only later,
// and its fallback includes the PID, which changes on every restart.
func telemetryNodeName(nodeID string) string {
	if n := strings.TrimSpace(nodeID); n != "" {
		return n
	}
	h, _ := os.Hostname()
	return h
}
