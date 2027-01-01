package config

import (
	"fmt"
	"github.com/google/uuid"
	"math"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/basekick-labs/arc/internal/fips"
	"github.com/basekick-labs/arc/internal/storage"
	"github.com/basekick-labs/arc/internal/syscpu"
	"github.com/basekick-labs/arc/internal/sysmem"
	"github.com/spf13/viper"
)

// LoadWarning is a load-time advisory: a value Arc accepts and keeps, but
// whose effect an operator is unlikely to have intended. Collected rather than
// logged because config.Load has no logger and must stay testable without one;
// cmd/arc/main.go emits them once, immediately after Load returns.
type LoadWarning struct {
	Key     string // the configuration key, as an operator spells it
	Value   string // the configured value, verbatim; a placeholder when the value is a secret (auth.bootstrap_token)
	Message string // what the hazard is and what to do
}

// DefaultMaxPayloadSize is server.max_payload_size when unset, or set to 0.
const DefaultMaxPayloadSize = "1GB"

var memoryLimitRe = regexp.MustCompile(`^\d+(\.\d+)?\s*(B|KB|MB|GB|TB|%)?$`)

// Config holds all configuration for Arc
type Config struct {
	// Warnings are load-time advisories about accepted values (see
	// LoadWarning). Emitted by cmd/arc/main.go right after Load; never fatal.
	Warnings []LoadWarning
	// ConfigFile is the config file Load read, as an absolute path (viper's
	// ConfigFileUsed), or "" when none was found and Arc runs on defaults and
	// environment variables. Backup's include_config and restore_config use
	// it (#1466): the file is found through a search path, so "arc.toml"
	// relative to the working directory is not it.
	ConfigFile      string
	Server          ServerConfig
	FlightSQL       FlightSQLConfig
	Database        DatabaseConfig
	Storage         StorageConfig
	Iceberg         IcebergConfig
	Ingest          IngestConfig
	Cache           CacheConfig
	Log             LogConfig
	Auth            AuthConfig
	Compaction      CompactionConfig
	EdgeSync        EdgeSyncConfig
	WAL             WALConfig
	Telemetry       TelemetryConfig
	Delete          DeleteConfig
	Retention       RetentionConfig
	ContinuousQuery ContinuousQueryConfig
	Metrics         MetricsConfig
	MQTT            MQTTConfig
	License         LicenseConfig
	Scheduler       SchedulerConfig
	Cluster         ClusterConfig
	Query           QueryConfig
	TieredStorage   TieredStorageConfig
	AuditLog        AuditLogConfig
	Backup          BackupConfig
	Governance      GovernanceConfig
	QueryManagement QueryManagementConfig
	Reconciliation  ReconciliationConfig
}

type ServerConfig struct {
	Host            string
	Port            int
	ReadTimeout     int
	WriteTimeout    int
	IdleTimeout     int // Connection idle timeout in seconds
	ShutdownTimeout int // Graceful shutdown timeout in seconds
	// StorageCredentialsFailReady: /ready returns 503 while any storage tier's
	// credential state is "expired" (#603) or "unavailable" (a GCS tier whose
	// credentials were never resolved, #1105). Default false — recycling on
	// credential expiry is an operator policy; recommended for reader pools.
	StorageCredentialsFailReady bool
	// MaxPayloadSize is the largest request body, in bytes (the HTTP body
	// limit). MessagePack also caps its decompressed body at it, and
	// Prometheus Remote Write its decoded body and the label bytes its
	// samples repeat (at most 100MB); line protocol and TLE their
	// decompressed body (at most 100MB, #2030). A configured 0 is replaced
	// by DefaultMaxPayloadSize.
	MaxPayloadSize int64
	// MaxUnauthenticatedPayloadSize is server.max_unauthenticated_payload_size
	// in bytes: how much of the body of a request whose headers carry no
	// valid credential the HTTP server reads before refusing it (#2031).
	// 0 (the default) is off: every body is read whole, up to MaxPayloadSize,
	// before authentication, as before the key existed. Applied only with
	// auth enabled (cmd/arc/main.go).
	MaxUnauthenticatedPayloadSize int64
	// MaxConnections is server.max_connections: the most connections the
	// HTTP server serves at once (fasthttp's Server.Concurrency). Over it,
	// a plain-HTTP connection is answered 503 and closed, a TLS one closed.
	// 0 (the default) derives the cap from the open-file limit at startup,
	// leaving a reserve for Arc's own files (api.DeriveMaxConnections, #2093);
	// where there is no limit to read, it is fasthttp's 262144. Explicit
	// values are used as set (#2089).
	MaxConnections int
	// TLS Configuration
	TLSEnabled  bool   // Enable HTTPS/TLS
	TLSCertFile string // Path to TLS certificate file (PEM format)
	TLSKeyFile  string // Path to TLS private key file (PEM format)
}

type FlightSQLConfig struct {
	Enabled bool
	Port    int
}

type DatabaseConfig struct {
	MaxConnections int
	MemoryLimit    string
	// MemoryLimitFromCgroup is the cgroup memory limit MemoryLimit was derived
	// from when database.memory_limit was unset (#1367), or 0 when MemoryLimit
	// is the operator's value or DuckDB's own default applies. Startup logs it.
	MemoryLimitFromCgroup uint64
	ThreadCount           int
	EnableWAL             bool
	// Extensions are DuckDB extensions to install and load before external
	// access is locked down. database.New accepts only the names in
	// database.SupportedExtensionNames (#440).
	Extensions []string
	// TempDirectory is where DuckDB writes query spill files (HASH_GROUP_BY
	// overflow, large sorts, joins). Should be on local fast storage. Files
	// here are NOT durable state; orphans from a crashed previous run are
	// swept at startup. Empty leaves DuckDB's default behavior (CWD-relative).
	TempDirectory string
	// ArcxExtensionPath is the absolute path to the arcx.duckdb_extension
	// binary. Empty disables the loader. Arc Enterprise only — gated by
	// licenseClient.CanUseArcx() before this value reaches the DB layer.
	ArcxExtensionPath string
	// PreserveInsertionOrder controls DuckDB's preserve_insertion_order
	// setting. false (the default) lets DuckDB reorder results of queries
	// without an ORDER BY, which can reduce memory usage and unlock
	// parallelism on large un-ordered materializations. Queries with an
	// explicit ORDER BY are unaffected either way. Set true to restore
	// pre-26.09.1 behavior where un-ordered SELECTs return rows in
	// file/insertion order.
	PreserveInsertionOrder bool
	// ExternalFileCache controls DuckDB's file cache
	// (enable_external_file_cache), which keeps blocks of every file DuckDB
	// has read, including files compaction has since deleted, until
	// memory_limit forces them out (#1372). "auto" (the default) turns it off
	// on a node whose data is all on local disk, where the OS page cache
	// already holds those blocks, and keeps it on a node that may read S3 or
	// Azure, where it is the remote read cache. "true" and "false" force it.
	ExternalFileCache string
	// AllocatorBackgroundThreads is database.allocator_background_threads
	// (#2032, default true): run DuckDB's jemalloc background purge thread,
	// so memory a query freed returns to the OS within seconds instead of
	// staying resident. Linux only; false is DuckDB's own default.
	AllocatorBackgroundThreads bool
}

type StorageConfig struct {
	Backend   string
	LocalPath string
	// S3/MinIO configuration
	S3Bucket    string
	S3Region    string
	S3Endpoint  string // Custom endpoint for MinIO (e.g., "http://localhost:9000")
	S3AccessKey string // AWS access key (or use AWS_ACCESS_KEY_ID env var)
	S3SecretKey string // AWS secret key (or use AWS_SECRET_ACCESS_KEY env var)
	S3UseSSL    bool   // HTTPS for an S3 endpoint written without a scheme (#2039)
	S3PathStyle bool   // Use path-style addressing (required for MinIO)
	S3Prefix    string // Path prefix within the bucket (e.g., "instances/abc123/")
	// S3CACertFile is storage.s3_ca_cert_file (#2045): a PEM bundle, the only
	// roots the store's S3 clients and DuckDB's S3 queries trust. Absolute
	// after Load; "" when unset or when the primary is not S3.
	S3CACertFile string
	// StartupWriteCheck is storage.startup_write_check (#2079, default true):
	// write, read back and delete a probe object at startup, on the primary
	// store and the cold tier, so a store Arc cannot write to is found at
	// boot rather than at the first flush.
	StartupWriteCheck bool
	// Azure Blob Storage configuration
	AzureConnectionString   string // Connection string (simplest auth method)
	AzureAccountName        string // Storage account name
	AzureAccountKey         string // Storage account key
	AzureSASToken           string // SAS token for scoped access
	AzureContainer          string // Container name
	AzurePrefix             string // Blob-name prefix within the container (e.g., "instances/abc123/")
	AzureEndpoint           string // Custom endpoint (for Azurite testing)
	AzureUseManagedIdentity bool   // Use managed identity (Azure-hosted deployments)
	// Google Cloud Storage (#1105). Authenticates with a service-account key
	// file when GCSCredentialsFile is set, else Application Default
	// Credentials (GOOGLE_APPLICATION_CREDENTIALS, gcloud ADC, or the metadata
	// server: GCE, GKE Workload Identity, Cloud Run).
	GCSBucket          string // Bucket name
	GCSPrefix          string // Object-name prefix within the bucket (e.g., "instances/abc123/")
	GCSCredentialsFile string // Service-account key file path (optional)
	GCSEndpoint        string // https endpoint override, e.g. Private Service Connect (optional)
}

type IngestConfig struct {
	MaxBufferSize         int      // Max records before flush
	MaxBufferAgeMS        int      // Max age in milliseconds before flush
	Compression           string   // Parquet compression: snappy, gzip, zstd
	UseDictionary         bool     // Dictionary-encode string/binary columns at ingest (default false: compaction re-encodes anyway; see setDefaults)
	NumericDictionary     bool     // With UseDictionary, also dictionary-encode numeric/timestamp columns (pre-26.09.1 behavior; costs hashing+boxing per value)
	WriteStatistics       bool     // Write Parquet statistics. The time column keeps its min/max when false (#1754)
	DataPageVersion       string   // Parquet data page version: 1.0 or 2.0
	MaxRowGroupRows       int      // Rows per Parquet row group at ingest (default 524288, free on the sustained benchmark; 0 = one row group per flush; 1..1023 and negatives rejected by Load)
	WritePageIndex        bool     // Write the Parquet page index at ingest (default false: no reader yet, cost grows with row-group count). Offset index always; column index only where statistics exist (every column with write_statistics, the time column alone without) and fit the stats size cap
	FlushWorkers          int      // Number of workers for async flush (default: 2x CPU, min 8, max 64)
	FlushQueueSize        int      // Capacity of flush task queue (default: 4x workers, min 100)
	ShardCount            int      // Number of buffer shards for lock distribution (default: 32)
	SortKeys              []string // Per-measurement sort keys: "measurement:col1,col2,time"
	DefaultSortKeys       string   // Default sort keys for measurements not in SortKeys
	FlushTimeoutSeconds   int      // Timeout per file of a flush: its storage write, schema registration and WAL checkpoint, and separately its tiering record (default: 30s; <= 0 means 30s). Not a cap on the whole flush (#1692, #1933).
	DecimalColumns        []string // Per-measurement decimal columns: "measurement:col=precision,scale;col2=p,s"
	DefaultDecimalColumns string   // Default decimal columns for unmapped measurements
	// ImportWriteConcurrency is how many bulk imports (/api/v1/import/lp,
	// csv, parquet) write at once on this node (#1429). 0 = auto: as many
	// as fit an eighth of the memory limit at one import allowance each,
	// at most the CPUs Arc runs on, at least 1. An explicit value (at most
	// 1024) is used as is, without the memory calculation.
	ImportWriteConcurrency int
	// ImportQueueTimeoutMS is how long an import waits for a write slot
	// before it is refused with 503 and nothing written (#1429). 0 = until a
	// slot frees: the server does not see a client that gives up.
	ImportQueueTimeoutMS int
	// MaxImportSize is ingest.max_import_size in bytes (#2030): the most an
	// uploaded import file (/api/v1/import/*) may be, and what a gzipped line
	// protocol or TLE import decodes to. The upload itself is also bounded by
	// server.max_payload_size (the HTTP body limit), and a gzipped TLE import,
	// parsed whole, decodes to at most it as well. Default 500MB; 1MB-64GB.
	MaxImportSize int64
	// MaxBufferedBytes is ingest.max_buffered_bytes resolved to bytes (#1468):
	// once the rows held for flushing (arc_buffer_bytes_buffered) reach it, new
	// write requests are refused with a retryable 503. 0 = off (the default),
	// unless MaxBufferedBytesAuto ("auto"), which the buffer resolves against
	// the memory limit it detects.
	MaxBufferedBytes     int64
	MaxBufferedBytesAuto bool
	// MaxWriteBytesInFlight is ingest.max_write_bytes_in_flight resolved to
	// bytes (#2031): the decoded body bytes of live HTTP writes (line
	// protocol, MessagePack, Prometheus remote write, TLE) being parsed and
	// buffered at once on this node (and decoded, when a body states its
	// decoded size). A write that would pass it
	// waits up to WriteAdmissionWaitMS, then is refused with a retryable 503.
	// 0 = off (the default), unless MaxWriteBytesInFlightAuto ("auto"), which
	// resolves against the memory limit the buffer detects.
	MaxWriteBytesInFlight     int64
	MaxWriteBytesInFlightAuto bool
	// WriteAdmissionWaitMS is how long a write waits for room under
	// MaxWriteBytesInFlight before its 503 (#2031). 0 = refused at once.
	// At most MaxWriteAdmissionWaitMS.
	WriteAdmissionWaitMS int
	// WaitVisibleEnabled lets a MessagePack or line-protocol write carry
	// x-arc-wait: visible and be answered once its rows are visible to a
	// query on this node, at most 20 s later (#1759). false (the default):
	// such a request is refused with 403 and nothing written. Standalone
	// only: on a cluster the header is refused with 400.
	WaitVisibleEnabled bool
	// WaitVisibleMinIntervalMS bounds how often such a write may flush a
	// measurement early to shorten its wait (#1759): at most once per
	// interval per measurement, and only while the flush pipeline has spare
	// capacity; otherwise the write waits for its rows' age or size flush.
	// In [MinWaitVisibleMinIntervalMS, MaxWaitVisibleMinIntervalMS].
	WaitVisibleMinIntervalMS int
}

// minIcebergIngestExportInterval is the shortest iceberg.ingest_export_interval
// other than 0 (off), in seconds.
const minIcebergIngestExportInterval = 5

// maxIcebergIngestExportConcurrency bounds iceberg.ingest_export_concurrency.
// Each append at once is a goroutine with a few storage requests in flight,
// the footers of its new files in memory (a few MiB for a large append, 64
// MiB at most) and a turn on the catalog's single SQLite connection.
const maxIcebergIngestExportConcurrency = 32

// maxIcebergExportLagTableSeries bounds iceberg.export_lag_table_series: each
// table is two labelled series on /metrics.
const maxIcebergExportLagTableSeries = 1000

// maxIcebergReconcileConcurrency bounds iceberg.reconcile_concurrency. A
// pass is heavier than an append: it lists the measurement, can read
// thousands of footers, and prunes and sweeps. The passes that run at once
// share 16 storage reads in flight (footers and existence checks) and the
// 64 MiB of footers one pass alone may hold; their listings, metadata reads
// and commits are not bounded together.
const maxIcebergReconcileConcurrency = 16

// icebergMinVersionSpan is the least iceberg.min_version_age, in seconds:
// how long a published version of an Iceberg table must stay on disk after
// the next one is published. It has to outlast whatever still names the older
// version: a reader between resolving a version and opening it, and Glue,
// which keeps naming the older one after a failed update until its retry
// (iceberg.glue.sync_interval, default 60 s). So: that interval plus a minute
// with Glue on, and never under 120 s. The 120 is a margin, not a measured
// limit: no reader was observed opening a version that long after resolving
// it.
func icebergMinVersionSpan(glueEnabled bool, glueSyncInterval int) int {
	span := 120
	if glueEnabled && glueSyncInterval+60 > span {
		span = glueSyncInterval + 60
	}
	return span
}

// minMaxBufferedBytes is the smallest explicit ingest.max_buffered_bytes: a
// limit below one ordinary request refuses every write once anything is
// buffered.
const minMaxBufferedBytes = 1 << 20

// DefaultMaxImportSize is ingest.max_import_size when unset (#2030).
const DefaultMaxImportSize = "500MB"

// maxMaxImportSize bounds ingest.max_import_size: 64GB.
const maxMaxImportSize = 64 << 30

// DefaultWriteAdmissionWaitMS is ingest.write_admission_wait_ms when unset.
const DefaultWriteAdmissionWaitMS = 1000

// MaxWriteAdmissionWaitMS bounds ingest.write_admission_wait_ms (#2031). A
// waiting write holds its whole request body, and a write forwarded from
// another node is sent once under cluster.write_forward_timeout_ms (default
// 60 s): a wait near that turns a retryable 503 into the forwarder's "may
// have been written" 504.
const MaxWriteAdmissionWaitMS = 10000

type CacheConfig struct {
	Enabled    bool
	MaxSizeMB  int
	DefaultTTL int
}

type LogConfig struct {
	Level  string
	Format string
}

type AuthConfig struct {
	Enabled        bool
	DBPath         string // SQLite database path (shared with WAL, retention, etc.)
	CacheTTL       int    // Token cache TTL in seconds
	MaxCacheSize   int    // Maximum number of cached tokens
	BootstrapToken string // Pre-set admin token value (env: ARC_AUTH_BOOTSTRAP_TOKEN). Used on first run instead of generating a random token.
	ForceBootstrap bool   // Add a recovery admin token without removing existing tokens (env: ARC_AUTH_FORCE_BOOTSTRAP). Recovery path when locked out.
	// PlatformToken is the value of the arc-platform admin token, applied at
	// every start and protected from the API (env: ARC_AUTH_PLATFORM_TOKEN,
	// #2028): the credential a managed host keeps for a standalone instance.
	// Standalone only, environment only (refused in the config file). Empty =
	// off.
	PlatformToken string
	// MetricsPublic serves /metrics and /api/v1/metrics without a token
	// while auth is on (env: ARC_AUTH_METRICS_PUBLIC). Off by default: they
	// then need a valid token, read-only included.
	MetricsPublic bool
}

type CompactionConfig struct {
	Enabled                   bool          // Enable compaction
	HourlySchedule            string        // Cron schedule for hourly compaction (default: "5 * * * *")
	DailySchedule             string        // Cron schedule for daily compaction (default: "0 3 * * *")
	HourlyEnabled             bool          // Enable hourly tier
	DailyEnabled              bool          // Enable daily tier
	HourlyMinAgeHours         int           // Minimum age for hourly compaction (default: 1)
	HourlyMinFiles            int           // Per-hour uncompacted-file floor (default: 10; independent of flush cadence)
	DailyMinAgeHours          int           // Minimum age for daily compaction (default: 24)
	DailyMinFiles             int           // Minimum files for daily compaction (default: 12)
	DailySkipFileAgeCheckDays int           // Skip file creation time check for partitions older than N days (default: 7)
	MaxConcurrent             int           // Max concurrent compaction jobs (default: 2)
	CycleTimeout              time.Duration // Maximum duration of one compaction cycle (default: 30m)
	// ExcludeDatabases lists databases that scheduled compaction cycles and
	// unscoped manual triggers skip during candidate discovery. An
	// explicitly scoped trigger (?database=X) bypasses the list — naming a
	// database is operator intent. Names match exactly and case-sensitively;
	// a hub excludes received spoke data as "spoke/db". (default: empty)
	ExcludeDatabases []string
	TempDirectory    string // Temporary directory for compaction files (default: ./data/compaction)

	// MemoryLimit is the DuckDB memory limit applied to EACH compaction
	// subprocess. Empty (the default) means auto-derive: an operator-set
	// database.memory_limit divided by max_concurrent, so worst-case compaction
	// memory stays at roughly one database.memory_limit regardless of
	// concurrency; with database.memory_limit unset or derived by Arc under a
	// cgroup (#1367), detected memory * 0.8 / (max_concurrent + 1). Before this
	// key existed, each subprocess inherited the FULL database.memory_limit —
	// with the default max_concurrent of 2, compaction alone could reach 2x
	// the configured limit on top of the main process's DuckDB, which is
	// exactly the RSS spike operators saw during backfill catch-up cycles.
	// Accepts absolute sizes ("8GB", "512MB"). Percent forms are rejected:
	// DuckDB's SET memory_limit does not support them, and the subprocess
	// only warns on a failed SET, which would leave it silently unbounded.
	MemoryLimit string

	// Threads is the DuckDB thread count for EACH compaction subprocess.
	// 0 (the default) means auto: EffectiveCores divided by max(2,
	// max_concurrent), with a minimum of 1. EffectiveCores reflects the CPUs
	// available to this process; it does not distinguish a quota, cpuset, or
	// GOMAXPROCS setting. The default max_concurrent of 2 preserves the previous
	// half-core value, while higher concurrency divides the thread cap across
	// subprocesses (#1037).
	//
	// Whatever value this ends up with is then subject to the licence cap in
	// cmd/arc/main.go#applyLicenseCoreLimits (#1036) — the AUTO value included,
	// not only an explicit one, because Load resolves this sentinel to a
	// positive number before that runs. The cap applies on a core-limited
	// licence only; applyLicenseCoreLimits returns early when MaxCores <= 0.
	//
	// Before this key existed, each subprocess used DuckDB's own default,
	// which could allow concurrent jobs to saturate the machine and starve
	// ingest. Sort and scan buffers also scale with threads, so this bounds
	// memory.
	Threads int

	// MaxFilesPerBatch bounds how many files a single compaction job feeds to
	// one DuckDB read_parquet() call; larger partitions are split into that
	// many batches, each producing its own output file. DuckDB can segfault
	// when a single call spans too many files, which is why this bound exists.
	//
	// This is a file-count bound, not a byte bound — compacted output size
	// tracks input file size, which follows the ingest buffer settings.
	// Deployments syncing compacted files over constrained or intermittent
	// links may lower it to get smaller, independently-transferable outputs,
	// at the cost of more compaction jobs (and, in cluster mode,
	// proportionally more Raft manifest entries) per partition.
	//
	// Valid range is [2, 500]; out-of-range values fall back to the default
	// with a startup warning. 1 is explicitly not usable — the adaptive retry
	// in compaction rejects batches below 2 files. (default: 30)
	MaxFilesPerBatch int

	// RefuseMisfiledInputs: a compaction job reads each input's time range
	// and compacts nothing when one holds rows outside the hour or day of
	// the directory it sits in; that file is then left out of later jobs
	// (#1825). false merges such a file with its neighbours, as before: the
	// output then holds rows of two days, which the Iceberg export leaves
	// out of its table. (default: true)
	RefuseMisfiledInputs bool

	// Phase 4: completion-manifest watcher tunables. The watcher polls
	// {temp_directory}/.completion/pending on a 1s default interval
	// looking for compaction jobs that finished and need their outputs
	// registered in the Raft manifest. Operators can tighten the poll
	// rate if they need faster visibility of compacted files in readers,
	// or loosen it to reduce filesystem churn. See compaction/watcher.go.
	CompletionWatcherIntervalMS int    // Watcher poll interval in milliseconds (default: 1000)
	CompletionDir               string // Override the watcher directory (default: "" = {temp_directory}/.completion/pending)
	CompletionOrphanTimeoutMS   int    // Sweep "writing_output" manifests older than this on startup (default: 600000 = 10min)
}

// EdgeSyncConfig configures the hub side of edge-to-cloud sync (#569).
//
// A "hub" is a central Arc that receives immutable Parquet files pushed by
// "spokes" — edge Arc instances in vehicles, factories, or forward
// deployments. Only the receive side is configured here; a spoke needs no
// server-side configuration at all.
type EdgeSyncConfig struct {
	// Enabled mounts the hub receive endpoints. Off by default: an Arc that
	// is not acting as a hub must not expose a remotely-writable surface.
	Enabled bool

	// HubID names this hub. It is bound into every request's HMAC, so a
	// request minted for a different hub — even by a spoke that legitimately
	// syncs to both — is rejected here. Required when Enabled.
	HubID string

	// MaxFileBytes caps a single upload.
	//
	// This is a DoS control, not a tuning knob. The Fiber app runs with
	// StreamRequestBody=false (see api/server.go), so fasthttp buffers the
	// WHOLE body in memory before routing — which means before any
	// authentication runs. Under the global server.max_payload_size default
	// of 1GB, anyone who can merely reach the port could pin 1GB of hub
	// memory per connection without holding a token or a spoke secret.
	//
	// The handler rejects on Content-Length before the body is consumed, so
	// this bound is enforced ahead of that buffering rather than after it.
	// server.max_unauthenticated_payload_size, when set, also refuses a
	// request without a valid token before its body is read (#2031).
	// Default 512MiB, comfortably above a compacted Parquet file
	// (compaction.max_files_per_batch keeps those well below it).
	MaxFileBytes int64

	// Spoke is the push side: this Arc instance sending its files to a hub.
	//
	// Separate from the hub keys above because an Arc can be a hub, a spoke,
	// both, or neither, and the two roles share no settings. A flat block
	// would leave an operator unable to tell which keys apply to their
	// deployment.
	Spoke EdgeSyncSpokeConfig

	// MaxReconcileEntries caps one batch-discovery request.
	//
	// The design wants a spoke's whole pending set in one round-trip, but the
	// request body is buffered before authentication (see MaxFileBytes), so an
	// unbounded batch is a pre-auth memory claim. Capping and letting the
	// spoke page keeps what matters — discovery costs O(batches), not
	// O(files) — while bounding the exposure. Default 10,000 entries (~2MB).
	MaxReconcileEntries int

	// CompactReceivedNamespaces lets the hub's own compaction process the
	// spoke namespaces it received (#619): registered spoke IDs expand into
	// {spoke}/{db} pseudo-databases in every compaction cycle, and consumed
	// receipts are marked so the sync protocol keeps answering "present".
	// Default true. False preserves the raw per-file layout (forensics,
	// external tooling over the received files).
	CompactReceivedNamespaces bool

	// StagingSweepMaxAgeHours is how old an abandoned staged partial upload
	// must be before the hourly sweep reclaims it. A staged prefix is also a
	// spoke's RESUME CHECKPOINT, so this must be comfortably longer than a
	// plausible contact gap — sweeping too aggressively forces full re-sends
	// on exactly the intermittent links resume exists for. Default 72h.
	StagingSweepMaxAgeHours int

	// Import is the hub's air-gap side: taking a bundle off removable media.
	Import EdgeSyncImportConfig
}

// EdgeSyncImportConfig configures air-gap bundle import on a hub.
type EdgeSyncImportConfig struct {
	// Enabled mounts the import endpoint. Independent of the receive
	// endpoints: a hub that only ever takes drives has no reason to expose a
	// network-writable surface, and one that only takes network pushes has no
	// reason to read the filesystem.
	Enabled bool

	// AllowedDirs are the filesystem roots a bundle may be READ from.
	//
	// Required — an empty list refuses every import. Same reasoning as the
	// spoke's export list: a mount point is outside the storage root by
	// definition, so nothing else bounds where an operator-supplied path can
	// point. Separate from the spoke's list because a hub is a different
	// machine with different mounts.
	AllowedDirs []string

	// MaxFiles refuses a manifest declaring more than this, independently of
	// whatever the exporting spoke was configured with. Zero means 10,000.
	MaxFiles int64

	// Timeout bounds one POST /api/v1/bundle-import. Parsed from
	// edge_sync.import.timeout; always positive. Default 4h: every file is
	// hashed twice (verify, then commit), off removable media (#1112).
	Timeout time.Duration

	// Relay polls a bucket shared with spokes for bundles (edge sync 3d,
	// #1685): edge_sync.import.relay.*. Independent of Enabled, which mounts
	// the drive-import endpoint.
	Relay EdgeSyncRelayConfig
}

// Active reports whether this hub takes bundles at all, from a drive or a
// relay bucket: both need the importer.
func (c EdgeSyncImportConfig) Active() bool { return c.Enabled || c.Relay.Enabled }

// EdgeSyncRelayConfig configures one side of the relay transport (#1685): a
// spoke and its hub exchange bundles and acks through an object store both
// can reach. The target's own prefix (s3_prefix, azure_prefix, gcs_prefix) or local_path
// is the relay's root; spoke prefixes sit directly under it.
type EdgeSyncRelayConfig struct {
	// Enabled turns the relay on for this side.
	Enabled bool
	// Interval between scheduled passes (spoke: export and apply acks; hub:
	// poll). Scheduled passes need the edge sync scheduler licence; a manual
	// pass (POST .../relay/run) does not. Spoke default 5m, hub 1m.
	Interval time.Duration
	// AckTimeout (spoke only): a relay bundle with no ack and no refusal this
	// long after export is taken back and its files re-sent. Default 72h.
	AckTimeout time.Duration
	// StagingDir (hub only): where a bundle is downloaded to be verified and
	// imported, one at a time. Default ./data/edge_sync_relay_staging.
	StagingDir string
	// Target is the bucket: type (local, s3, minio, azure, azblob, gcs) and the
	// same per-backend keys a backup target takes. Name is "relay".
	Target BackupTargetConfig
}

// EdgeSyncSpokeConfig configures the push side of edge sync (#569).
type EdgeSyncSpokeConfig struct {
	// Enabled opts this node into network sync. Off by default because pushing
	// data off a box is a deliberate decision. Valid paid licenses also enable
	// the automatic scheduler; other tiers retain manual triggering.
	Enabled bool

	// SyncInterval is the delay between scheduled network sync passes. The
	// scheduler is only started for a valid paid license.
	SyncInterval time.Duration

	// SyncRetryInterval is the initial delay after a scheduled pass fails.
	// Consecutive failures double it up to SyncInterval.
	SyncRetryInterval time.Duration

	// HubURL is the hub's root, e.g. https://ground-station.example.com.
	HubURL string

	// SpokeID is this instance's identity, as registered on the hub with
	// POST /api/v1/sync-spokes. Becomes the first path segment of everything
	// this spoke writes there.
	SpokeID string

	// HubID is the REMOTE hub's identity, and must match that hub's
	// edge_sync.hub_id exactly.
	//
	// It is bound into every request MAC, so the hub rejects anything signed
	// for a different one — which is what stops a request captured en route to
	// one hub from being replayed at another that shares this spoke's secret.
	// A mismatch fails every request with a 400, so it is validated at load
	// rather than discovered on the first contact window.
	HubID string

	// Secret is the hub-issued shared secret, read ONLY from
	// ARC_EDGE_SYNC_SPOKE_SECRET.
	//
	// Deliberately not a config key. Viper binds every key to an env var, so
	// declaring one would also make it settable from arc.toml — and a live
	// write credential in a config file is a credential in every copy, backup,
	// and commit of that file. ARC_ENCRYPTION_KEY sets the same precedent.
	// Arc refuses to start if a secret appears in the config file rather than
	// quietly preferring the environment, because a silent preference leaves
	// the committed copy looking load-bearing while still being leaked.
	Secret string

	// HubToken is an Arc API token for the hub, read ONLY from
	// ARC_EDGE_SYNC_HUB_TOKEN. The hub's /api/v1/sync endpoints sit behind
	// Arc's token middleware (write level) in addition to the per-spoke HMAC;
	// this is the credential that satisfies the token layer. Optional: a hub
	// running with auth disabled needs none, so an empty value is a startup
	// warning rather than an error. Env-only for the same reason Secret is.
	HubToken string

	// MaxAttempts before a file is given up on. Zero uses the package default.
	MaxAttempts int

	// MaxConcurrent bounds simultaneous transfers. Zero means 2 — edge boxes
	// are small.
	MaxConcurrent int

	// BatchSize caps how many files one reconcile asks about; a larger
	// backlog pages. Zero offers the whole backlog in one reconcile. Either
	// way, a page the hub refuses as too large is split and retried, so no
	// value can leave a backlog undrainable.
	BatchSize int

	// DeferCompactionUntilSynced makes local compaction wait for edge sync:
	// only files the ledger reports delivered (synced — on the air-gap path,
	// acked) are eligible compaction inputs, and compacted outputs are
	// recorded as never-to-sync. Together those make hub-side row
	// duplication AND compaction-caused data loss structurally impossible
	// (issue #610). Default true. Setting false restores pre-26.09.1
	// behavior: compaction runs freely and the hub double-counts any
	// partition whose raws synced before compaction consumed them.
	DeferCompactionUntilSynced bool

	// LedgerRetentionDays is how long terminal ledger rows (synced, skipped)
	// are kept before the periodic prune deletes them. The rows are
	// bookkeeping about files that finished their journey; without pruning
	// the ledger grows without bound on the box least able to receive a site
	// visit. 0 disables pruning. Default 90.
	LedgerRetentionDays int

	// SyncTimeout bounds one manual sync pass (POST /api/v1/spoke-sync/run).
	// Parsed from edge_sync.spoke.sync_timeout; always positive. Default 2h:
	// a pass drains whatever backlog exists (#1112). Scheduled passes do not
	// read it.
	SyncTimeout time.Duration

	// DeleteAfterSync makes the spoke delete its own copy of a synced file
	// once the hub proves, in a later verify reconcile, that it still holds
	// the content (edge sync phase 3a). Off by default: it deletes edge data.
	// Requires edge_sync.spoke.enabled and an https (or loopback) hub_url,
	// and is refused on a cluster node.
	DeleteAfterSync bool

	// DeleteAfterSyncDelay is the minimum time between a file being marked
	// synced and the verification that may delete it. Default 0s: verified
	// on the next pass, which is still a separate round trip.
	DeleteAfterSyncDelay time.Duration

	// DeleteAfterSyncAcceptCompacted lets delete_after_sync also delete files
	// the hub holds only inside a compacted file or a cold copy (#1683).
	// Default false: hub compaction drops exact duplicate rows, widens mixed
	// BIGINT/DOUBLE columns to DOUBLE and turns unparseable times into NULL,
	// so the spoke's copy is the only exact one.
	DeleteAfterSyncAcceptCompacted bool

	// DeleteAfterSyncAckMaxAge bounds how old a signed air-gap ack's held
	// attestation may be, measured on the spoke's clock from the bundle's
	// export, for delete_after_sync to act on it (#1684). An ack in transit
	// cannot see hub retention or forget. Default 7 days; positive.
	DeleteAfterSyncAckMaxAge time.Duration

	// Bundle configures air-gap export.
	Bundle EdgeSyncBundleConfig

	// Relay sends bundles through a bucket shared with the hub (edge sync
	// 3d, #1685): edge_sync.spoke.relay.*.
	Relay EdgeSyncRelayConfig
}

// EdgeSyncBundleConfig configures air-gap bundle export on a spoke.
type EdgeSyncBundleConfig struct {
	// Enabled mounts the export endpoint. Independent of Spoke.Enabled: a
	// fully air-gapped spoke has no hub URL to reach and no reason to run the
	// network path at all.
	Enabled bool

	// AllowedDirs are the filesystem roots a bundle may be written to.
	//
	// Required — an empty list refuses every export. Every other Arc write
	// path is confined to the storage root by its backend, but a USB mount is
	// outside that root by definition, so this is the only thing bounding
	// where an operator-supplied path can land. Symlinks are resolved and the
	// storage root is refused outright.
	AllowedDirs []string

	// MaxFiles caps one bundle. Zero means 10,000.
	MaxFiles int

	// MaxBytes caps one bundle's data. Zero means 64 GiB — roughly a large
	// removable drive, and a bound on how much a single export can write.
	MaxBytes int64

	// Timeout bounds one POST /api/v1/spoke-sync/export. Parsed from
	// edge_sync.spoke.bundle.timeout; always positive. Default 2h (#1112).
	Timeout time.Duration
}

// Active reports whether this node acts as a spoke on any transport.
func (s EdgeSyncSpokeConfig) Active() bool { return s.Enabled || s.Bundle.Enabled || s.Relay.Enabled }

// ExportsBundles reports whether this spoke writes bundles, to a drive or a
// relay bucket: both need the exporter, and both deliver signed acks.
func (s EdgeSyncSpokeConfig) ExportsBundles() bool { return s.Bundle.Enabled || s.Relay.Enabled }

type WALConfig struct {
	Enabled                 bool   // Enable WAL for durability (default: false)
	Directory               string // WAL directory (default: ./data/wal)
	SyncMode                string // Sync mode: fsync, fdatasync, async (default: fdatasync)
	MaxSizeMB               int    // Rotate WAL when it reaches this size in MB (default: 100)
	MaxAgeSeconds           int    // Rotate WAL after this many seconds (default: 3600)
	RecoveryIntervalSeconds int    // Interval for periodic WAL recovery in seconds (default: 300 = 5 minutes)
	RecoveryBatchSize       int    // Max records to replay per batch during recovery (default: 10000)
	BufferSize              int    // Async write buffer size in entries (default: 10000)
	// SyncBytes requests a sync once this many WAL bytes are unsynced
	// (default: 1 MiB). Syncs run beside the writer (#1246), so this bounds how
	// much written data a sync may leave behind, not the writer's throughput.
	SyncBytes int64
	// AckMode is when a write is acknowledged with the WAL on: "durable" once
	// a sync covering its entry has completed, or "queued" once the entry is
	// queued for the WAL writer. Always resolved here to one of the two: the
	// default "auto" (#1499) is durable with the WAL on, and queued with the
	// WAL off or with cluster.wal_coverage set (the covered append commits
	// under the ingest shard lock, where a durable wait would stall every
	// writer to the measurement). See wal.AckMode.
	AckMode string
	// AckModeAuto records that AckMode was resolved from "auto".
	AckModeAuto bool
	// AckTimeoutSeconds bounds a durable write's wait for its covering sync
	// (#1501): past it the write is refused (503, wal_not_durable) and its
	// entries retracted without waiting on the device. Default 30; 0 = no
	// bound. See wal.WriterConfig.AckTimeout.
	AckTimeoutSeconds int
	// DiskPressureEnabled refuses live writes (503, retryable) while the WAL
	// volume is low on free space, and keeps the WAL reserve file (#676).
	// Default true; only acts with the WAL enabled.
	DiskPressureEnabled bool
	// DiskMinFreeMB is the free space below which live writes are refused.
	// 0 (default) = max(512, 2 x max_size_mb); clamped to a fifth of the
	// volume. Negative is rejected.
	DiskMinFreeMB int
	// MaxDirectoryMB caps the WAL directory's bytes, for a volume whose free
	// space does not show the limit that applies (an emptyDir with a
	// sizeLimit). 0 (default) = no cap. Negative is rejected.
	MaxDirectoryMB int
}

// WALMinDirectoryMB is the least wal.max_directory_mb accepted for a
// wal.max_size_mb (0 = the 100 MB default): four WAL files, the active one,
// the two-file band the disk gate clears below, and one of margin (#676).
func WALMinDirectoryMB(maxSizeMB int) int {
	if maxSizeMB <= 0 {
		maxSizeMB = 100
	}
	return 4 * maxSizeMB
}

type TelemetryConfig struct {
	Enabled         bool   // Enable telemetry (default: true)
	Endpoint        string // Telemetry endpoint URL
	IntervalSeconds int    // Reporting interval in seconds (default: 86400 = 24h)
	// InstanceID, when set, is this installation's telemetry id (#1885): a
	// UUID, stored in canonical form, used instead of the id file, so a
	// deployment without a persistent disk keeps one id. Must be unique per
	// node; on a cluster, main derives one per node from it and
	// cluster.node_id. Empty: the id file in DataDir.
	InstanceID string
	// DataDir is where the id file (.instance_id) lives when InstanceID is
	// empty (#1885). Default "./data", relative to the working directory; it
	// does not follow auth.db_path or storage.local_path.
	DataDir string
}

type DeleteConfig struct {
	Enabled               bool // Enable delete operations (default: false for safety)
	ConfirmationThreshold int  // Require confirm=true for deletes affecting more than this many rows
	MaxRowsPerDelete      int  // Maximum rows that can be deleted in a single operation
	// TimePruning: a DELETE whose WHERE bounds time reads only the partition
	// directories that range can touch (default true). It relies on a file's
	// directory holding only rows of that hour or day, which holds for every
	// file written since 26.01.1; Arc 25.12 and earlier placed a file by the
	// hour it was flushed, so a deployment still holding such data sets it
	// false, and every DELETE reads every file again.
	TimePruning bool
}

type RetentionConfig struct {
	Enabled bool   // Enable retention policy management (default: true for policy CRUD, execution is manual)
	DBPath  string // SQLite database path for storing policies
}

// IcebergConfig controls the optional Iceberg export layer, which publishes Arc's existing
// Parquet files as Apache Iceberg tables (metadata only — no data rewrite) so external engines
// (Spark, Trino, DuckDB) can read Arc's data. Disabled by default. The reconciler discovers
// files by walking the storage backend, so it works in OSS and cluster alike.
type IcebergConfig struct {
	Enabled                  bool   // Enable the Iceberg export reconciler
	Warehouse                string // Root URI for Iceberg table metadata (file://… or s3://bucket/prefix); defaults to the storage root
	NamespacePrefix          string // Iceberg namespace prefix; tables land in "<prefix>_<database>" (default "arc")
	NamespaceMigrationDryRun bool   // Preview migration of legacy dotted namespaces; false applies it
	ReconcileInterval        int    // Seconds between reconcile passes (default 300)
	// IngestExportInterval is the least time, in seconds, between two
	// exports of one table that ingest flushes cause (#1750). A flushed file
	// is exported after at most this long instead of at the next timed pass.
	// 0 turns the ingest trigger off (timed passes only). Default 60.
	IngestExportInterval int
	// LoadExportMinInterval lets a REST catalog table load pull its table's
	// queued ingest export forward and wait for it, up to 2 s: the table is
	// then exported no sooner than this many seconds after its last export
	// (#1752). 0 (the default) is off. Otherwise at least
	// minIcebergIngestExportInterval and at most IngestExportInterval.
	LoadExportMinInterval int
	// MinVersionAge is how long, in seconds, a published table version
	// (v<N>.metadata.json) is kept after the next one is published, on top
	// of the newest retain_snapshots+1 (#1751). It is what lets ingest
	// publish versions often without deleting one a reader still holds.
	MinVersionAge int
	// IngestAppendEnabled lets an ingest-triggered export add only the new
	// files (no listing, no scan of the table). Off: every ingest-triggered
	// export is a full pass of the measurement, as before #1751.
	IngestAppendEnabled bool
	// IngestExportConcurrency is how many tables' ingest appends run at once
	// (#1778). An append is mostly waiting on storage requests, so on object
	// storage the tables' appends overlap (reconcile passes have their own
	// key, ReconcileConcurrency). 1 is one append at a time, as before.
	IngestExportConcurrency int
	// ExportLagTableSeries is how many tables get their own export lag series
	// on /metrics (#1772): the ones whose files have waited longest, and the
	// ones whose last export took longest. 0 (the default) writes none: the
	// series carry database and measurement names.
	ExportLagTableSeries int
	// ReconcileConcurrency is how many tables' reconcile passes run at once
	// (#1786): in the timed pass every reconcile_interval, and for the
	// passes ingest requests need (a table's first export, a fallback) when
	// ingest_export_concurrency is above 1. A pass is mostly
	// waiting on storage requests, so on object storage the tables' passes
	// overlap. 0 (the default) picks by the storage: 4 on an object store, 1
	// on local storage, where a pass is tens of milliseconds and overlapping
	// them gains little. 1 is one table at a time, as before. Standalone
	// nodes only: a cluster node runs one at a time whatever this says.
	ReconcileConcurrency int
	CatalogDBPath        string // SQLite catalog path; defaults to the shared auth DB
	RetainSnapshots      int    // Snapshots (and metadata versions) to keep per table; older are expired (default 10)
	// OrphanSweepEnabled gates the metadata orphan sweep (#835): deleting the manifest
	// lists and manifests under a table's metadata directory that no metadata.json still
	// on disk can reach. Default true. It is the only deleter in the exporter whose work
	// nothing regenerates, so it gets an off switch; turning it off restores the pre-#835
	// behaviour, where that metadata grows without bound and is copied into every backup.
	OrphanSweepEnabled bool
	// ColdRescanInterval (seconds) is how long the export trusts a measurement's cached cold-tier
	// listing when nothing invalidated it (#939): Arc's own cold changes invalidate it at once,
	// so this bounds only changes made behind Arc's back.
	ColdRescanInterval int
	// Layout decides where the export puts a NEW table's metadata (#1676):
	// "warehouse" (default) under <warehouse>/<prefix>_<db>.db/<measurement>,
	// "colocated" in the measurement's own directory,
	// <storage root>/<db>/<measurement>/metadata, with the table location set
	// to that directory, so readers that reach data only through the table
	// folder (OneLake shortcuts) can read Arc's files. Existing tables keep
	// the location they were created with, whichever layout is set.
	Layout string
	// RESTCatalogEnabled serves Arc's read-only Iceberg REST catalog at
	// /iceberg (#1690): the published tables, listed and loaded by engines
	// that find tables through a catalog (Snowflake ICEBERG_REST, Trino,
	// Spark, PyIceberg, DuckDB). Needs the export (Enabled).
	RESTCatalogEnabled bool
	// Glue registers the published tables in AWS Glue (#1690 option B).
	Glue IcebergGlueConfig
}

// IcebergGlueConfig is iceberg.glue.*: one Glue table per published Arc
// table, pointing at the version the export published, for Athena, EMR,
// Redshift Spectrum, Snowflake (CATALOG_SOURCE = GLUE) and Glue federation.
type IcebergGlueConfig struct {
	Enabled bool
	// Region of the Glue catalog; empty = storage.s3_region, the bucket's
	// region (S3 calls fail against any other, so a working deployment has
	// it right). The resolved region is logged at startup.
	Region string
	// CatalogID is the Glue catalog's account ID; empty = the caller's.
	CatalogID string
	// SyncInterval (seconds) is how often failed syncs are retried.
	// Publishes are synced at once regardless.
	SyncInterval int
}

// Iceberg export layouts (IcebergConfig.Layout).
const (
	IcebergLayoutWarehouse = "warehouse"
	IcebergLayoutColocated = "colocated"
)

type ContinuousQueryConfig struct {
	Enabled bool   // Enable continuous query management (default: true for CRUD, execution is manual)
	DBPath  string // SQLite database path for storing queries
}

type MetricsConfig struct {
	TimeseriesRetentionMinutes int // Retention period for timeseries data in minutes (default: 30, max: 1440)
	TimeseriesIntervalSeconds  int // Collection interval in seconds (default: 5)
}

// MQTTConfig contains the MQTT feature toggle and its memory limits.
// All subscription configuration is managed via the REST API and persisted in SQLite.
// See POST /api/v1/mqtt/subscriptions for creating subscriptions.
type MQTTConfig struct {
	Enabled bool // Enable MQTT subscription manager feature
	// MaxMessageBytes is mqtt.max_message_bytes in bytes: the largest payload
	// accepted. A larger message is acknowledged and dropped. 1KB-256MB.
	MaxMessageBytes int64
	// MaxQueuedBytes is mqtt.max_queued_bytes in bytes: the payloads read from
	// brokers and not yet handled, over all subscriptions. At least
	// MaxMessageBytes.
	MaxQueuedBytes int64
	// MaxDecodeBytes is mqtt.max_decode_bytes in bytes: the estimated memory of
	// the messages being decoded and written at once, over all subscriptions.
	// At least 1MB.
	MaxDecodeBytes int64
}

// Defaults and the bound of MQTT's memory limits. The defaults keep a node
// with 1 GiB of memory running; 256MB is the protocol's own packet limit.
const (
	DefaultMQTTMaxMessageBytes       = "1MB"
	DefaultMQTTMaxQueuedBytes        = "16MB"
	DefaultMQTTMaxDecodeBytes        = "128MB"
	maxMQTTMessageBytes        int64 = 256 << 20
)

// loadMQTTLimits reads MQTT's memory limits. They have no off: a message is
// held in memory whole.
func loadMQTTLimits(v *viper.Viper, c *MQTTConfig) error {
	for _, l := range []struct {
		key string
		dst *int64
		min int64
		max int64
	}{
		{"mqtt.max_message_bytes", &c.MaxMessageBytes, 1 << 10, maxMQTTMessageBytes},
		{"mqtt.max_queued_bytes", &c.MaxQueuedBytes, 1 << 10, math.MaxInt64},
		{"mqtt.max_decode_bytes", &c.MaxDecodeBytes, 1 << 20, math.MaxInt64},
	} {
		n, err := ParseSize(v.GetString(l.key))
		if err != nil {
			return fmt.Errorf("invalid %s: %w (use a size such as \"4MB\")", l.key, err)
		}
		if n < l.min {
			return fmt.Errorf("invalid %s value %q: must be at least %d bytes", l.key, v.GetString(l.key), l.min)
		}
		if n > l.max {
			return fmt.Errorf("invalid %s value %q: must be at most %d bytes", l.key, v.GetString(l.key), l.max)
		}
		*l.dst = n
	}
	if c.MaxQueuedBytes < c.MaxMessageBytes {
		return fmt.Errorf("invalid mqtt.max_queued_bytes value %q: must be at least mqtt.max_message_bytes (%d bytes)", v.GetString("mqtt.max_queued_bytes"), c.MaxMessageBytes)
	}
	return nil
}

// QueryConfig holds configuration for query execution optimizations
type QueryConfig struct {
	Timeout                  int   // Query execution timeout in seconds (0 = no timeout, default: 300)
	CancelOnClientDisconnect bool  // Cancel query execution when a client disconnects (default: true)
	SlowQueryThresholdMs     int   // Slow query WARN threshold in milliseconds (0 = disabled)
	EnableS3Cache            bool  // Enable S3 file caching for faster repeated reads (useful for CTEs/subqueries)
	S3CacheSize              int64 // Cache size in bytes (parsed from "128MB", "256MB", etc.)
	S3CacheTTLSeconds        int   // Cache entry TTL in seconds (default: 3600 = 1 hour)
	// FileTimePruning (26.09.2, on by default since 27.01.1, #659) expands
	// the current-hour partition glob and drops files whose filename
	// flush-timestamp proves they cannot contain rows in the query's time
	// range. It helps high-frequency ingest, where the live hour holds
	// thousands of small files (local backend only). false turns it off.
	FileTimePruning bool
	// FileTimePruningMarginSeconds widens the keep-window below the query's
	// lower bound to absorb writer clock skew (default 300).
	FileTimePruningMarginSeconds int
	// MaxSQLLength caps the length in bytes of a query's SQL (#1448), on every
	// endpoint that runs user SQL and on continuous query definitions.
	// Default 10000; MaxSQLLengthCeiling at most.
	MaxSQLLength int
	// StableSchema (26.09.2, #914) lists a measurement's zero-row field
	// schema anchor first in every read_parquet, so a field absent from
	// the files a time range selects binds as a typed NULL column instead of
	// failing. Anchors live under _schema/ on the storage backend and are
	// maintained by ingest.
	StableSchema bool
	// StableSchemaBootstrap builds the anchor of a measurement that has
	// data but no anchor yet (written before 26.09.2) in the background the
	// first time it is queried, from a bounded sample of its files.
	StableSchemaBootstrap bool
	// StableSchemaBootstrapMaxFiles caps the footers one bootstrap reads.
	StableSchemaBootstrapMaxFiles int
	// EmptyRangeAnchorScan (EXPERIMENTAL, 26.09.2, #928) answers a time range
	// proven to hold no data from the measurement's field schema anchor alone
	// instead of scanning the whole measurement. Needs StableSchema and a
	// complete anchor; the proof requires a plain single-table query with
	// bare time bounds, a range of at most 7 days, a standard partition
	// layout, and fresh verified listings. Opt-in while experimental.
	EmptyRangeAnchorScan bool
	// FreshFlushEnabled lets a query carry x-arc-freshness: flush (#1760):
	// the measurements it reads are flushed, and the query runs once every
	// row this node acknowledged before it is stored. false (the default):
	// such a request is refused with 403. Standalone with local storage
	// only; refused with 400 on a cluster, on object storage, and while
	// tiered storage is active.
	FreshFlushEnabled bool
	// FreshFlushMinIntervalMS bounds how often a fresh query may flush a
	// measurement early: at most once per interval per measurement, inside
	// the forced-flush budget it shares with visible writes; otherwise the
	// query waits for the measurement's next flush. In
	// [MinWaitVisibleMinIntervalMS, MaxWaitVisibleMinIntervalMS].
	FreshFlushMinIntervalMS int
	// FreshFlushMaxWaiters bounds the fresh queries waiting at once on this
	// node; one more is refused with 503 (busy). In [1, MaxFreshFlushMaxWaiters].
	FreshFlushMaxWaiters int
}

// LicenseConfig holds configuration for enterprise license validation
type LicenseConfig struct {
	Key string // License key (ARC-ENT-XXXX-XXXX-XXXX-XXXX)
	// FilePath points at an offline license file downloaded from the
	// activation server admin ({license_file, license_signature}). When set it
	// WINS over Key: the license is verified entirely from disk against the
	// pinned public key — no network calls, no activation, no periodic
	// re-validation. The air-gapped path.
	FilePath string
}

// SchedulerConfig holds configuration for automatic schedulers (Enterprise features)
// Note: CQ and retention schedulers are automatically enabled when their respective features
// are enabled (continuous_query.enabled, retention.enabled) AND a valid license is present.
type SchedulerConfig struct {
	RetentionSchedule string // Cron schedule for retention (default: "0 3 * * *" = 3am daily)
}

// ReconciliationConfig holds configuration for the Phase 5 manifest-vs-storage
// reconciler (Enterprise feature, requires clustering). Default off; once
// enabled, the reconciler runs on cron and auto-acts on drift older than the
// grace window, with a per-run blast cap.
type ReconciliationConfig struct {
	Enabled                   bool   // Off by default — explicit operator opt-in
	Schedule                  string // Cron schedule (default: "17 4 * * *" = 04:17 daily)
	GraceWindowSeconds        int    // Orphan storage files younger than this are NEVER deleted (default: 86400 = 24h; minimum 3600, a lower value is raised to it)
	ClockSkewAllowanceSeconds int    // Added to grace window (default: 300 = 5m)
	PerPrefixTimeoutSeconds   int    // Per-prefix List timeout (default: 300 = 5m)
	MaxRunDurationSeconds     int    // Overall run timeout (default: 1800 = 30m)
	MaxManifestSize           int    // Largest FSM manifest the reconciler will operate on (default: 200000)
	MaxDeletesPerRun          int    // Per-run blast cap, manifest+storage combined (default: 10000)
	BatchSize                 int    // Chunk size for Raft batches and BatchDelete (default: 1000)
	DeletePreManifestOrphans  bool   // Allow deleting orphan files outside the 7-segment Arc layout. Default: false (secure-by-default for shared buckets). Set to true ONLY if you intentionally want pre-Phase-1 / migration-residual cleanup.
	ManifestOnlyDryRun        bool   // Force every cron run to be dry-run. Default: true (safe first-run posture). Operators flip to false after reviewing dry-run audits.
	SamplePathsCap            int    // Bound on sample paths in audit events / Run summaries (default: 10)
	MaxRootWalkDatabases      int    // Cap on unknown databases the root-walk fallback descends into (default: 1000; 0 disables)
	RecheckConcurrency        int    // Worker count for parallel storage.Exists re-check during manifest sweep (default: 8; 1 forces sequential)
}

// TieredStorageConfig holds configuration for tiered storage (Enterprise feature)
// Tiered storage enables automatic data lifecycle management with hot/cold tiers.
// - Hot tier: Local storage for recent data (fast access)
// - Cold tier: S3/Azure/GCS for archived data (cost-effective archival storage)
//
// Data older than DefaultHotMaxAgeDays is automatically migrated to cold storage.
type TieredStorageConfig struct {
	Enabled                bool   // Enable tiered storage (requires enterprise license)
	MigrationSchedule      string // Cron schedule for migrations (default: "0 2 * * *" = 2am daily)
	MigrationMaxConcurrent int    // Max concurrent file migrations (default: 4)
	MigrationBatchSize     int    // Files per migration batch (default: 100)

	// Single threshold: data older than this moves from hot to cold
	DefaultHotMaxAgeDays int // Data older than this migrates to cold (default: 30)

	// Migration history cleanup
	MigrationHistoryRetentionDays int // How long to keep migration history (default: 90)

	// ScanTimeout bounds ONE tier scan on every path that runs one: the
	// startup scan, POST /api/v1/tiering/scan, and the pre-migration scan
	// inside a migration cycle. Default 2h.
	//
	// It does NOT replace the migration cycle budget. Inside a cycle the scan
	// runs on a context derived from the cycle's, so it gets whichever of the
	// two is shorter and migration keeps the remainder (#1154).
	//
	// A value below the time a full scan takes is harmful, not conservative:
	// hot-row retirement runs only after the whole walk, so a scan that always
	// truncates never retires a stale row.
	ScanTimeout time.Duration

	// MigrationTimeout bounds one migration cycle, scheduled or triggered by
	// POST /api/v1/tiering/migrate. Parsed from
	// tiered_storage.migration_timeout; always positive. Default 2h (#1112).
	//
	// The cycle's pre-migration scan runs inside this budget (see
	// ScanTimeout), so a value below scan_timeout also shortens that scan.
	MigrationTimeout time.Duration

	// Cold tier configuration (remote S3/Azure/GCS storage)
	Cold ColdTierConfig
}

// ColdTierConfig holds configuration for the cold storage tier (S3/Azure/GCS).
// This is the only remote tier - data moves directly from hot (local) to cold (remote).
// Cold objects are written with no storage class or access tier set — S3
// STANDARD, and on Azure the storage account's default tier — and queried in
// place; Arc does not select a storage class or access tier, because every
// class that needs a restore step would make the data unreadable, and the
// cheaper readable classes trade the query latency tiering is meant to
// preserve for a saving that is small next to block storage versus S3.
type ColdTierConfig struct {
	Enabled bool   // Enable cold tier
	Backend string // "s3", "azure" or "gcs"

	// S3 settings
	S3Bucket    string // S3 bucket for cold-tier data
	S3Region    string // AWS region
	S3Endpoint  string // Custom endpoint for MinIO
	S3AccessKey string // AWS access key (use env: ARC_TIERED_STORAGE_COLD_S3_ACCESS_KEY)
	S3SecretKey string // AWS secret key (use env: ARC_TIERED_STORAGE_COLD_S3_SECRET_KEY)
	S3UseSSL    bool   // HTTPS for an S3 endpoint written without a scheme (#2039)
	S3PathStyle bool   // Use path-style addressing (required for MinIO)
	S3Prefix    string // Path prefix within the bucket (e.g., "instances/abc123/")
	// S3CACertFile is tiered_storage.cold.s3_ca_cert_file (#2045), as
	// StorageConfig.S3CACertFile for the cold tier. "" unless the cold tier
	// is an active S3 tier.
	S3CACertFile string

	// Azure settings
	AzureContainer          string // Azure container for cold-tier data
	AzurePrefix             string // Blob-name prefix within the cold-tier container
	AzureConnectionString   string // Connection string (simplest auth method)
	AzureAccountName        string // Storage account name
	AzureAccountKey         string // Storage account key
	AzureSASToken           string // SAS token for scoped access
	AzureEndpoint           string // Custom endpoint (for Azurite testing)
	AzureUseManagedIdentity bool   // Use managed identity (Azure-hosted deployments)

	// GCS settings (#1105). Credentials as for storage.gcs_*: a
	// service-account key file, else Application Default Credentials.
	GCSBucket          string // Bucket for cold-tier data
	GCSPrefix          string // Object-name prefix within the bucket
	GCSCredentialsFile string // Service-account key file path (optional)
	GCSEndpoint        string // https endpoint override (optional)
}

// AuditLogConfig holds configuration for enterprise audit logging.
// When enabled, all auditable API requests are logged to SQLite for compliance.
type AuditLogConfig struct {
	Enabled       bool // Enable audit logging (requires enterprise license)
	RetentionDays int  // How long to keep audit logs (default: 90)
	IncludeReads  bool // Log read/query operations (default: false, high volume)
}

// GovernanceConfig holds configuration for query governance (Enterprise feature).
// Provides per-token rate limiting and query quotas for resource predictability.
type GovernanceConfig struct {
	Enabled                  bool // Enable query governance (requires enterprise license with query_governance feature)
	DefaultRateLimitPerMin   int  // Default rate limit per minute for all tokens (0 = unlimited)
	DefaultRateLimitPerHour  int  // Default rate limit per hour for all tokens (0 = unlimited)
	DefaultMaxQueriesPerHour int  // Default max queries per hour per token (0 = unlimited)
	DefaultMaxQueriesPerDay  int  // Default max queries per day per token (0 = unlimited)
	DefaultMaxRowsPerQuery   int  // Default max rows returned per query (0 = unlimited)
}

// QueryManagementConfig holds configuration for long-running query management (Enterprise feature).
// Provides active query tracking, cancellation, and history.
type QueryManagementConfig struct {
	Enabled     bool // Enable query management (requires enterprise license with query_management feature)
	HistorySize int  // Ring buffer size for completed query history (default: 100)
}

type BackupConfig struct {
	Enabled bool // Enable backup/restore API
	// LocalPath is the local directory a backup is written to when no target
	// is configured. It is IGNORED, and the directory is never created, once
	// DefaultTarget names a target (#1085 stage B2b-1): a deployment whose
	// backups go to an object store has no reason to grow an empty
	// ./data/backups, which LocalBackend's constructor would otherwise create
	// at every boot.
	LocalPath string // Local directory for backups (default: "./data/backups")
	// OperationTimeout bounds one backup or one restore run. Both API routes
	// detach from the request context (Fiber recycles it), so this is the only
	// thing that stops a wedged run from holding the single-operation lock
	// forever. Parsed from backup.operation_timeout; always positive.
	OperationTimeout time.Duration
	// DefaultTarget names the target in Targets that every backup is written
	// to, or "" for the LocalPath destination that predates targets. A
	// configured target with no DefaultTarget pointing at it is a load-time
	// error, not a silent fall back to LocalPath — see validateBackupTargets.
	DefaultTarget string
	// Targets holds the configured backup destinations, keyed by name. Any
	// number since #1085 stage B2b-2, each optionally naming the databases
	// routed to it (BackupTargetConfig.Databases); everything unrouted goes to
	// DefaultTarget. Nil when none is configured, which is the shape every
	// deployment that has not adopted targets has.
	Targets map[string]BackupTargetConfig
}

// ClusterConfig holds configuration for Arc clustering (Enterprise feature)
// Clustering enables horizontal scaling with role-based node separation:
// - writer: Handles ingestion, WAL, flushes to shared storage
// - reader: Query-only node, reads from shared storage
// - compactor: Background compaction and maintenance
// - standalone: Single-node deployment (default, OSS-compatible)
type ClusterConfig struct {
	Enabled     bool   // Enable clustering mode (default: false for standalone)
	NodeID      string // Unique node identifier (auto-generated if empty)
	Role        string // Node role: "writer", "reader", "compactor", "standalone" (default: "standalone")
	ClusterName string // Cluster name for identification

	// Discovery configuration
	Seeds []string // Static seed nodes for initial cluster discovery (host:port)

	// Coordination
	CoordinatorAddr string // Address to bind coordinator service (default: ":9100")
	AdvertiseAddr   string // Address advertised to other nodes (auto-detected if empty)

	// Health check configuration
	HealthCheckInterval int // Health check interval in seconds (default: 5)
	HealthCheckTimeout  int // Health check timeout in seconds (default: 3)
	UnhealthyThreshold  int // Number of failed checks before marking unhealthy (default: 3)

	// Heartbeat configuration
	HeartbeatInterval int // Heartbeat interval in seconds (default: 1)
	HeartbeatTimeout  int // Heartbeat timeout before considering node dead (default: 5)

	// Raft consensus configuration (Phase 3)
	RaftDataDir           string // Directory for Raft data (default: ./data/raft)
	RaftBindAddr          string // Address to bind Raft transport (default: ":9200")
	RaftAdvertiseAddr     string // Address advertised to Raft peers (auto-detected if empty)
	RaftBootstrap         bool   // Bootstrap a new Raft cluster (only for first node)
	RaftElectionTimeout   int    // Election timeout in milliseconds (default: 1000)
	RaftHeartbeatTimeout  int    // Raft heartbeat timeout in milliseconds (default: 500)
	RaftSnapshotInterval  int    // Snapshot interval in seconds (default: 300)
	RaftSnapshotThreshold int    // Number of logs before snapshot (default: 10000)
	// RaftPreVote runs the Raft pre-vote round before an election (#1272): a
	// writer that cannot hear the leader no longer raises its term and makes
	// the healthy leader step down when it reaches it. Default true. Set false
	// while rolling a cluster up from a release before 27.01.1, whose nodes do
	// not answer pre-vote (see the upgrade notes).
	RaftPreVote bool

	// Request routing configuration (Phase 3)
	RouteTimeout int // Timeout for forwarded requests in milliseconds (default: 5000)
	// WriteForwardTimeoutMs bounds one write forwarded to a writer, upload
	// and processing included (default 60000). Forwarded writes are never
	// retried once sent (#1270); a write that times out after being sent is
	// answered 504 (it may have been written).
	WriteForwardTimeoutMs int
	// ImportForwardTimeoutMs bounds one import (/api/v1/import/*) forwarded
	// to a writer, upload and processing included (default 3600000, 0 = no
	// bound). A backstop, not a deadline: a forward is not cancelled when its
	// client gives up, so this is what frees the forwarding node from a writer
	// that never answers (#1070).
	ImportForwardTimeoutMs int
	RouteRetries           int // Number of retries for failed forwards (default: 3)

	// ReplicationEnabled starts peer file replication. The WAL replication
	// stream it once started too is gone (#888, #1181); its
	// replication_lag_limit, replication_buffer_size and
	// replication_ack_interval keys are ignored.
	ReplicationEnabled bool // Enable peer file replication (default: false)

	// Peer file replication configuration (Enterprise Phase 2)
	// These gate and tune the background puller that replicates Parquet files
	// between nodes over the coordinator TCP protocol. Only takes effect when
	// ReplicationEnabled && Enabled and FeatureClustering is licensed.
	ReplicationPullWorkers        int   // Number of concurrent fetch workers per node (default: 4)
	ReplicationPullBytesPerSecond int64 // Aggregate inbound puller bandwidth per node, bytes/s (0 = unlimited; staged compaction fetches are not capped)
	ReplicationQueueSize          int   // Buffered FSM callback queue size (default: 1024)
	ReplicationFetchTimeoutMs     int   // Puller-side per-fetch overall timeout in milliseconds (default: 60000)
	ReplicationServeTimeoutMs     int   // Origin-side body-stream timeout in milliseconds (default: 120000). Raise for large files or slow links.
	ReplicationRetryMaxAttempts   int   // Max immediate retry attempts per enqueue (default: 3)

	// Peer file replication catch-up and periodic reconciliation (Phase 3).
	// These control the startup walker and the repeatable manifest rechecks
	// that keep a node in sync with the cluster manifest.
	ReplicationCatchUpEnabled                bool    // Master switch for the catch-up walker. Emergency off-switch for pathologically large manifests. (default: true)
	ReplicationCatchUpBarrierTimeoutMs       int     // Bound on the pre-walk sync: the leader's Barrier, or on followers the forwarded barrier round trip plus the wait for it to apply locally (default: 30000; 0 or unset means the default, #799)
	ReplicationCatchUpQueueHighWater         float64 // Queue-depth fraction above which the walker pauses enqueueing. Keeps the walker from racing workers on large manifests. (default: 0.8)
	ReplicationReconciliationIntervalSeconds int     // Seconds between periodic manifest rechecks. (default: 300)

	// Hard query gating during catch-up (#392). When true, the query path
	// rejects reads with 503 until Coordinator.ReplicationReady() is true
	// (catch-up walker done AND puller queue empty AND no inflight pulls).
	// Closes the silent-partial-results window where a reader serves queries
	// before background replication has caught up. Off by default — operators
	// who want correctness over availability flip it on. OSS / standalone
	// deployments are unaffected (no puller → always ready). (default: false)
	QueryGateOnCatchup bool

	// Sharding configuration (Phase 4)
	ShardingEnabled           bool   // Enable sharding for horizontal write scaling (default: false)
	ShardingNumShards         int    // Number of shards (default: 3)
	ShardingShardKey          string // Shard key: "database" or "measurement" (default: "database")
	ShardingReplicationFactor int    // Number of copies per shard (default: 3)
	ShardingRouteTimeout      int    // Timeout for shard routing in milliseconds (default: 5000)

	// Writer failover configuration (Phase 3)
	FailoverEnabled         bool // Enable automatic writer failover (default: false)
	FailoverTimeoutSeconds  int  // Timeout for failover operation in seconds (default: 30)
	FailoverCooldownSeconds int  // Cooldown between failovers in seconds (default: 60)
	// IngestFenceAfterMs: a Pattern-1 writer with automatic failover refuses
	// writes after this long without contact from the Raft leader (#1207).
	// 0 derives it from the failover detection time; capped below it.
	IngestFenceAfterMs int
	// WALCoverage makes a Pattern-1 writer stamp every ingest batch with a
	// coverage id in its WAL and journal, and hold WAL entries until their
	// files are registered (#1207). Experimental, default off: a WAL written
	// with it on cannot be replayed by an Arc older than the release that
	// introduced it.
	WALCoverage bool
	// StreamTakeover opts this node into stream takeover (#1207 S4b): a
	// standby writer taking over from a primary that died publishes the
	// batches it received that no registered file holds. Takes effect only
	// when every node of the cluster opts in (writers with WALCoverage on);
	// once applied cluster-wide it cannot be turned off. Default off.
	StreamTakeover bool
	// StreamTakeoverGrace is how long a primary writer that stopped answering
	// may take to come back and pick up its own batches before the standby
	// that took over as primary claims them (#1207). At least 10s.
	StreamTakeoverGrace time.Duration
	// StreamTakeoverDepartedTTL is how long a writer that left the cluster
	// gracefully (a restart, usually) keeps its stream takeover state; past it
	// the leader removes it as an operator removal would (#1207). At least 1m.
	StreamTakeoverDepartedTTL time.Duration
	// StandbyStoreMaxBytes caps the copy a standby writer keeps of what its
	// primary streams, with WALCoverage on (#1207). Past it the standby stores
	// nothing until trimming frees room. 0 (default): a quarter of the WAL
	// volume, at least 1 GiB and at most 32 GiB; negative: no cap (#1266).
	StandbyStoreMaxBytes int64
	// OriginStreamQueueBytes caps what a primary holds in memory for one
	// standby writer that is not keeping up; past it that standby misses
	// batches (a gap in its copy).
	OriginStreamQueueBytes int64
	// StaleLocalSweep removes a local replica this node saw registered once
	// the cluster manifest no longer lists it, when the delete that should
	// have removed it was missed: the node was down, or crashed with the
	// unlink queued (#1071). Local storage with replication only. Default on.
	// Off stops the removals only: the tracking behind them also records what
	// each local copy holds, which the manifest walks judge copies by (#1182).
	StaleLocalSweep bool
	// StaleLocalSweepMaxFraction stops a sweep pass that would remove more
	// than this fraction of the files the node tracks (and at least 1000):
	// a manifest rolled back by an unsafe recovery must not take every local
	// copy with it. Raise it to let a refused pass run. Default 0.5.
	StaleLocalSweepMaxFraction float64

	// Cluster security (Enterprise)
	SharedSecret string // Shared secret for join authentication (HMAC-SHA256). All nodes must share the same value.
	TLSEnabled   bool   // Enable TLS for all inter-node communication (default: false)
	TLSCertFile  string // Path to TLS certificate file (PEM format)
	TLSKeyFile   string // Path to TLS private key file (PEM format)
	TLSCAFile    string // Optional: CA certificate for verifying peer certificates

	// RBAC cascade-on-delete soft cap (Enterprise, Phase A.2 Item 2).
	// DeleteOrganization / DeleteTeam in cluster mode pre-check the
	// descendant count (teams + roles + measurement_permissions +
	// token_memberships) before proposing the Raft command. If the count
	// exceeds this cap, the API returns 409 Conflict with a clear
	// operator-facing error telling them to delete sub-resources first.
	// Default 50000 sized to fit a comfortable apply duration on Arc
	// Enterprise's slowest target hardware; a pathological cascade past
	// this threshold can block the single-threaded runFSM goroutine long
	// enough to miss a Raft heartbeat (~5s default) and lose leadership
	// mid-apply.
	//
	// Set to 0 to disable the cap entirely (escape hatch for operators
	// who know their workload). DeleteRole's cascade is 1-level (only
	// measurement_permissions) and is not capped.
	RBACMaxCascadeDescendants int // (default: 50000; 0 = disabled)

	// SharedStorageMode enables Pattern 2 multi-writer deployments —
	// multiple RoleWriter nodes sharing a single object-storage backend
	// (S3, Azure Blob, MinIO) behind a load balancer. When true:
	//   - Writer-failover health-check loop is suppressed (no
	//     primary/standby distinction; LB does failover via retry).
	//   - IsPrimaryWriter() returns "is Raft leader" instead of
	//     singleton-writer semantics, so singleton background tasks
	//     (retention, CQ, delete, tiering migration, reconciliation) run on whichever
	//     node currently holds the cluster Raft leadership.
	//   - WAL replays un-flushed entries on writer restart for crash
	//     recovery (S3 PUTs are durable; only in-memory buffer is at
	//     risk on a writer crash).
	//   - Startup refuses if storage backend is local-filesystem;
	//     refuses if licenseClient.CanUseSharedStorageMultiWriter()
	//     is false. Requires FeatureSharedStorageMultiWriter license.
	//
	// Default false: one elected primary writer (local storage, or a
	// single-writer shared bucket, #1603). The Helm chart sets it from
	// storage.shared.multiWriter (#1606).
	//
	// See docs/progress/2026-05-26-multi-writer-pattern2.md.
	SharedStorageMode bool
}

// Load loads configuration from environment and config file
func Load() (*Config, error) {
	v := viper.New()

	// Set defaults
	setDefaults(v)

	// Environment variables
	v.SetEnvPrefix("ARC")
	v.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))
	v.AutomaticEnv()

	// Config file (optional) - TEMPORARILY DISABLED for initial testing
	// Load config file
	v.SetConfigName("arc")
	v.SetConfigType("toml")
	for _, p := range configSearchPaths {
		v.AddConfigPath(p)
	}

	if err := v.ReadInConfig(); err != nil {
		if _, ok := err.(viper.ConfigFileNotFoundError); !ok {
			return nil, fmt.Errorf("failed to read config: %w", err)
		}
		// Config file not found is OK, use defaults
	}

	// Parse max payload size
	maxPayloadSize, err := ParseSize(v.GetString("server.max_payload_size"))
	if err != nil {
		return nil, fmt.Errorf("invalid server.max_payload_size: %w", err)
	}
	// 0 cannot work: the HTTP server reads it as its own 4MB default and
	// MessagePack refuses every body. Kept loadable (a node that starts
	// today keeps starting), with the default in its place (#1383).
	var payloadWarning *LoadWarning
	if maxPayloadSize <= 0 {
		payloadWarning = &LoadWarning{
			Key:     "server.max_payload_size",
			Value:   v.GetString("server.max_payload_size"),
			Message: "server.max_payload_size is 0 or negative, which would refuse every write body: using the default " + DefaultMaxPayloadSize,
		}
		maxPayloadSize, _ = ParseSize(DefaultMaxPayloadSize)
	}
	maxConnections, err := parseMaxConnections(v.GetString("server.max_connections"))
	if err != nil {
		return nil, err
	}
	maxUnauthPayloadSize, unauthPayloadWarning, err := parseMaxUnauthenticatedPayloadSize(v.GetString("server.max_unauthenticated_payload_size"), maxPayloadSize)
	if err != nil {
		return nil, err
	}

	// Parse S3 cache size
	s3CacheSize, err := ParseSize(v.GetString("query.s3_cache_size"))
	if err != nil {
		return nil, fmt.Errorf("invalid query.s3_cache_size: %w", err)
	}

	// Compaction cycle budget uses Go duration syntax, e.g. 30m, 2h or 90s.
	cycleTimeout, err := time.ParseDuration(v.GetString("compaction.cycle_timeout"))
	if err != nil || cycleTimeout <= 0 {
		return nil, fmt.Errorf(
			"invalid compaction.cycle_timeout %q: must be a positive Go duration",
			v.GetString("compaction.cycle_timeout"),
		)
	}

	// One backup or restore run gets this long. Go duration syntax, e.g. 30m,
	// 2h or 90s, read the same way as compaction.cycle_timeout above because
	// that is the only existing duration key and there is no GetDuration call
	// in this repo.
	// Stream takeover timings (#1207), Go duration syntax.
	takeoverGrace, err := time.ParseDuration(v.GetString("cluster.stream_takeover_grace"))
	if err != nil || takeoverGrace < 10*time.Second {
		return nil, fmt.Errorf("invalid cluster.stream_takeover_grace %q: must be a Go duration of at least 10s", v.GetString("cluster.stream_takeover_grace"))
	}
	departedTTL, err := time.ParseDuration(v.GetString("cluster.stream_takeover_departed_ttl"))
	if err != nil || departedTTL < time.Minute {
		return nil, fmt.Errorf("invalid cluster.stream_takeover_departed_ttl %q: must be a Go duration of at least 1m", v.GetString("cluster.stream_takeover_departed_ttl"))
	}

	// Peer replication bandwidth cap (#397). Parsed as a size so "10MB" means
	// what it says: GetInt64 turns anything it cannot parse into 0, which is
	// "unlimited", and a negative value used to switch replication off.
	pullBytesPerSecond, err := ParseSize(v.GetString("cluster.replication_pull_bytes_per_second"))
	if err != nil {
		return nil, fmt.Errorf("invalid cluster.replication_pull_bytes_per_second %q: must be 0 (unlimited) or a positive size such as 10MB: %w", v.GetString("cluster.replication_pull_bytes_per_second"), err)
	}

	// math.IsNaN via self-comparison: NaN would disable the breaker silently.
	if f := v.GetFloat64("cluster.stale_local_sweep_max_fraction"); f != f || f <= 0 {
		return nil, fmt.Errorf("invalid cluster.stale_local_sweep_max_fraction %v: must be a number above 0 (above 1 never refuses a pass)", v.Get("cluster.stale_local_sweep_max_fraction"))
	}

	scanTimeout, err := time.ParseDuration(v.GetString("tiered_storage.scan_timeout"))
	if err != nil || scanTimeout <= 0 {
		return nil, fmt.Errorf(
			"invalid tiered_storage.scan_timeout %q: must be a positive Go duration",
			v.GetString("tiered_storage.scan_timeout"),
		)
	}

	// #1112: same shape as backup.operation_timeout and scan_timeout.
	migrationTimeout, err := parsePositiveDuration(v, "tiered_storage.migration_timeout")
	if err != nil {
		return nil, err
	}
	spokeSyncTimeout, err := parsePositiveDuration(v, "edge_sync.spoke.sync_timeout")
	if err != nil {
		return nil, err
	}
	deleteAfterSyncAckMaxAge, err := parsePositiveDuration(v, "edge_sync.spoke.delete_after_sync_ack_max_age")
	if err != nil {
		return nil, err
	}
	deleteAfterSyncDelay, err := time.ParseDuration(v.GetString("edge_sync.spoke.delete_after_sync_delay"))
	if err != nil || deleteAfterSyncDelay < 0 {
		return nil, fmt.Errorf("invalid edge_sync.spoke.delete_after_sync_delay %q: must be a Go duration of 0 or more", v.GetString("edge_sync.spoke.delete_after_sync_delay"))
	}
	spokeBundleTimeout, err := parsePositiveDuration(v, "edge_sync.spoke.bundle.timeout")
	if err != nil {
		return nil, err
	}
	hubImportTimeout, err := parsePositiveDuration(v, "edge_sync.import.timeout")
	if err != nil {
		return nil, err
	}
	spokeRelay, err := loadEdgeSyncRelay(v, "edge_sync.spoke.relay.", true)
	if err != nil {
		return nil, err
	}
	hubRelay, err := loadEdgeSyncRelay(v, "edge_sync.import.relay.", false)
	if err != nil {
		return nil, err
	}

	backupOperationTimeout, err := time.ParseDuration(v.GetString("backup.operation_timeout"))
	if err != nil || backupOperationTimeout <= 0 {
		return nil, fmt.Errorf(
			"invalid backup.operation_timeout %q: must be a positive Go duration",
			v.GetString("backup.operation_timeout"),
		)
	}

	// Backup targets (#1085 stage B2b-1). Discovered before the struct is
	// built because discovery can fail on a target NAME, which is a load-time
	// error like every other config shape error here.
	backupTargets, err := loadBackupTargets(v)
	if err != nil {
		return nil, err
	}

	// Build config from Viper (which includes defaults + env vars)
	cfg := &Config{
		Server: ServerConfig{
			Host:                          v.GetString("server.host"),
			Port:                          v.GetInt("server.port"),
			ReadTimeout:                   v.GetInt("server.read_timeout"),
			WriteTimeout:                  v.GetInt("server.write_timeout"),
			IdleTimeout:                   v.GetInt("server.idle_timeout"),
			ShutdownTimeout:               v.GetInt("server.shutdown_timeout"),
			StorageCredentialsFailReady:   v.GetBool("server.storage_credentials_fail_ready"),
			MaxPayloadSize:                maxPayloadSize,
			MaxUnauthenticatedPayloadSize: maxUnauthPayloadSize,
			MaxConnections:                maxConnections,
			TLSEnabled:                    v.GetBool("server.tls_enabled"),
			TLSCertFile:                   v.GetString("server.tls_cert_file"),
			TLSKeyFile:                    v.GetString("server.tls_key_file"),
		},
		FlightSQL: FlightSQLConfig{
			Enabled: v.GetBool("flight_sql.enabled"),
			Port:    v.GetInt("flight_sql.port"),
		},
		Database: DatabaseConfig{
			MaxConnections:             v.GetInt("database.max_connections"),
			MemoryLimit:                v.GetString("database.memory_limit"),
			ThreadCount:                v.GetInt("database.thread_count"),
			EnableWAL:                  v.GetBool("database.enable_wal"),
			Extensions:                 normalizeExtensionNames(parseTargetDatabases(v.Get("database.extensions"))),
			TempDirectory:              v.GetString("database.temp_directory"),
			ArcxExtensionPath:          v.GetString("database.arcx_extension_path"),
			PreserveInsertionOrder:     v.GetBool("database.preserve_insertion_order"),
			ExternalFileCache:          strings.ToLower(strings.TrimSpace(v.GetString("database.external_file_cache"))),
			AllocatorBackgroundThreads: v.GetBool("database.allocator_background_threads"),
		},
		Storage: StorageConfig{
			// Normalize once at load so the backend switch, the DuckDB
			// primary-S3 signal, and the tiering cold.Backend checks all key off
			// one canonical value ("s3"/"minio"/"local"); an operator writing
			// "S3" or " s3 " must not silently behave differently across sites.
			Backend:     strings.ToLower(strings.TrimSpace(v.GetString("storage.backend"))),
			LocalPath:   v.GetString("storage.local_path"),
			S3Bucket:    v.GetString("storage.s3_bucket"),
			S3Region:    v.GetString("storage.s3_region"),
			S3Endpoint:  v.GetString("storage.s3_endpoint"),
			S3AccessKey: v.GetString("storage.s3_access_key"),
			S3SecretKey: v.GetString("storage.s3_secret_key"),
			S3UseSSL:    v.GetBool("storage.s3_use_ssl"),
			S3PathStyle: v.GetBool("storage.s3_path_style"),
			S3Prefix:    v.GetString("storage.s3_prefix"),
			// Validated and made absolute by resolveS3CACertFiles.
			S3CACertFile:      v.GetString("storage.s3_ca_cert_file"),
			StartupWriteCheck: v.GetBool("storage.startup_write_check"),
			// Azure Blob Storage
			AzureConnectionString:   v.GetString("storage.azure_connection_string"),
			AzureAccountName:        v.GetString("storage.azure_account_name"),
			AzureAccountKey:         v.GetString("storage.azure_account_key"),
			AzureSASToken:           v.GetString("storage.azure_sas_token"),
			AzureContainer:          v.GetString("storage.azure_container"),
			AzurePrefix:             v.GetString("storage.azure_prefix"),
			AzureEndpoint:           v.GetString("storage.azure_endpoint"),
			AzureUseManagedIdentity: v.GetBool("storage.azure_use_managed_identity"),
			// Google Cloud Storage
			GCSBucket:          v.GetString("storage.gcs_bucket"),
			GCSPrefix:          v.GetString("storage.gcs_prefix"),
			GCSCredentialsFile: v.GetString("storage.gcs_credentials_file"),
			GCSEndpoint:        v.GetString("storage.gcs_endpoint"),
		},
		Ingest: IngestConfig{
			MaxBufferSize:            v.GetInt("ingest.max_buffer_size"),
			MaxBufferAgeMS:           v.GetInt("ingest.max_buffer_age_ms"),
			Compression:              v.GetString("ingest.compression"),
			UseDictionary:            v.GetBool("ingest.use_dictionary"),
			NumericDictionary:        v.GetBool("ingest.numeric_dictionary"),
			WriteStatistics:          v.GetBool("ingest.write_statistics"),
			DataPageVersion:          v.GetString("ingest.data_page_version"),
			MaxRowGroupRows:          v.GetInt("ingest.max_row_group_rows"),
			WritePageIndex:           v.GetBool("ingest.write_page_index"),
			FlushWorkers:             v.GetInt("ingest.flush_workers"),
			FlushQueueSize:           v.GetInt("ingest.flush_queue_size"),
			FlushTimeoutSeconds:      v.GetInt("ingest.flush_timeout_seconds"),
			ShardCount:               v.GetInt("ingest.shard_count"),
			SortKeys:                 v.GetStringSlice("ingest.sort_keys"),
			DefaultSortKeys:          v.GetString("ingest.default_sort_keys"),
			DecimalColumns:           v.GetStringSlice("ingest.decimal_columns"),
			DefaultDecimalColumns:    v.GetString("ingest.default_decimal_columns"),
			ImportWriteConcurrency:   v.GetInt("ingest.import_write_concurrency"),
			ImportQueueTimeoutMS:     v.GetInt("ingest.import_queue_timeout_ms"),
			WriteAdmissionWaitMS:     v.GetInt("ingest.write_admission_wait_ms"),
			WaitVisibleEnabled:       v.GetBool("ingest.wait_visible_enabled"),
			WaitVisibleMinIntervalMS: v.GetInt("ingest.wait_visible_min_interval_ms"),
		},
		Cache: CacheConfig{
			Enabled:    v.GetBool("cache.enabled"),
			MaxSizeMB:  v.GetInt("cache.max_size_mb"),
			DefaultTTL: v.GetInt("cache.default_ttl"),
		},
		Log: LogConfig{
			Level:  v.GetString("log.level"),
			Format: v.GetString("log.format"),
		},
		Auth: AuthConfig{
			Enabled:        v.GetBool("auth.enabled"),
			DBPath:         v.GetString("auth.db_path"),
			CacheTTL:       v.GetInt("auth.cache_ttl"),
			MaxCacheSize:   v.GetInt("auth.max_cache_size"),
			MetricsPublic:  v.GetBool("auth.metrics_public"),
			BootstrapToken: v.GetString("auth.bootstrap_token"),
			ForceBootstrap: v.GetBool("auth.force_bootstrap"),
			PlatformToken:  v.GetString("auth.platform_token"),
		},
		EdgeSync: EdgeSyncConfig{
			Enabled:                   v.GetBool("edge_sync.enabled"),
			HubID:                     v.GetString("edge_sync.hub_id"),
			MaxFileBytes:              int64(v.GetInt64("edge_sync.max_file_bytes")),
			MaxReconcileEntries:       v.GetInt("edge_sync.max_reconcile_entries"),
			StagingSweepMaxAgeHours:   v.GetInt("edge_sync.staging_sweep_max_age_hours"),
			CompactReceivedNamespaces: v.GetBool("edge_sync.compact_received_namespaces"),
			Import: EdgeSyncImportConfig{
				Enabled:     v.GetBool("edge_sync.import.enabled"),
				AllowedDirs: parseAllowedDirs(v.Get("edge_sync.import.allowed_dirs")),
				MaxFiles:    v.GetInt64("edge_sync.import.max_files"),
				Timeout:     hubImportTimeout,
				Relay:       hubRelay,
			},
			Spoke: EdgeSyncSpokeConfig{
				Enabled:                        v.GetBool("edge_sync.spoke.enabled"),
				SyncInterval:                   v.GetDuration("edge_sync.spoke.sync_interval"),
				SyncRetryInterval:              v.GetDuration("edge_sync.spoke.sync_retry_interval"),
				SyncTimeout:                    spokeSyncTimeout,
				DeleteAfterSync:                v.GetBool("edge_sync.spoke.delete_after_sync"),
				DeleteAfterSyncDelay:           deleteAfterSyncDelay,
				DeleteAfterSyncAcceptCompacted: v.GetBool("edge_sync.spoke.delete_after_sync_accept_compacted"),
				DeleteAfterSyncAckMaxAge:       deleteAfterSyncAckMaxAge,
				HubURL:                         v.GetString("edge_sync.spoke.hub_url"),
				SpokeID:                        v.GetString("edge_sync.spoke.spoke_id"),
				HubID:                          v.GetString("edge_sync.spoke.hub_id"),
				Secret:                         os.Getenv("ARC_EDGE_SYNC_SPOKE_SECRET"),
				HubToken:                       os.Getenv("ARC_EDGE_SYNC_HUB_TOKEN"),
				MaxAttempts:                    v.GetInt("edge_sync.spoke.max_attempts"),
				MaxConcurrent:                  v.GetInt("edge_sync.spoke.max_concurrent"),
				BatchSize:                      v.GetInt("edge_sync.spoke.batch_size"),
				LedgerRetentionDays:            v.GetInt("edge_sync.spoke.ledger_retention_days"),
				DeferCompactionUntilSynced:     v.GetBool("edge_sync.spoke.defer_compaction_until_synced"),
				Bundle: EdgeSyncBundleConfig{
					Enabled:     v.GetBool("edge_sync.spoke.bundle.enabled"),
					AllowedDirs: parseAllowedDirs(v.Get("edge_sync.spoke.bundle.allowed_dirs")),
					MaxFiles:    v.GetInt("edge_sync.spoke.bundle.max_files"),
					MaxBytes:    v.GetInt64("edge_sync.spoke.bundle.max_bytes"),
					Timeout:     spokeBundleTimeout,
				},
				Relay: spokeRelay,
			},
		},
		Compaction: CompactionConfig{
			Enabled:                     v.GetBool("compaction.enabled"),
			HourlySchedule:              v.GetString("compaction.hourly_schedule"),
			DailySchedule:               v.GetString("compaction.daily_schedule"),
			HourlyEnabled:               v.GetBool("compaction.hourly_enabled"),
			DailyEnabled:                v.GetBool("compaction.daily_enabled"),
			HourlyMinAgeHours:           v.GetInt("compaction.hourly_min_age_hours"),
			HourlyMinFiles:              v.GetInt("compaction.hourly_min_files"),
			DailyMinAgeHours:            v.GetInt("compaction.daily_min_age_hours"),
			DailyMinFiles:               v.GetInt("compaction.daily_min_files"),
			DailySkipFileAgeCheckDays:   v.GetInt("compaction.daily_skip_file_age_check_days"),
			MaxConcurrent:               v.GetInt("compaction.max_concurrent"),
			ExcludeDatabases:            v.GetStringSlice("compaction.exclude_databases"),
			CycleTimeout:                cycleTimeout,
			MaxFilesPerBatch:            v.GetInt("compaction.max_files_per_batch"),
			RefuseMisfiledInputs:        v.GetBool("compaction.refuse_misfiled_inputs"),
			TempDirectory:               v.GetString("compaction.temp_directory"),
			MemoryLimit:                 v.GetString("compaction.memory_limit"),
			Threads:                     v.GetInt("compaction.threads"),
			CompletionWatcherIntervalMS: v.GetInt("compaction.completion_watcher_interval_ms"),
			CompletionDir:               v.GetString("compaction.completion_dir"),
			CompletionOrphanTimeoutMS:   v.GetInt("compaction.completion_orphan_timeout_ms"),
		},
		WAL: WALConfig{
			Enabled:                 v.GetBool("wal.enabled"),
			Directory:               v.GetString("wal.directory"),
			SyncMode:                v.GetString("wal.sync_mode"),
			MaxSizeMB:               v.GetInt("wal.max_size_mb"),
			MaxAgeSeconds:           v.GetInt("wal.max_age_seconds"),
			RecoveryIntervalSeconds: v.GetInt("wal.recovery_interval_seconds"),
			RecoveryBatchSize:       v.GetInt("wal.recovery_batch_size"),
			BufferSize:              v.GetInt("wal.buffer_size"),
			SyncBytes:               v.GetInt64("wal.sync_bytes"),
			AckMode:                 v.GetString("wal.ack_mode"),
			AckTimeoutSeconds:       v.GetInt("wal.ack_timeout_seconds"),
			DiskPressureEnabled:     v.GetBool("wal.disk_pressure_enabled"),
			DiskMinFreeMB:           v.GetInt("wal.disk_min_free_mb"),
			MaxDirectoryMB:          v.GetInt("wal.max_directory_mb"),
		},
		Telemetry: TelemetryConfig{
			Enabled:         v.GetBool("telemetry.enabled"),
			Endpoint:        v.GetString("telemetry.endpoint"),
			IntervalSeconds: v.GetInt("telemetry.interval_seconds"),
			InstanceID:      strings.TrimSpace(v.GetString("telemetry.instance_id")),
			DataDir:         strings.TrimSpace(v.GetString("telemetry.data_dir")),
		},
		Delete: DeleteConfig{
			Enabled:               v.GetBool("delete.enabled"),
			ConfirmationThreshold: v.GetInt("delete.confirmation_threshold"),
			MaxRowsPerDelete:      v.GetInt("delete.max_rows_per_delete"),
			TimePruning:           v.GetBool("delete.time_pruning"),
		},
		Retention: RetentionConfig{
			Enabled: v.GetBool("retention.enabled"),
			DBPath:  v.GetString("retention.db_path"),
		},
		Iceberg: IcebergConfig{
			Enabled:                  v.GetBool("iceberg.enabled"),
			Warehouse:                v.GetString("iceberg.warehouse"),
			NamespacePrefix:          v.GetString("iceberg.namespace_prefix"),
			NamespaceMigrationDryRun: v.GetBool("iceberg.namespace_migration_dry_run"),
			ReconcileInterval:        v.GetInt("iceberg.reconcile_interval"),
			IngestExportInterval:     v.GetInt("iceberg.ingest_export_interval"),
			LoadExportMinInterval:    v.GetInt("iceberg.load_export_min_interval"),
			MinVersionAge:            v.GetInt("iceberg.min_version_age"),
			IngestAppendEnabled:      v.GetBool("iceberg.ingest_append_enabled"),
			IngestExportConcurrency:  v.GetInt("iceberg.ingest_export_concurrency"),
			ExportLagTableSeries:     v.GetInt("iceberg.export_lag_table_series"),
			ReconcileConcurrency:     v.GetInt("iceberg.reconcile_concurrency"),
			CatalogDBPath:            v.GetString("iceberg.catalog_db_path"),
			RetainSnapshots:          v.GetInt("iceberg.retain_snapshots"),
			OrphanSweepEnabled:       v.GetBool("iceberg.orphan_sweep_enabled"),
			ColdRescanInterval:       v.GetInt("iceberg.cold_rescan_interval"),
			Layout:                   strings.ToLower(strings.TrimSpace(v.GetString("iceberg.layout"))),
			RESTCatalogEnabled:       v.GetBool("iceberg.rest_catalog_enabled"),
			Glue: IcebergGlueConfig{
				Enabled:      v.GetBool("iceberg.glue.enabled"),
				Region:       strings.TrimSpace(v.GetString("iceberg.glue.region")),
				CatalogID:    strings.TrimSpace(v.GetString("iceberg.glue.catalog_id")),
				SyncInterval: v.GetInt("iceberg.glue.sync_interval"),
			},
		},
		ContinuousQuery: ContinuousQueryConfig{
			Enabled: v.GetBool("continuous_query.enabled"),
			DBPath:  v.GetString("continuous_query.db_path"),
		},
		Backup: BackupConfig{
			Enabled:          v.GetBool("backup.enabled"),
			LocalPath:        strings.TrimSpace(v.GetString("backup.local_path")),
			OperationTimeout: backupOperationTimeout,
			DefaultTarget:    strings.ToLower(strings.TrimSpace(v.GetString("backup.default_target"))),
			Targets:          backupTargets,
		},
		Metrics: MetricsConfig{
			TimeseriesRetentionMinutes: v.GetInt("metrics.timeseries_retention_minutes"),
			TimeseriesIntervalSeconds:  v.GetInt("metrics.timeseries_interval_seconds"),
		},
		MQTT: MQTTConfig{
			Enabled: v.GetBool("mqtt.enabled"),
		},
		Query: QueryConfig{
			Timeout:                       v.GetInt("query.timeout"),
			CancelOnClientDisconnect:      v.GetBool("query.cancel_on_client_disconnect"),
			SlowQueryThresholdMs:          v.GetInt("query.slow_query_threshold_ms"),
			FileTimePruning:               v.GetBool("query.file_time_pruning"),
			FileTimePruningMarginSeconds:  v.GetInt("query.file_time_pruning_margin_seconds"),
			MaxSQLLength:                  v.GetInt("query.max_sql_length"),
			StableSchema:                  v.GetBool("query.stable_schema"),
			StableSchemaBootstrap:         v.GetBool("query.stable_schema_bootstrap"),
			StableSchemaBootstrapMaxFiles: v.GetInt("query.stable_schema_bootstrap_max_files"),
			EmptyRangeAnchorScan:          v.GetBool("query.empty_range_anchor_scan"),
			FreshFlushEnabled:             v.GetBool("query.fresh_flush_enabled"),
			FreshFlushMinIntervalMS:       v.GetInt("query.fresh_flush_min_interval_ms"),
			FreshFlushMaxWaiters:          v.GetInt("query.fresh_flush_max_waiters"),
			EnableS3Cache:                 v.GetBool("query.enable_s3_cache"),
			S3CacheSize:                   s3CacheSize,
			S3CacheTTLSeconds:             v.GetInt("query.s3_cache_ttl_seconds"),
		},
		License: LicenseConfig{
			Key:      v.GetString("license.key"),
			FilePath: strings.TrimSpace(v.GetString("license.file_path")),
		},
		Scheduler: SchedulerConfig{
			RetentionSchedule: v.GetString("scheduler.retention_schedule"),
		},
		Reconciliation: ReconciliationConfig{
			Enabled:                   v.GetBool("reconciliation.enabled"),
			Schedule:                  v.GetString("reconciliation.schedule"),
			GraceWindowSeconds:        v.GetInt("reconciliation.grace_window_seconds"),
			ClockSkewAllowanceSeconds: v.GetInt("reconciliation.clock_skew_allowance_seconds"),
			PerPrefixTimeoutSeconds:   v.GetInt("reconciliation.per_prefix_timeout_seconds"),
			MaxRunDurationSeconds:     v.GetInt("reconciliation.max_run_duration_seconds"),
			MaxManifestSize:           v.GetInt("reconciliation.max_manifest_size"),
			MaxDeletesPerRun:          v.GetInt("reconciliation.max_deletes_per_run"),
			BatchSize:                 v.GetInt("reconciliation.batch_size"),
			DeletePreManifestOrphans:  v.GetBool("reconciliation.delete_pre_manifest_orphans"),
			ManifestOnlyDryRun:        v.GetBool("reconciliation.manifest_only_dry_run"),
			SamplePathsCap:            v.GetInt("reconciliation.sample_paths_cap"),
			MaxRootWalkDatabases:      v.GetInt("reconciliation.max_root_walk_databases"),
			RecheckConcurrency:        v.GetInt("reconciliation.recheck_concurrency"),
		},
		Cluster: ClusterConfig{
			Enabled:                    v.GetBool("cluster.enabled"),
			NodeID:                     v.GetString("cluster.node_id"),
			Role:                       v.GetString("cluster.role"),
			ClusterName:                v.GetString("cluster.cluster_name"),
			Seeds:                      parseSeeds(v.Get("cluster.seeds")),
			CoordinatorAddr:            v.GetString("cluster.coordinator_addr"),
			AdvertiseAddr:              v.GetString("cluster.advertise_addr"),
			HealthCheckInterval:        v.GetInt("cluster.health_check_interval"),
			IngestFenceAfterMs:         v.GetInt("cluster.ingest_fence_after_ms"),
			WALCoverage:                v.GetBool("cluster.wal_coverage"),
			StreamTakeover:             v.GetBool("cluster.stream_takeover"),
			StreamTakeoverGrace:        takeoverGrace,
			StreamTakeoverDepartedTTL:  departedTTL,
			StandbyStoreMaxBytes:       v.GetInt64("cluster.standby_store_max_bytes"),
			OriginStreamQueueBytes:     v.GetInt64("cluster.origin_stream_queue_bytes"),
			StaleLocalSweep:            v.GetBool("cluster.stale_local_sweep"),
			StaleLocalSweepMaxFraction: v.GetFloat64("cluster.stale_local_sweep_max_fraction"),
			HealthCheckTimeout:         v.GetInt("cluster.health_check_timeout"),
			UnhealthyThreshold:         v.GetInt("cluster.unhealthy_threshold"),
			HeartbeatInterval:          v.GetInt("cluster.heartbeat_interval"),
			HeartbeatTimeout:           v.GetInt("cluster.heartbeat_timeout"),
			// Raft configuration
			RaftDataDir:           v.GetString("cluster.raft_data_dir"),
			RaftBindAddr:          v.GetString("cluster.raft_bind_addr"),
			RaftAdvertiseAddr:     v.GetString("cluster.raft_advertise_addr"),
			RaftBootstrap:         v.GetBool("cluster.raft_bootstrap"),
			RaftElectionTimeout:   v.GetInt("cluster.raft_election_timeout"),
			RaftHeartbeatTimeout:  v.GetInt("cluster.raft_heartbeat_timeout"),
			RaftSnapshotInterval:  v.GetInt("cluster.raft_snapshot_interval"),
			RaftSnapshotThreshold: v.GetInt("cluster.raft_snapshot_threshold"),
			RaftPreVote:           v.GetBool("cluster.raft_pre_vote"),
			// Routing configuration
			RouteTimeout:           v.GetInt("cluster.route_timeout"),
			WriteForwardTimeoutMs:  v.GetInt("cluster.write_forward_timeout_ms"),
			ImportForwardTimeoutMs: v.GetInt("cluster.import_forward_timeout_ms"),
			RouteRetries:           v.GetInt("cluster.route_retries"),
			// Replication configuration
			ReplicationEnabled: v.GetBool("cluster.replication_enabled"),
			// Peer file replication (Enterprise Phase 2)
			ReplicationPullWorkers:                   v.GetInt("cluster.replication_pull_workers"),
			ReplicationPullBytesPerSecond:            pullBytesPerSecond,
			ReplicationQueueSize:                     v.GetInt("cluster.replication_queue_size"),
			ReplicationFetchTimeoutMs:                v.GetInt("cluster.replication_fetch_timeout_ms"),
			ReplicationServeTimeoutMs:                v.GetInt("cluster.replication_serve_timeout_ms"),
			ReplicationRetryMaxAttempts:              v.GetInt("cluster.replication_retry_max_attempts"),
			ReplicationCatchUpEnabled:                v.GetBool("cluster.replication_catchup_enabled"),
			ReplicationCatchUpBarrierTimeoutMs:       v.GetInt("cluster.replication_catchup_barrier_timeout_ms"),
			ReplicationCatchUpQueueHighWater:         v.GetFloat64("cluster.replication_catchup_queue_high_water"),
			ReplicationReconciliationIntervalSeconds: v.GetInt("cluster.replication_reconciliation_interval_seconds"),
			// Hard query gating during catch-up (#392)
			QueryGateOnCatchup: v.GetBool("cluster.query_gate_on_catchup"),
			// Sharding configuration (Phase 4)
			ShardingEnabled:           v.GetBool("cluster.sharding_enabled"),
			ShardingNumShards:         v.GetInt("cluster.sharding_num_shards"),
			ShardingShardKey:          v.GetString("cluster.sharding_shard_key"),
			ShardingReplicationFactor: v.GetInt("cluster.sharding_replication_factor"),
			ShardingRouteTimeout:      v.GetInt("cluster.sharding_route_timeout"),
			// Writer failover configuration
			FailoverEnabled:         v.GetBool("cluster.failover_enabled"),
			FailoverTimeoutSeconds:  v.GetInt("cluster.failover_timeout"),
			FailoverCooldownSeconds: v.GetInt("cluster.failover_cooldown"),
			// Cluster security
			SharedSecret: v.GetString("cluster.shared_secret"),
			TLSEnabled:   v.GetBool("cluster.tls_enabled"),
			TLSCertFile:  v.GetString("cluster.tls_cert_file"),
			TLSKeyFile:   v.GetString("cluster.tls_key_file"),
			TLSCAFile:    v.GetString("cluster.tls_ca_file"),
			// RBAC cascade-on-delete soft cap (Phase A.2 Item 2)
			RBACMaxCascadeDescendants: v.GetInt("cluster.rbac.max_cascade_descendants"),

			// Pattern 2 multi-writer (Phase A PR 1)
			SharedStorageMode: v.GetBool("cluster.shared_storage_mode"),
		},
		TieredStorage: TieredStorageConfig{
			Enabled:                       v.GetBool("tiered_storage.enabled"),
			MigrationSchedule:             v.GetString("tiered_storage.migration_schedule"),
			MigrationMaxConcurrent:        v.GetInt("tiered_storage.migration_max_concurrent"),
			MigrationBatchSize:            v.GetInt("tiered_storage.migration_batch_size"),
			DefaultHotMaxAgeDays:          v.GetInt("tiered_storage.default_hot_max_age_days"),
			MigrationHistoryRetentionDays: v.GetInt("tiered_storage.migration_history_retention_days"),
			ScanTimeout:                   scanTimeout,
			MigrationTimeout:              migrationTimeout,
			Cold: ColdTierConfig{
				Enabled: v.GetBool("tiered_storage.cold.enabled"),
				// Normalized like storage.backend so cold.Backend == "s3"/"azure"
				// checks key off one canonical value.
				Backend:                 strings.ToLower(strings.TrimSpace(v.GetString("tiered_storage.cold.backend"))),
				S3Bucket:                v.GetString("tiered_storage.cold.s3_bucket"),
				S3Region:                v.GetString("tiered_storage.cold.s3_region"),
				S3Endpoint:              v.GetString("tiered_storage.cold.s3_endpoint"),
				S3AccessKey:             v.GetString("tiered_storage.cold.s3_access_key"),
				S3SecretKey:             v.GetString("tiered_storage.cold.s3_secret_key"),
				S3UseSSL:                v.GetBool("tiered_storage.cold.s3_use_ssl"),
				S3PathStyle:             v.GetBool("tiered_storage.cold.s3_path_style"),
				S3Prefix:                v.GetString("tiered_storage.cold.s3_prefix"),
				S3CACertFile:            v.GetString("tiered_storage.cold.s3_ca_cert_file"),
				AzureContainer:          v.GetString("tiered_storage.cold.azure_container"),
				AzurePrefix:             v.GetString("tiered_storage.cold.azure_prefix"),
				AzureConnectionString:   v.GetString("tiered_storage.cold.azure_connection_string"),
				AzureAccountName:        v.GetString("tiered_storage.cold.azure_account_name"),
				AzureAccountKey:         v.GetString("tiered_storage.cold.azure_account_key"),
				AzureSASToken:           v.GetString("tiered_storage.cold.azure_sas_token"),
				AzureEndpoint:           v.GetString("tiered_storage.cold.azure_endpoint"),
				AzureUseManagedIdentity: v.GetBool("tiered_storage.cold.azure_use_managed_identity"),
				GCSBucket:               v.GetString("tiered_storage.cold.gcs_bucket"),
				GCSPrefix:               v.GetString("tiered_storage.cold.gcs_prefix"),
				GCSCredentialsFile:      v.GetString("tiered_storage.cold.gcs_credentials_file"),
				GCSEndpoint:             v.GetString("tiered_storage.cold.gcs_endpoint"),
			},
		},
		AuditLog: AuditLogConfig{
			Enabled:       v.GetBool("audit_log.enabled"),
			RetentionDays: v.GetInt("audit_log.retention_days"),
			IncludeReads:  v.GetBool("audit_log.include_reads"),
		},
		Governance: GovernanceConfig{
			Enabled:                  v.GetBool("governance.enabled"),
			DefaultRateLimitPerMin:   v.GetInt("governance.default_rate_limit_per_min"),
			DefaultRateLimitPerHour:  v.GetInt("governance.default_rate_limit_per_hour"),
			DefaultMaxQueriesPerHour: v.GetInt("governance.default_max_queries_per_hour"),
			DefaultMaxQueriesPerDay:  v.GetInt("governance.default_max_queries_per_day"),
			DefaultMaxRowsPerQuery:   v.GetInt("governance.default_max_rows_per_query"),
		},
		QueryManagement: QueryManagementConfig{
			Enabled:     v.GetBool("query_management.enabled"),
			HistorySize: v.GetInt("query_management.history_size"),
		},
	}

	// Under a detected cgroup limit, an unset database.memory_limit resolves to
	// that limit minus a fixed reserve for the memory DuckDB does not account
	// (#1367); see deriveDefaultDatabaseMemoryLimit. Resolved here, before
	// validation, so the startup log and DuckDB's SET see the value that runs.
	databaseMemoryLimitDerived := false
	if cfg.Database.MemoryLimit == "" {
		detected, source, ok := systemMemoryLimitFn()
		if limit := deriveDefaultDatabaseMemoryLimit(detected, source, ok); limit != "" {
			cfg.Database.MemoryLimit = limit
			cfg.Database.MemoryLimitFromCgroup = detected
			databaseMemoryLimitDerived = true
		}
	}
	if err := validateDuckDBMemoryLimit("database.memory_limit", cfg.Database.MemoryLimit); err != nil {
		return nil, err
	}
	switch cfg.Database.ExternalFileCache {
	case "auto", "true", "false":
	default:
		return nil, fmt.Errorf("database.external_file_cache must be auto, true or false, got %q", cfg.Database.ExternalFileCache)
	}
	if err := validateCompactionMemoryLimit(cfg.Compaction.MemoryLimit); err != nil {
		return nil, err
	}
	switch cfg.WAL.AckMode {
	case "auto", "queued", "durable":
	default:
		return nil, fmt.Errorf("wal.ack_mode must be auto, queued or durable, got %q", cfg.WAL.AckMode)
	}
	// "auto" is resolved first, so no later check ever sees it (#1499):
	// durable with the WAL on; queued with the WAL off (the key has no
	// effect) or with cluster.wal_coverage set, which durable does not
	// support (below). The explicit values keep their checks.
	// Coverage takes effect only on a clustered, local-storage writer with
	// the WAL on (enableWALCoverage in cmd/arc); the key alone is ignored,
	// with a warning, everywhere else.
	coverageInEffect := cfg.WAL.Enabled && cfg.Cluster.Enabled && cfg.Cluster.WALCoverage && !cfg.Cluster.SharedStorageMode
	if cfg.WAL.AckMode == "auto" {
		cfg.WAL.AckModeAuto = true
		switch {
		case !cfg.WAL.Enabled:
			cfg.WAL.AckMode = "queued"
		case coverageInEffect:
			cfg.WAL.AckMode = "queued"
			cfg.Warnings = append(cfg.Warnings, LoadWarning{
				Key:     "wal.ack_mode",
				Value:   "auto",
				Message: "wal.ack_mode = \"auto\" resolves to \"queued\" because cluster.wal_coverage is in effect on this writer: writes are acknowledged before their WAL entry is synced, and a crash can lose entries still queued or unsynced",
			})
		default:
			cfg.WAL.AckMode = "durable"
		}
	}
	// The covered append (cluster.wal_coverage) commits under the ingest shard
	// lock, where waiting for a sync would stall every writer to that
	// measurement: durable acknowledgement does not support it yet.
	// The periodic recovery pass ticks at this interval; time.NewTicker panics
	// on a value <= 0, and a DELETE refused after a flush failure waits for
	// that pass (#1938).
	if cfg.WAL.Enabled && cfg.WAL.RecoveryIntervalSeconds <= 0 {
		return nil, fmt.Errorf("wal.recovery_interval_seconds must be > 0 with wal.enabled = true (got %d)", cfg.WAL.RecoveryIntervalSeconds)
	}
	if !cfg.WAL.Enabled && cfg.WAL.AckMode == "durable" {
		cfg.Warnings = append(cfg.Warnings, LoadWarning{
			Key:     "wal.ack_mode",
			Value:   cfg.WAL.AckMode,
			Message: "wal.ack_mode = \"durable\" has no effect while wal.enabled = false: writes are acknowledged without a WAL",
		})
	}
	if cfg.WAL.AckMode == "durable" && coverageInEffect {
		return nil, fmt.Errorf("wal.ack_mode = \"durable\" is not supported with cluster.wal_coverage = true on a clustered writer")
	}
	if cfg.WAL.AckTimeoutSeconds < 0 {
		return nil, fmt.Errorf("wal.ack_timeout_seconds must be 0 (no bound) or positive, got %d", cfg.WAL.AckTimeoutSeconds)
	}
	if cfg.WAL.DiskMinFreeMB < 0 {
		return nil, fmt.Errorf("invalid wal.disk_min_free_mb value: %d (must be >= 0; 0 = max(512, 2 x wal.max_size_mb))", cfg.WAL.DiskMinFreeMB)
	}
	if cfg.WAL.MaxDirectoryMB < 0 {
		return nil, fmt.Errorf("invalid wal.max_directory_mb value: %d (must be >= 0; 0 = no cap)", cfg.WAL.MaxDirectoryMB)
	}
	if payloadWarning != nil {
		cfg.Warnings = append(cfg.Warnings, *payloadWarning)
	}
	if unauthPayloadWarning != nil {
		cfg.Warnings = append(cfg.Warnings, *unauthPayloadWarning)
	}
	// The cap must hold the active WAL file, the band the gate clears below
	// and a file of margin, or the gate could never clear (#676).
	if minDir := WALMinDirectoryMB(cfg.WAL.MaxSizeMB); cfg.WAL.MaxDirectoryMB > 0 && cfg.WAL.MaxDirectoryMB < minDir {
		cfg.Warnings = append(cfg.Warnings, LoadWarning{
			Key:     "wal.max_directory_mb",
			Value:   strconv.Itoa(cfg.WAL.MaxDirectoryMB),
			Message: fmt.Sprintf("wal.max_directory_mb is below four WAL files (4 x wal.max_size_mb = %d MB): raised to %d MB, or the WAL disk gate could never clear once on", minDir, minDir),
		})
		cfg.WAL.MaxDirectoryMB = minDir
	}
	if cfg.Compaction.Threads < 0 {
		return nil, fmt.Errorf("invalid compaction.threads value: %d (must be >= 0; 0 = auto)", cfg.Compaction.Threads)
	}
	if cfg.Ingest.ImportWriteConcurrency < 0 || cfg.Ingest.ImportWriteConcurrency > 1024 {
		return nil, fmt.Errorf("invalid ingest.import_write_concurrency value: %d (must be 0-1024; 0 = auto)", cfg.Ingest.ImportWriteConcurrency)
	}
	// 0 keeps the writer's own cap (one row group per flush). Anything else
	// below 1024 is a footer footgun — a cap of 1 writes one row group AND one
	// page-index entry per row (probe: 300 rows → 780 KB) — so it is rejected
	// like a negative value rather than silently clamped.
	if cfg.Ingest.MaxRowGroupRows != 0 && cfg.Ingest.MaxRowGroupRows < 1024 {
		return nil, fmt.Errorf("invalid ingest.max_row_group_rows value: %d (must be 0 or >= 1024; 0 = one row group per flush)", cfg.Ingest.MaxRowGroupRows)
	}
	if ms := cfg.Ingest.WaitVisibleMinIntervalMS; ms < MinWaitVisibleMinIntervalMS || ms > MaxWaitVisibleMinIntervalMS {
		return nil, fmt.Errorf("invalid ingest.wait_visible_min_interval_ms value: %d (must be between %d and %d: at least a second, so a measurement is flushed early at most 3600 times an hour; at most an hour, how long a measurement's last flush is remembered)",
			ms, MinWaitVisibleMinIntervalMS, MaxWaitVisibleMinIntervalMS)
	}
	if ms := cfg.Query.FreshFlushMinIntervalMS; ms < MinWaitVisibleMinIntervalMS || ms > MaxWaitVisibleMinIntervalMS {
		return nil, fmt.Errorf("invalid query.fresh_flush_min_interval_ms value: %d (must be between %d and %d: at least a second, so a measurement is flushed early at most 3600 times an hour; at most an hour, how long a measurement's last flush is remembered)",
			ms, MinWaitVisibleMinIntervalMS, MaxWaitVisibleMinIntervalMS)
	}
	if n := cfg.Query.FreshFlushMaxWaiters; n < 1 || n > MaxFreshFlushMaxWaiters {
		return nil, fmt.Errorf("invalid query.fresh_flush_max_waiters value: %d (must be between 1 and %d)", n, MaxFreshFlushMaxWaiters)
	}
	if cfg.Ingest.ImportQueueTimeoutMS < 0 {
		return nil, fmt.Errorf("invalid ingest.import_queue_timeout_ms value: %d (must be >= 0; 0 = until a slot frees)", cfg.Ingest.ImportQueueTimeoutMS)
	}
	if err = loadMQTTLimits(v, &cfg.MQTT); err != nil {
		return nil, err
	}
	if cfg.Ingest.MaxBufferedBytes, cfg.Ingest.MaxBufferedBytesAuto, err = parseMaxBufferedBytes(v.GetString("ingest.max_buffered_bytes")); err != nil {
		return nil, err
	}
	if cfg.Ingest.MaxWriteBytesInFlight, cfg.Ingest.MaxWriteBytesInFlightAuto, err = parseSizeOrAuto("ingest.max_write_bytes_in_flight", v.GetString("ingest.max_write_bytes_in_flight")); err != nil {
		return nil, err
	}
	if cfg.Ingest.MaxImportSize, err = ParseSize(v.GetString("ingest.max_import_size")); err != nil {
		return nil, fmt.Errorf("invalid ingest.max_import_size: %w (use a size such as \"500MB\")", err)
	}
	if cfg.Ingest.MaxImportSize < minMaxBufferedBytes || cfg.Ingest.MaxImportSize > maxMaxImportSize {
		return nil, fmt.Errorf("invalid ingest.max_import_size value %q: must be between 1MB and 64GB", v.GetString("ingest.max_import_size"))
	}
	if ms := cfg.Ingest.WriteAdmissionWaitMS; ms < 0 || ms > MaxWriteAdmissionWaitMS {
		return nil, fmt.Errorf("invalid ingest.write_admission_wait_ms value: %d (must be between 0 and %d; 0 = refuse at once)", ms, MaxWriteAdmissionWaitMS)
	}
	// A forwarded write waits here inside the forwarder's own timeout: a wait
	// that can outlast it turns a retryable 503 into a 504 "may have been
	// written" for a write this node then makes, and a retry duplicates it.
	if limitOn := cfg.Ingest.MaxWriteBytesInFlight > 0 || cfg.Ingest.MaxWriteBytesInFlightAuto; limitOn && cfg.Cluster.Enabled &&
		cfg.Cluster.WriteForwardTimeoutMs > 0 && cfg.Ingest.WriteAdmissionWaitMS >= cfg.Cluster.WriteForwardTimeoutMs {
		return nil, fmt.Errorf("invalid ingest.write_admission_wait_ms value: %d (must be below cluster.write_forward_timeout_ms, %d, with ingest.max_write_bytes_in_flight on: a forwarded write would time out at its forwarder while it waits here)",
			cfg.Ingest.WriteAdmissionWaitMS, cfg.Cluster.WriteForwardTimeoutMs)
	}
	// A negative max_concurrent would reach make(chan struct{}, m.MaxConcurrent)
	// in the compaction manager's cycle loop and panic the process at the first
	// scheduled cycle — NewManager only defaults the ZERO value. Fail fast here
	// instead; 0 remains "use the default of 2".
	if cfg.Compaction.MaxConcurrent < 0 {
		return nil, fmt.Errorf("invalid compaction.max_concurrent value: %d (must be >= 0; 0 = default)", cfg.Compaction.MaxConcurrent)
	}

	// Resolve the "auto" sentinels AFTER validation so everything downstream
	// (main.go wiring, the compaction manager, the subprocess) sees concrete
	// effective values and the startup config log shows what will actually run.
	if cfg.Compaction.MemoryLimit == "" {
		// A database.memory_limit Arc derived itself is not an operator's
		// limit: compaction keeps the sizing it had while the key was unset
		// (detected memory * 0.8 / (max_concurrent + 1)). Dividing the derived
		// value by max_concurrent instead would cut every subprocess's budget
		// on every container, and those subprocesses stop spilling and fail
		// below roughly 85 MB (#1369 review).
		dbLimit := cfg.Database.MemoryLimit
		if databaseMemoryLimitDerived {
			dbLimit = ""
		}
		cfg.Compaction.MemoryLimit = deriveCompactionMemoryLimit(dbLimit, cfg.Compaction.MaxConcurrent)
	}
	if cfg.Compaction.Threads == 0 {
		cfg.Compaction.Threads = getDefaultCompactionThreads(cfg.Compaction.MaxConcurrent)
	}

	// Trim storage identifiers in-place before validating. These build DuckDB
	// secret SCOPEs and sandbox allowlist URIs (s3://bucket/prefix/,
	// azure://container/) and feed cloud-client config; stray copy-paste
	// whitespace would pass an emptiness check but then produce opaque
	// connection/auth failures downstream. Endpoint/region are trimmed too: the
	// S3 endpoint is additionally scheme-stripped inside buildS3SecretSQL, but
	// the value handed to the Go storage client is otherwise raw, so trim here.
	cfg.Storage.S3Bucket = strings.TrimSpace(cfg.Storage.S3Bucket)
	cfg.Storage.S3Prefix = strings.TrimSpace(cfg.Storage.S3Prefix)
	cfg.Storage.S3Region = strings.TrimSpace(cfg.Storage.S3Region)
	cfg.Storage.S3Endpoint = strings.TrimSpace(cfg.Storage.S3Endpoint)
	cfg.Storage.AzureConnectionString = strings.TrimSpace(cfg.Storage.AzureConnectionString)
	// Credentials too: a value read from a file usually ends in a newline,
	// and every consumer (the backend, the DuckDB secret, the compaction
	// subprocess) must see the same string.
	cfg.Storage.AzureAccountKey = strings.TrimSpace(cfg.Storage.AzureAccountKey)
	cfg.Storage.AzureSASToken = strings.TrimSpace(cfg.Storage.AzureSASToken)
	cfg.Storage.AzureAccountName = strings.TrimSpace(cfg.Storage.AzureAccountName)
	cfg.Storage.AzureContainer = strings.TrimSpace(cfg.Storage.AzureContainer)
	cfg.Storage.AzurePrefix = strings.TrimSpace(cfg.Storage.AzurePrefix)
	cfg.Storage.AzureEndpoint = strings.TrimSpace(cfg.Storage.AzureEndpoint)
	cfg.Storage.GCSBucket = strings.TrimSpace(cfg.Storage.GCSBucket)
	cfg.Storage.GCSPrefix = strings.TrimSpace(cfg.Storage.GCSPrefix)
	cfg.Storage.GCSCredentialsFile = strings.TrimSpace(cfg.Storage.GCSCredentialsFile)
	cfg.Storage.GCSEndpoint = strings.TrimSpace(cfg.Storage.GCSEndpoint)

	// Validate the primary storage backend against the supported set and check
	// its required fields — fail fast at load rather than late in main.go's
	// backend switch. The supported set must match that switch
	// (cmd/arc/main.go): local / s3 / minio / azure / azblob / gcs.
	switch cfg.Storage.Backend {
	case "local":
		// No object-storage fields to validate.
	case "s3", "minio":
		// An S3-compatible primary backend with no bucket would build an
		// unscoped DuckDB credential-chain secret AND an empty sandbox s3://
		// allowlist, so every query read fails with an opaque DuckDB permission
		// error.
		if cfg.Storage.S3Bucket == "" {
			return nil, fmt.Errorf("storage.backend is %q but storage.s3_bucket is empty; set storage.s3_bucket", cfg.Storage.Backend)
		}
		if err := cfg.checkObjectPrefix("storage.s3_prefix", cfg.Storage.S3Prefix); err != nil {
			return nil, err
		}
	case "azure", "azblob":
		// An empty container yields an empty sandbox allowlist entry and opaque
		// query-time errors. An empty account name is worse: configureAzureAccess
		// gates on AzureAccountName != "", so an empty name silently creates NO
		// primary secret (and buildAzureSecretSQL would reject it anyway).
		// Account name is required UNLESS a connection string is supplied — the
		// connection string embeds the account identity, and the Go backend's
		// first auth case (internal/storage/azure_blob.go) authenticates from it
		// with AzureAccountName empty. Requiring the name unconditionally would
		// falsely reject a valid connection-string deployment.
		if cfg.Storage.AzureConnectionString == "" && cfg.Storage.AzureAccountName == "" {
			return nil, fmt.Errorf("storage.backend is %q but neither storage.azure_account_name nor storage.azure_connection_string is set; provide one", cfg.Storage.Backend)
		}
		if cfg.Storage.AzureContainer == "" {
			return nil, fmt.Errorf("storage.backend is %q but storage.azure_container is empty; set storage.azure_container", cfg.Storage.Backend)
		}
		if err := cfg.checkObjectPrefix("storage.azure_prefix", cfg.Storage.AzurePrefix); err != nil {
			return nil, err
		}
	case "gcs":
		if err := refuseGCSInFIPSBuild("storage.backend"); err != nil {
			return nil, err
		}
		// Same reasons as the S3 bucket guard: an empty bucket would build an
		// empty gs:// allowlist entry and a secret scoped to nothing.
		if cfg.Storage.GCSBucket == "" {
			return nil, fmt.Errorf("storage.backend is \"gcs\" but storage.gcs_bucket is empty; set storage.gcs_bucket")
		}
		if err := cfg.checkObjectPrefix("storage.gcs_prefix", cfg.Storage.GCSPrefix); err != nil {
			return nil, err
		}
		if err := checkGCSEndpoint("storage.gcs_endpoint", cfg.Storage.GCSEndpoint); err != nil {
			return nil, err
		}
	default:
		return nil, fmt.Errorf("storage.backend %q is invalid; must be \"local\", \"s3\", \"minio\", \"azure\", \"azblob\", or \"gcs\"", cfg.Storage.Backend)
	}

	// Cold tier (Enterprise tiered storage). Validate its backend and required
	// fields at startup — same rationale as the primary guards above: a missing
	// bucket/container surfaces only as an opaque tiering / query-time error
	// otherwise. The cold runtime switch (cmd/arc/main.go) handles exactly "s3",
	// "azure" and "gcs"; reject anything else loudly. Backend is normalized at load.
	// cold is a POINTER so the in-place trims persist to the real config struct,
	// not a copy.
	//
	// Gate on TieredStorage.Enabled AND Cold.Enabled to match the runtime: the
	// cold-tier path at cmd/arc/main.go is entered only under
	// `if cfg.TieredStorage.Enabled` (then a license check, then cold.Enabled).
	// Validating cold config when the parent tier is disabled would reject a
	// config the runtime ignores entirely — including OSS/unlicensed deploys with
	// a leftover cold.enabled=true — a false-positive boot failure.
	if cfg.TieredStorage.Enabled && cfg.TieredStorage.Cold.Enabled {
		cold := &cfg.TieredStorage.Cold
		cold.S3Bucket = strings.TrimSpace(cold.S3Bucket)
		cold.S3Prefix = strings.TrimSpace(cold.S3Prefix)
		cold.S3Region = strings.TrimSpace(cold.S3Region)
		cold.S3Endpoint = strings.TrimSpace(cold.S3Endpoint)
		cold.AzureConnectionString = strings.TrimSpace(cold.AzureConnectionString)
		cold.AzureAccountKey = strings.TrimSpace(cold.AzureAccountKey)
		cold.AzureSASToken = strings.TrimSpace(cold.AzureSASToken)
		cold.AzureAccountName = strings.TrimSpace(cold.AzureAccountName)
		cold.AzureContainer = strings.TrimSpace(cold.AzureContainer)
		cold.AzurePrefix = strings.TrimSpace(cold.AzurePrefix)
		cold.AzureEndpoint = strings.TrimSpace(cold.AzureEndpoint)
		cold.GCSBucket = strings.TrimSpace(cold.GCSBucket)
		cold.GCSPrefix = strings.TrimSpace(cold.GCSPrefix)
		cold.GCSCredentialsFile = strings.TrimSpace(cold.GCSCredentialsFile)
		cold.GCSEndpoint = strings.TrimSpace(cold.GCSEndpoint)
		switch cold.Backend {
		case "s3":
			if cold.S3Bucket == "" {
				return nil, fmt.Errorf("tiered_storage.cold.enabled is true and backend is \"s3\" but tiered_storage.cold.s3_bucket is empty; set tiered_storage.cold.s3_bucket")
			}
			// The cold keys are the asymmetric case and the reason this check
			// exists at load: an unusable cold prefix fails backend
			// construction at a call site that logs and CONTINUES with a nil
			// cold backend, so the tier would be silently dead. See
			// checkObjectPrefix.
			if err := cfg.checkObjectPrefix("tiered_storage.cold.s3_prefix", cold.S3Prefix); err != nil {
				return nil, err
			}
		case "azure":
			if cold.AzureConnectionString == "" && cold.AzureAccountName == "" {
				return nil, fmt.Errorf("tiered_storage.cold.enabled is true and backend is \"azure\" but neither tiered_storage.cold.azure_account_name nor tiered_storage.cold.azure_connection_string is set; provide one")
			}
			if cold.AzureContainer == "" {
				return nil, fmt.Errorf("tiered_storage.cold.enabled is true and backend is \"azure\" but tiered_storage.cold.azure_container is empty; set tiered_storage.cold.azure_container")
			}
			// Same reason as the cold S3 prefix above.
			if err := cfg.checkObjectPrefix("tiered_storage.cold.azure_prefix", cold.AzurePrefix); err != nil {
				return nil, err
			}
		case "gcs":
			// Refused here, not left to the factory: a cold backend that fails
			// to build leaves the node running without its cold tier.
			if err := refuseGCSInFIPSBuild("tiered_storage.cold.backend"); err != nil {
				return nil, err
			}
			if cold.GCSBucket == "" {
				return nil, fmt.Errorf("tiered_storage.cold.enabled is true and backend is \"gcs\" but tiered_storage.cold.gcs_bucket is empty; set tiered_storage.cold.gcs_bucket")
			}
			// Same reason as the cold S3 prefix above.
			if err := cfg.checkObjectPrefix("tiered_storage.cold.gcs_prefix", cold.GCSPrefix); err != nil {
				return nil, err
			}
			if err := checkGCSEndpoint("tiered_storage.cold.gcs_endpoint", cold.GCSEndpoint); err != nil {
				return nil, err
			}
		default:
			return nil, fmt.Errorf("tiered_storage.cold.enabled is true but tiered_storage.cold.backend %q is invalid; must be \"s3\", \"azure\" or \"gcs\"", cold.Backend)
		}
		if err := cfg.checkColdPrimaryOverlap(); err != nil {
			return nil, err
		}
	}

	// After both tiers' backends are validated: which tiers are S3 decides
	// which keys apply (#2045).
	caWarnings, err := cfg.resolveS3CACertFiles()
	if err != nil {
		return nil, err
	}
	cfg.Warnings = append(cfg.Warnings, caWarnings...)

	// Backup destinations (#1085 stage B2b-1), both gated on backup.enabled to
	// match the runtime: cmd/arc/main.go builds no backup destination when the
	// API is off, so refusing a configuration nothing would ever read is a
	// false-positive boot failure of exactly the shape the cold-tier gate
	// above avoids. A stray default_target left behind after disabling the
	// interface must not stop a node from booting.
	//
	// Target validation first, so a malformed target is reported as itself
	// rather than as whatever the overlap check made of it; the overlap
	// refusal second, because it needs a resolved destination.
	if cfg.Backup.Enabled {
		if err := cfg.validateBackupTargets(); err != nil {
			return nil, err
		}
		if err := cfg.checkBackupDestinationOverlap(); err != nil {
			return nil, err
		}
	}

	// Refuse a path that reaches read_parquet and could be read as a pattern.
	// Placed after the backup checks so an overlapping destination is still
	// reported as itself, and before the storage-identifier trims below, which
	// do not touch these two keys.
	if err := cfg.checkParquetReadRootsGlobSafe(); err != nil {
		return nil, err
	}

	// The packaged layout's two silent consequences (#1463): the unit's
	// ARC_BACKUP_LOCAL_PATH overriding an edited arc.toml, and backups an
	// earlier release left where this boot no longer looks.
	if w := backupLocalPathOverrideWarning(v, cfg); w != nil {
		cfg.Warnings = append(cfg.Warnings, *w)
	}
	if w := legacyBackupsWarning(v, cfg); w != nil {
		cfg.Warnings = append(cfg.Warnings, *w)
	}

	cfg.Warnings = append(cfg.Warnings, waitVisibleWarnings(cfg)...)
	cfg.Warnings = append(cfg.Warnings, freshFlushWarnings(cfg)...)

	cfg.ConfigFile = v.ConfigFileUsed()
	if w := shadowedConfigFilesWarning(cfg.ConfigFile); w != nil {
		cfg.Warnings = append(cfg.Warnings, *w)
	}

	if err := normalizeTelemetry(&cfg.Telemetry); err != nil {
		return nil, err
	}

	w, err := normalizeBootstrapToken(&cfg.Auth)
	if err != nil {
		return nil, err
	}
	if w != nil {
		cfg.Warnings = append(cfg.Warnings, *w)
	}
	w, err = validateBootstrapToken(cfg.Auth)
	if err != nil {
		return nil, err
	}
	if w != nil {
		cfg.Warnings = append(cfg.Warnings, *w)
	}
	w, err = normalizePlatformToken(&cfg.Auth)
	if err != nil {
		return nil, err
	}
	if w != nil {
		cfg.Warnings = append(cfg.Warnings, *w)
	}
	if err := validatePlatformToken(cfg.Auth, cfg.Cluster.Enabled); err != nil {
		return nil, err
	}

	// Iceberg export runs on a local or an S3 primary backend (#939). The reconciler walks the
	// single configured storage backend and publishes through iceberg-go's FileIO, which Arc
	// links for s3:// only, so Azure and GCS primaries are refused, as is a cold tier on anything
	// but S3 (a file migrated there would leave the Iceberg table). Refused at load time rather
	// than run an unsupported or corrupting configuration.
	if cfg.Iceberg.Enabled {
		if err := cfg.checkIcebergBackend(); err != nil {
			return nil, err
		}
		if cfg.TieredStorage.Enabled && cfg.TieredStorage.Cold.Enabled {
			if err := cfg.checkIcebergColdTier(); err != nil {
				return nil, err
			}
		}
		if cfg.Iceberg.ColdRescanInterval < 1 {
			return nil, fmt.Errorf("iceberg.cold_rescan_interval must be >= 1 (got %d): it is how long, in seconds, "+
				"a cached cold-tier listing is trusted", cfg.Iceberg.ColdRescanInterval)
		}
		if cfg.Iceberg.ReconcileInterval < 1 {
			return nil, fmt.Errorf("iceberg.reconcile_interval must be >= 1 (got %d): "+
				"it is the interval between reconcile passes, and values below 1 would not define a valid schedule", cfg.Iceberg.ReconcileInterval)
		}
		// 0 turns the trigger off. Otherwise at least minIcebergIngestExportInterval:
		// every export publishes a table version, and each stays on disk for
		// min_version_age, so a shorter interval only piles up metadata.
		if n := cfg.Iceberg.IngestExportInterval; n < 0 || (n > 0 && n < minIcebergIngestExportInterval) {
			return nil, fmt.Errorf("iceberg.ingest_export_interval must be 0 or at least %d (got %d): it is the least time, in seconds, "+
				"between two exports of a table that ingest causes; 0 turns that trigger off", minIcebergIngestExportInterval, n)
		}
		if n := cfg.Iceberg.LoadExportMinInterval; n < 0 || (n > 0 && (n < minIcebergIngestExportInterval ||
			cfg.Iceberg.IngestExportInterval == 0 || n > cfg.Iceberg.IngestExportInterval)) {
			return nil, fmt.Errorf("iceberg.load_export_min_interval must be 0 or between %d and iceberg.ingest_export_interval (%d), "+
				"which must be on (got %d): it is the least time, in seconds, between two exports of a table that REST catalog loads cause; 0 turns that off",
				minIcebergIngestExportInterval, cfg.Iceberg.IngestExportInterval, n)
		}
		if n := cfg.Iceberg.ExportLagTableSeries; n < 0 || n > maxIcebergExportLagTableSeries {
			return nil, fmt.Errorf("iceberg.export_lag_table_series must be between 0 and %d, got %d: how many tables get their own "+
				"export lag series on /metrics; 0 writes none", maxIcebergExportLagTableSeries, n)
		}
		if n := cfg.Iceberg.IngestExportConcurrency; n < 1 || n > maxIcebergIngestExportConcurrency {
			return nil, fmt.Errorf("iceberg.ingest_export_concurrency must be between 1 and %d, got %d: how many tables' ingest "+
				"appends run at once; 1 exports one table at a time", maxIcebergIngestExportConcurrency, n)
		}
		if n := cfg.Iceberg.ReconcileConcurrency; n < 0 || n > maxIcebergReconcileConcurrency {
			return nil, fmt.Errorf("iceberg.reconcile_concurrency must be between 0 and %d, got %d: how many tables' reconcile "+
				"passes run at once; 0 picks by the storage (4 on an object store, 1 on local storage), 1 reconciles one table at a time", maxIcebergReconcileConcurrency, n)
		}
		// A reader resolves a published version and opens it later; Glue names
		// one until its next sync. A version must stay on disk that long after
		// the next one is published (icebergMinVersionSpan).
		if span := icebergMinVersionSpan(cfg.Iceberg.Glue.Enabled, cfg.Iceberg.Glue.SyncInterval); cfg.Iceberg.MinVersionAge < span {
			// A value the operator wrote is refused. The default is raised
			// instead, with a warning: an upgrade must not stop a node whose
			// glue.sync_interval was already long.
			if v.InConfig("iceberg.min_version_age") || os.Getenv("ARC_ICEBERG_MIN_VERSION_AGE") != "" {
				return nil, fmt.Errorf("iceberg.min_version_age must be at least %d (got %d): it is how long, in seconds, a published "+
					"table version stays on disk after the next one is published, and a reader that resolved a version "+
					"(or Glue, until its next sync) must be able to open it", span, cfg.Iceberg.MinVersionAge)
			}
			cfg.Warnings = append(cfg.Warnings, LoadWarning{
				Key:   "iceberg.min_version_age",
				Value: strconv.Itoa(cfg.Iceberg.MinVersionAge),
				Message: fmt.Sprintf("iceberg.min_version_age raised from its default %d s to %d s: with iceberg.glue.sync_interval = %d, "+
					"Glue can name a published table version for that long after the next one is published",
					cfg.Iceberg.MinVersionAge, span, cfg.Iceberg.Glue.SyncInterval),
			})
			cfg.Iceberg.MinVersionAge = span
		}
		// Reject rather than silently treat as "keep every snapshot forever": an
		// operator setting 0 almost certainly means "keep no history", and the
		// unbounded reading grows table metadata without limit. 1 is the real
		// minimum ("keep only the current snapshot").
		if cfg.Iceberg.RetainSnapshots < 1 {
			return nil, fmt.Errorf("iceberg.retain_snapshots must be >= 1 (got %d): "+
				"it is the number of snapshots kept per table, and values below 1 would leave "+
				"snapshot and metadata growth unbounded", cfg.Iceberg.RetainSnapshots)
		}
		// A dot in the prefix puts one in every namespace component Arc builds, and iceberg-go
		// v0.7.0 keys such a namespace by a JSON encoding instead of the plain dotted string.
		// Arc does now handle that encoding -- it has to, because an edge-sync spoke ID may carry
		// a dot (#1129) -- so this is no longer a refusal of something unserveable. It stays a
		// refusal because it is the one case that is unserveable for NO reason: a prefix is a
		// free choice that affects every database on the node, every one of their warehouse
		// directories would carry the encoded spelling, and a plain prefix costs nothing.
		//
		// Keeping it also keeps the blast radius of the encoded form down to the spoke IDs that
		// genuinely need it, which is what makes the migration a bounded set rather than every
		// table on the node.
		if strings.Contains(cfg.Iceberg.NamespacePrefix, ".") {
			return nil, fmt.Errorf("iceberg.namespace_prefix must not contain a dot (got %q): "+
				"Arc builds one Iceberg namespace component per database as <prefix>_<database>, and the "+
				"Iceberg catalog addresses a dotted component through an encoded key, which would apply "+
				"to every database on this node; choose a prefix without a dot", cfg.Iceberg.NamespacePrefix)
		}
	}
	if err := cfg.checkIcebergGlue(); err != nil {
		return nil, err
	}
	// The catalog serves what the export publishes; without the export it
	// would be an empty catalog that looks like a working one.
	if cfg.Iceberg.RESTCatalogEnabled && !cfg.Iceberg.Enabled {
		return nil, fmt.Errorf("iceberg.rest_catalog_enabled=true requires iceberg.enabled=true: " +
			"the catalog serves the tables the Iceberg export publishes")
	}
	// Checked whether or not the export is on, so a typo is caught before
	// someone turns it on. Whether a colocated layout's warehouse is the
	// storage root is checked at wiring time, once both are resolved
	// (cmd/arc), because the default warehouse needs the backend.
	switch cfg.Iceberg.Layout {
	case "":
		cfg.Iceberg.Layout = IcebergLayoutWarehouse // set but empty, as unset
	case IcebergLayoutWarehouse, IcebergLayoutColocated:
	default:
		return nil, fmt.Errorf("iceberg.layout must be %q or %q (got %q)",
			IcebergLayoutWarehouse, IcebergLayoutColocated, cfg.Iceberg.Layout)
	}

	// The spoke secret must come from the environment. Refuse rather than
	// silently prefer it: a config-file secret that is ignored still leaks,
	// and leaving it in place makes the committed copy look load-bearing.
	//
	// InConfig, not IsSet: with AutomaticEnv in play IsSet also consults the
	// environment, so it fires on ARC_EDGE_SYNC_SPOKE_SECRET — the one way an
	// operator is supposed to supply the secret — and refuses to start in the
	// configuration this check exists to require. InConfig reads only the
	// parsed file, which is the thing being prohibited.
	if v.InConfig("edge_sync.spoke.secret") || v.InConfig("edge_sync.spoke.shared_secret") {
		return nil, fmt.Errorf("edge_sync.spoke.secret must not be set in the configuration file; " +
			"supply it via the ARC_EDGE_SYNC_SPOKE_SECRET environment variable so a write credential " +
			"is not stored in a file that gets copied, backed up, and committed")
	}
	// #2028: the managed host's admin credential, under the same rule. A
	// value in arc.toml would also be copied into every backup that includes
	// the configuration.
	if v.InConfig("auth.platform_token") {
		return nil, fmt.Errorf("auth.platform_token must not be set in the configuration file; " +
			"supply it via the ARC_AUTH_PLATFORM_TOKEN environment variable so an admin credential " +
			"is not stored in a file that gets copied, backed up, and committed")
	}
	if v.InConfig("edge_sync.spoke.hub_token") {
		return nil, fmt.Errorf("edge_sync.spoke.hub_token must not be set in the configuration file; " +
			"supply it via the ARC_EDGE_SYNC_HUB_TOKEN environment variable so a write credential " +
			"is not stored in a file that gets copied, backed up, and committed")
	}

	if cfg.EdgeSync.Spoke.DeleteAfterSync {
		if err := checkDeleteAfterSync(cfg); err != nil {
			return nil, err
		}
	}

	if cfg.EdgeSync.Spoke.Enabled {
		if cfg.EdgeSync.Spoke.SyncInterval < time.Second {
			return nil, fmt.Errorf("edge_sync.spoke.sync_interval must be at least 1s (got %s)", cfg.EdgeSync.Spoke.SyncInterval)
		}
		if cfg.EdgeSync.Spoke.SyncRetryInterval < time.Second || cfg.EdgeSync.Spoke.SyncRetryInterval >= cfg.EdgeSync.Spoke.SyncInterval {
			return nil, fmt.Errorf("edge_sync.spoke.sync_retry_interval must be at least 1s and shorter than sync_interval (got %s)", cfg.EdgeSync.Spoke.SyncRetryInterval)
		}
		if cfg.EdgeSync.Spoke.HubURL == "" {
			return nil, fmt.Errorf("edge_sync.spoke.enabled=true requires edge_sync.spoke.hub_url")
		}
		// Parsed, not prefix-matched. The transport builds request URLs by
		// concatenating endpoint paths onto this value, so a fragment or query
		// string swallows the path — "https://hub#f" + "/api/v1/sync/file"
		// requests "/" with the endpoint buried in the fragment, and the hub
		// answers with something that looks nothing like a config error.
		hubURL, err := url.Parse(cfg.EdgeSync.Spoke.HubURL)
		if err != nil {
			return nil, fmt.Errorf("edge_sync.spoke.hub_url %q is not a valid URL: %w", cfg.EdgeSync.Spoke.HubURL, err)
		}
		if hubURL.Scheme != "http" && hubURL.Scheme != "https" {
			return nil, fmt.Errorf("edge_sync.spoke.hub_url %q must start with http:// or https://", cfg.EdgeSync.Spoke.HubURL)
		}
		if hubURL.Host == "" {
			return nil, fmt.Errorf("edge_sync.spoke.hub_url %q has no host", cfg.EdgeSync.Spoke.HubURL)
		}
		if hubURL.RawQuery != "" || hubURL.Fragment != "" {
			return nil, fmt.Errorf("edge_sync.spoke.hub_url %q must not carry a query string or fragment: "+
				"endpoint paths are appended to it, and either one would swallow them", cfg.EdgeSync.Spoke.HubURL)
		}
		if cfg.EdgeSync.Spoke.SpokeID == "" {
			return nil, fmt.Errorf("edge_sync.spoke.enabled=true requires edge_sync.spoke.spoke_id (the ID registered on the hub)")
		}

		// Negative tuning values are rejected rather than clamped silently.
		// batch_size in particular reaches a make() capacity on the sync path,
		// so a negative one crashes the spoke on the pass it was configured
		// for; the agent clamps defensively, but an operator who typed it
		// should be told at startup rather than have it quietly ignored.
		if cfg.EdgeSync.Spoke.BatchSize < 0 {
			return nil, fmt.Errorf("edge_sync.spoke.batch_size must be >= 0 (got %d); 0 means \"offer the whole backlog in one reconcile\"",
				cfg.EdgeSync.Spoke.BatchSize)
		}
		if cfg.EdgeSync.Spoke.MaxAttempts < 0 {
			return nil, fmt.Errorf("edge_sync.spoke.max_attempts must be >= 0 (got %d); 0 means \"use the default\"",
				cfg.EdgeSync.Spoke.MaxAttempts)
		}
		if cfg.EdgeSync.Spoke.MaxConcurrent < 0 {
			return nil, fmt.Errorf("edge_sync.spoke.max_concurrent must be >= 0 (got %d); 0 means \"use the default\"",
				cfg.EdgeSync.Spoke.MaxConcurrent)
		}
		if cfg.EdgeSync.Spoke.HubID == "" {
			return nil, fmt.Errorf("edge_sync.spoke.enabled=true requires edge_sync.spoke.hub_id: " +
				"it is bound into every request's HMAC and must match the remote hub's edge_sync.hub_id, " +
				"so a wrong or missing value fails every request")
		}
		if cfg.EdgeSync.Spoke.Secret == "" {
			return nil, fmt.Errorf("edge_sync.spoke.enabled=true requires the ARC_EDGE_SYNC_SPOKE_SECRET environment variable; " +
				"it is the secret the hub issued when this spoke was registered")
		}
	}

	// Checked independently of EdgeSync.Enabled: a hub that only takes drives
	// has no reason to expose the network receive endpoints.
	if cfg.EdgeSync.Import.Enabled {
		if len(cfg.EdgeSync.Import.AllowedDirs) == 0 {
			return nil, fmt.Errorf("edge_sync.import.enabled=true requires " +
				"edge_sync.import.allowed_dirs: a bundle is read from a raw filesystem path " +
				"outside the storage root, so the permitted roots must be stated explicitly")
		}
		if err := requireAbsoluteAllowedDirs("edge_sync.import.allowed_dirs", cfg.EdgeSync.Import.AllowedDirs); err != nil {
			return nil, err
		}
		if cfg.EdgeSync.HubID == "" {
			return nil, fmt.Errorf("edge_sync.import.enabled=true requires edge_sync.hub_id: " +
				"a bundle names the hub it is destined for, and one addressed elsewhere is refused")
		}
		if cfg.EdgeSync.Import.MaxFiles < 0 {
			return nil, fmt.Errorf("edge_sync.import.max_files must be >= 0 (got %d); 0 means \"use the default\"",
				cfg.EdgeSync.Import.MaxFiles)
		}
	}

	// Checked independently of Spoke.Enabled: a fully air-gapped spoke exports
	// bundles and never runs the network path, so it has no hub URL and no
	// reason to enable the sync agent at all.
	if cfg.EdgeSync.Spoke.Bundle.Enabled {
		if len(cfg.EdgeSync.Spoke.Bundle.AllowedDirs) == 0 {
			return nil, fmt.Errorf("edge_sync.spoke.bundle.enabled=true requires " +
				"edge_sync.spoke.bundle.allowed_dirs: a bundle is written to a raw filesystem " +
				"path outside the storage root, so the permitted roots must be stated explicitly")
		}
		if err := requireAbsoluteAllowedDirs("edge_sync.spoke.bundle.allowed_dirs", cfg.EdgeSync.Spoke.Bundle.AllowedDirs); err != nil {
			return nil, err
		}
		// Identity is bound into the bundle MAC, so the hub cannot accept a
		// bundle that does not name both sides.
		if cfg.EdgeSync.Spoke.SpokeID == "" {
			return nil, fmt.Errorf("edge_sync.spoke.bundle.enabled=true requires edge_sync.spoke.spoke_id")
		}
		if cfg.EdgeSync.Spoke.HubID == "" {
			return nil, fmt.Errorf("edge_sync.spoke.bundle.enabled=true requires edge_sync.spoke.hub_id " +
				"(the hub the bundle is destined for)")
		}
		// Checked here too, not only under Spoke.Enabled: an air-gap-only spoke
		// never enters that block, and without this the missing secret surfaced
		// as a late fatal from an internal constructor AFTER a full startup —
		// naming a Go type rather than the environment variable to set, to the
		// operator least able to iterate on it.
		if cfg.EdgeSync.Spoke.Secret == "" {
			return nil, fmt.Errorf("edge_sync.spoke.bundle.enabled=true requires the " +
				"ARC_EDGE_SYNC_SPOKE_SECRET environment variable: it signs the bundle manifest, " +
				"and the hub rejects an unsigned bundle")
		}
		if cfg.EdgeSync.Spoke.Bundle.MaxFiles < 0 {
			return nil, fmt.Errorf("edge_sync.spoke.bundle.max_files must be >= 0 (got %d); 0 means \"use the default\"",
				cfg.EdgeSync.Spoke.Bundle.MaxFiles)
		}
		if cfg.EdgeSync.Spoke.Bundle.MaxBytes < 0 {
			return nil, fmt.Errorf("edge_sync.spoke.bundle.max_bytes must be >= 0 (got %d); 0 means \"use the default\"",
				cfg.EdgeSync.Spoke.Bundle.MaxBytes)
		}
	}

	if err := cfg.validateEdgeSyncRelay(); err != nil {
		return nil, err
	}

	// A hub without an ID cannot authenticate anything: hub_id is bound into
	// every request MAC, so an empty value would mean every spoke signs for
	// the same anonymous hub and a request captured at one could be replayed
	// at another. Refuse at load rather than start an unsafe listener.
	if cfg.EdgeSync.Enabled {
		if cfg.EdgeSync.HubID == "" {
			return nil, fmt.Errorf("edge_sync.enabled=true requires edge_sync.hub_id to be set: " +
				"it is bound into every spoke request's HMAC, so an empty value would let a request " +
				"captured at one hub be replayed at another")
		}
		if strings.ContainsAny(cfg.EdgeSync.HubID, "\x00/\\") {
			return nil, fmt.Errorf("edge_sync.hub_id %q may not contain a path separator or NUL byte", cfg.EdgeSync.HubID)
		}
		// Control characters would land in logs and error messages verbatim.
		// No forgery consequence (hub_id is length-prefixed into the MAC and
		// never used as a path) — this is log-injection hygiene.
		for _, r := range cfg.EdgeSync.HubID {
			if r < 0x20 || r == 0x7f {
				return nil, fmt.Errorf("edge_sync.hub_id may not contain control characters")
			}
		}
		if len(cfg.EdgeSync.HubID) > 128 {
			return nil, fmt.Errorf("edge_sync.hub_id is %d bytes; the maximum is 128", len(cfg.EdgeSync.HubID))
		}
		if cfg.EdgeSync.MaxReconcileEntries <= 0 {
			return nil, fmt.Errorf("edge_sync.max_reconcile_entries must be > 0 (got %d)", cfg.EdgeSync.MaxReconcileEntries)
		}
		// An upper bound matters as much as the lower one: this cap is what
		// bounds a pre-authentication memory claim, so a value large enough to
		// make it meaningless defeats its only purpose. 1,000,000 entries is
		// already ~190MB of body at a realistic entry size.
		const maxReconcileEntriesCeiling = 1_000_000
		if cfg.EdgeSync.MaxReconcileEntries > maxReconcileEntriesCeiling {
			return nil, fmt.Errorf("edge_sync.max_reconcile_entries is %d; the maximum is %d "+
				"(the cap exists to bound a pre-auth memory claim, so an unbounded value defeats it)",
				cfg.EdgeSync.MaxReconcileEntries, maxReconcileEntriesCeiling)
		}
		if cfg.EdgeSync.MaxFileBytes <= 0 {
			return nil, fmt.Errorf("edge_sync.max_file_bytes must be > 0 (got %d)", cfg.EdgeSync.MaxFileBytes)
		}
		// The global body limit is enforced by fasthttp BEFORE the handler
		// runs, so a per-upload cap above it could never take effect and the
		// operator would silently get the smaller bound.
		if cfg.EdgeSync.MaxFileBytes > cfg.Server.MaxPayloadSize {
			return nil, fmt.Errorf("edge_sync.max_file_bytes (%d) exceeds server.max_payload_size (%d); "+
				"the server limit is enforced first, so the larger value would never apply",
				cfg.EdgeSync.MaxFileBytes, cfg.Server.MaxPayloadSize)
		}
	}

	if err := checkMaxSQLLength(cfg.Query.MaxSQLLength, cfg.Server.MaxPayloadSize); err != nil {
		return nil, err
	}
	if err := validateFlightSQLConfig(cfg.FlightSQL, cfg.Server); err != nil {
		return nil, err
	}

	return cfg, nil
}

// DefaultMaxSQLLength is query.max_sql_length's default, the cap Arc always
// had. MinMaxSQLLength and MaxSQLLengthCeiling bound what it accepts: below
// the floor ordinary queries stop fitting, and above the ceiling one query's
// validation and rewrite cost too much CPU before DuckDB starts.
//
// That cost is linear in the query's length since #1479, but depends on its
// shape. Measured for a whole request at the ceiling (1 MiB): a JOIN chain
// about 1.7 s, a run of `FROM x` about 2.3 s, and a comma join of 2-byte
// references (`FROM x,x,x…`, the worst shape) about 4.1 s, of which
// validation, the rewrite and DuckDB's parse each take about a third. No
// rewrite pass scans another's output since #1482, and query.timeout stops
// the rewrite. At the 10 KB default the worst shape costs about 0.2 s.
// Raising the cap trades that CPU for longer queries.
const (
	DefaultMaxSQLLength = 10000
	MinMaxSQLLength     = 1000
	MaxSQLLengthCeiling = 1 << 20
)

func checkMaxSQLLength(n int, maxPayload int64) error {
	if n < MinMaxSQLLength || n > MaxSQLLengthCeiling {
		return fmt.Errorf("query.max_sql_length is %d; it must be between %d and %d bytes",
			n, MinMaxSQLLength, MaxSQLLengthCeiling)
	}
	// The body limit is enforced before the handler runs, and the SQL travels
	// inside a JSON or MessagePack body, so a cap at or above it never applies.
	if maxPayload > 0 && int64(n) >= maxPayload {
		return fmt.Errorf("query.max_sql_length (%d) must be smaller than server.max_payload_size (%d); "+
			"the request body carrying the SQL is limited first", n, maxPayload)
	}
	return nil
}

func validateFlightSQLConfig(flight FlightSQLConfig, server ServerConfig) error {
	if !flight.Enabled {
		return nil
	}
	if flight.Port < 1 || flight.Port > 65535 {
		return fmt.Errorf("flight_sql.port must be between 1 and 65535 (got %d)", flight.Port)
	}
	if flight.Port == server.Port {
		return fmt.Errorf("flight_sql.port must differ from server.port (%d)", server.Port)
	}
	return nil
}

// parsePositiveDuration reads a duration key as a Go duration string and
// refuses anything that does not parse or is not positive, naming the key and
// the value. Validated at load whether or not the feature is enabled, as
// backup.operation_timeout is: the error is printed before the logger exists,
// so the operator sees the value (#1112).
func parsePositiveDuration(v *viper.Viper, key string) (time.Duration, error) {
	d, err := time.ParseDuration(v.GetString(key))
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("invalid %s %q: must be a positive Go duration", key, v.GetString(key))
	}
	return d, nil
}

// checkDeleteAfterSync refuses edge_sync.spoke.delete_after_sync where it
// cannot be safe (phase 3a). It deletes edge data on the hub's word, so:
//   - the network path, bundle export or the relay must be on: the hub
//     verifies a file in a reconcile or in a signed bundle acknowledgment;
//   - not on a cluster node: a delete there would have to go through the Raft
//     manifest first, which this does not do;
//   - with the network path on, the hub must be reached over https or on a
//     loopback host: the verify response is not signed, and a forged "held"
//     would delete files (a bundle acknowledgment is signed);
//   - the delay must be shorter than ledger retention, or rows would be
//     pruned before they could ever be verified.
func checkDeleteAfterSync(cfg *Config) error {
	s := cfg.EdgeSync.Spoke
	if !s.Active() {
		return fmt.Errorf("edge_sync.spoke.delete_after_sync requires edge_sync.spoke.enabled, edge_sync.spoke.bundle.enabled or edge_sync.spoke.relay.enabled: the hub must verify a file, over the network or in a signed bundle acknowledgment, before the spoke deletes it")
	}
	if cfg.Cluster.Enabled {
		return fmt.Errorf("edge_sync.spoke.delete_after_sync is not supported on a cluster node (cluster.enabled)")
	}
	if s.LedgerRetentionDays > 0 && s.DeleteAfterSyncDelay >= time.Duration(s.LedgerRetentionDays)*24*time.Hour {
		return fmt.Errorf("edge_sync.spoke.delete_after_sync_delay (%s) must be shorter than edge_sync.spoke.ledger_retention_days (%d days)", s.DeleteAfterSyncDelay, s.LedgerRetentionDays)
	}
	if s.ExportsBundles() && s.DeleteAfterSyncDelay >= s.DeleteAfterSyncAckMaxAge {
		return fmt.Errorf("edge_sync.spoke.delete_after_sync_delay (%s) must be shorter than edge_sync.spoke.delete_after_sync_ack_max_age (%s): no acknowledged file could ever be deleted", s.DeleteAfterSyncDelay, s.DeleteAfterSyncAckMaxAge)
	}
	if !s.Enabled {
		// Air-gapped or relay-only: acks are HMAC-signed with the spoke secret, so the
		// https requirement below (an unsigned network answer) does not apply.
		return nil
	}
	u, err := url.Parse(s.HubURL)
	if err != nil {
		return fmt.Errorf("edge_sync.spoke.delete_after_sync: invalid edge_sync.spoke.hub_url: %w", err)
	}
	if u.Scheme != "https" {
		host := u.Hostname()
		ip := net.ParseIP(host)
		if host != "localhost" && (ip == nil || !ip.IsLoopback()) {
			return fmt.Errorf("edge_sync.spoke.delete_after_sync requires an https edge_sync.spoke.hub_url (or a loopback host): the hub's verify answer decides which local files are deleted, and it is not signed")
		}
	}
	return nil
}

func setDefaults(v *viper.Viper) {
	// Server defaults.
	//
	// server.host default is empty (not "0.0.0.0"): the listeners bind
	// ":<port>" on network "tcp", the dual-stack wildcard (IPv4 and IPv6
	// where the host has IPv6, #2091). Explicit "0.0.0.0" is IPv4-only —
	// see api.ListenNetwork.
	v.SetDefault("server.host", "")
	v.SetDefault("server.port", 8000)
	v.SetDefault("server.read_timeout", 30)
	v.SetDefault("server.storage_credentials_fail_ready", false)
	v.SetDefault("server.write_timeout", 30)
	v.SetDefault("server.idle_timeout", 120)
	v.SetDefault("server.shutdown_timeout", 30)
	// Max payload size default - 1GB
	v.SetDefault("server.max_payload_size", DefaultMaxPayloadSize)
	v.SetDefault("server.max_unauthenticated_payload_size", "0") // off (#2031)
	v.SetDefault("server.max_connections", 0)                    // 0 = derived from the open-file limit (#2093)
	// TLS defaults - disabled by default for backward compatibility
	v.SetDefault("server.tls_enabled", false)
	v.SetDefault("server.tls_cert_file", "")
	v.SetDefault("server.tls_key_file", "")
	v.SetDefault("flight_sql.enabled", false)
	v.SetDefault("flight_sql.port", 50051)

	// Database defaults - dynamically calculated based on system resources
	v.SetDefault("database.max_connections", getDefaultMaxConnections())
	// Empty means "auto", resolved in Load. Without a cgroup memory limit it
	// stays empty and DuckDB performs its own detection (duckdb::CGroups::
	// GetMemoryLimit is in the linked library), defaulting to 80% of what it
	// finds: measured, a 36 GiB host yields 28.7 GiB. Under a detected cgroup
	// limit Load sets the limit minus a fixed reserve instead (#1367), because
	// DuckDB's 80% left too little for the memory it does not account; see
	// deriveDefaultDatabaseMemoryLimit. Arc once derived this from
	// runtime.NumCPU(), which cannot see a CPU quota, and set 32 GB inside a 2Gi
	// container (#1026); the derivation reads the memory limit itself.
	//
	// An explicit value still wins; SetDefault only fills an absent key.
	v.SetDefault("database.memory_limit", "")
	// Zero means "leave DuckDB's own value": configureDatabase only issues
	// SET GLOBAL threads when this is > 0. DuckDB reads cpu.max, so it gets the
	// container's quota, where runtime.NumCPU() reported the host's core count
	// and produced SET GLOBAL threads=64 in a 2-CPU pod (#1026).
	//
	// A licensed-core cap can still replace this zero, but only when the licence
	// is below the MACHINE's core count — the bound on what DuckDB would pick
	// unaided — and the value it writes is clamped by EffectiveCores so enforcing
	// a licence cannot raise the count past the quota (#1030,
	// applyLicenseCoreLimits in cmd/arc/main.go).
	v.SetDefault("database.thread_count", 0)
	v.SetDefault("database.enable_wal", true)
	v.SetDefault("database.extensions", []string{})
	v.SetDefault("database.temp_directory", "./.tmp")           // DuckDB query spill files (overflow, sort, join). Orphans swept at startup.
	v.SetDefault("database.arcx_extension_path", "")            // Enterprise-only; gated by licenseClient.CanUseArcx()
	v.SetDefault("database.preserve_insertion_order", false)    // false = SQL-standard unordered results; ORDER BY queries unaffected
	v.SetDefault("database.allocator_background_threads", true) // #2032: purge DuckDB's freed query memory
	v.SetDefault("database.external_file_cache", "auto")        // auto = off when all data is local, on when S3/Azure/GCS may be read (#1372)

	// Storage defaults
	v.SetDefault("storage.backend", "local")
	v.SetDefault("storage.local_path", "./data/arc")
	v.SetDefault("storage.s3_bucket", "") // Must be configured for storage.backend=s3
	v.SetDefault("storage.s3_region", "us-east-1")
	v.SetDefault("storage.s3_endpoint", "")   // Empty for AWS; set for MinIO/SeaweedFS
	v.SetDefault("storage.s3_access_key", "") // Empty = AWS_ACCESS_KEY_ID, then the AWS credential chain
	v.SetDefault("storage.s3_secret_key", "")
	v.SetDefault("storage.s3_use_ssl", true)
	// #2079: at startup, write, read back and delete a small object under
	// _arc_write_check/ on every node that writes, and refuse to start when
	// the store will not take it (a missing SSE-KMS key permission, a policy
	// that denies writes, a read-only volume). false skips it, for stores
	// that must not see a probe object or deliberately read-only nodes.
	v.SetDefault("storage.startup_write_check", true)
	v.SetDefault("storage.s3_path_style", false) // Use virtual-hosted style by default (set true for MinIO)
	v.SetDefault("storage.s3_prefix", "")        // Bucket root by default (#1109)
	v.SetDefault("storage.s3_ca_cert_file", "")  // Default trust store (#2045)
	v.SetDefault("storage.azure_connection_string", "")
	v.SetDefault("storage.azure_account_name", "")
	v.SetDefault("storage.azure_account_key", "")
	v.SetDefault("storage.azure_sas_token", "")
	v.SetDefault("storage.azure_container", "") // Must be configured for storage.backend=azure
	v.SetDefault("storage.azure_prefix", "")    // Container root by default (#1102)
	v.SetDefault("storage.azure_endpoint", "")  // Empty = the public endpoint (a connection string carries its own); set for Azurite
	v.SetDefault("storage.azure_use_managed_identity", false)
	v.SetDefault("storage.gcs_bucket", "")
	v.SetDefault("storage.gcs_prefix", "")           // Bucket root by default
	v.SetDefault("storage.gcs_credentials_file", "") // Empty = Application Default Credentials
	v.SetDefault("storage.gcs_endpoint", "")         // Empty = storage.googleapis.com

	// Cache defaults
	v.SetDefault("cache.enabled", true)
	v.SetDefault("cache.max_size_mb", 1024)
	v.SetDefault("cache.default_ttl", 300)

	// Ingest defaults
	v.SetDefault("ingest.max_buffer_size", 50000)
	v.SetDefault("ingest.max_buffer_age_ms", 5000)
	v.SetDefault("ingest.compression", "snappy")
	// Dictionary encoding OFF at ingest by default: ingest files are
	// transient — hourly/daily compaction rewrites them via DuckDB COPY,
	// which re-encodes with its own adaptive dictionary/compression choices
	// regardless of source encoding. Ingest-time dictionaries cost a hash
	// insert + interface boxing per value (~measured 20.6→26.0M rec/s when
	// disabled) to compress files that are about to be rewritten anyway.
	// The tradeoff is a temporarily larger uncompacted hot partition.
	v.SetDefault("ingest.use_dictionary", false)
	v.SetDefault("ingest.numeric_dictionary", false) // only relevant with use_dictionary=true; see IngestConfig
	v.SetDefault("ingest.write_statistics", true)
	v.SetDefault("ingest.data_page_version", "2.0")
	// Row groups are the unit of parallelism and of min/max pruning for every
	// reader. One flush used to become one row group (arrow-go's default cap is
	// 64 Mi rows), so an hourly file was ONE group: nothing to prune, one task
	// per file. 524288 measured FREE on the sustained msgpack benchmark (36.9 M
	// vs 36.1 M rec/s on main, within noise) where compaction's 122880 cost
	// 1.7 % alone and 3.7 % with the page index; through arcx a time-ordered
	// top-N still goes 70 → 5 ms and an hourly bucket 67 → 58 ms (plannings:
	// Arc_research_ingest_writer_knobs, 2026-11-07).
	v.SetDefault("ingest.max_row_group_rows", 524288)
	// Page index: nothing in Arc reads it yet and its write cost grows with the
	// row-group count (−3.7 % at 41 groups per 5 M-row flush on the sustained
	// benchmark), so it is off until a consumer exists. When on, the offset
	// index is always written; the column index needs statistics (all columns
	// with write_statistics, the time column alone without it, #1754) and is
	// dropped for a chunk whose page stats are missing or over the stats size
	// cap (arrow-go discards, never errors). Compaction (DuckDB COPY) does not
	// preserve it.
	v.SetDefault("ingest.write_page_index", false)
	v.SetDefault("ingest.flush_workers", getDefaultFlushWorkers())
	v.SetDefault("ingest.flush_queue_size", getDefaultFlushQueueSize())
	v.SetDefault("ingest.shard_count", 32)
	v.SetDefault("ingest.sort_keys", []string{})     // No custom sort keys by default
	v.SetDefault("ingest.default_sort_keys", "time") // Default to time-only sorting
	v.SetDefault("ingest.flush_timeout_seconds", 30) // 30s per file of a flush (#1692)
	v.SetDefault("ingest.decimal_columns", []string{})
	v.SetDefault("ingest.default_decimal_columns", "")
	v.SetDefault("ingest.import_write_concurrency", 0) // 0 = auto (#1429)
	v.SetDefault("ingest.import_queue_timeout_ms", 30000)
	v.SetDefault("ingest.max_import_size", DefaultMaxImportSize) // #2030
	v.SetDefault("ingest.max_buffered_bytes", "0")               // off; "auto" = half the memory limit (#1468)
	v.SetDefault("ingest.max_write_bytes_in_flight", "0")        // off; "auto" = a 32nd of the memory limit (#2031)
	v.SetDefault("ingest.write_admission_wait_ms", DefaultWriteAdmissionWaitMS)
	v.SetDefault("ingest.wait_visible_enabled", false) // x-arc-wait: visible refused with 403 (#1759)
	v.SetDefault("ingest.wait_visible_min_interval_ms", defaultWaitVisibleMinIntervalMS)

	// Log defaults
	v.SetDefault("log.level", "info")
	v.SetDefault("log.format", "json")

	// Auth defaults
	v.SetDefault("auth.enabled", true)
	v.SetDefault("auth.db_path", "./data/arc.db") // Shared SQLite DB (same as Python)
	v.SetDefault("auth.cache_ttl", 300)           // 5 minutes
	v.SetDefault("auth.max_cache_size", 1000)     // Max cached tokens
	v.SetDefault("auth.metrics_public", false)    // /metrics and /api/v1/metrics need a token while auth is on
	v.SetDefault("auth.bootstrap_token", "")      // Empty = generate one on first start
	v.SetDefault("auth.force_bootstrap", false)
	v.SetDefault("auth.platform_token", "") // Empty = no platform token (#2028)

	// Compaction defaults
	// Edge sync: the hub receive side is OFF by default. Enabling it exposes
	// an endpoint that accepts file writes from registered spokes, so it must
	// be a deliberate operator decision rather than something that appears on
	// upgrade.
	v.SetDefault("edge_sync.enabled", false)
	v.SetDefault("edge_sync.hub_id", "")
	v.SetDefault("edge_sync.max_file_bytes", 512*1024*1024) // 512MiB per upload
	v.SetDefault("edge_sync.max_reconcile_entries", 10000)  // ~2MB per discovery batch
	// 72h, not shorter: a staged partial is also a spoke's resume checkpoint,
	// and sweeping inside a plausible contact gap forces full re-sends on
	// exactly the intermittent links resume exists for.
	v.SetDefault("edge_sync.staging_sweep_max_age_hours", 72)
	// Hub compaction of received spoke namespaces (#619); false keeps
	// received data as the raw per-file layout.
	v.SetDefault("edge_sync.compact_received_namespaces", true)

	// Spoke side. Declared here rather than relying only on the agent's
	// zero-value fallbacks so the defaults are visible to an operator reading
	// the config, and so the documented value and the code cannot drift apart.
	v.SetDefault("edge_sync.spoke.enabled", false)
	v.SetDefault("edge_sync.spoke.sync_interval", "5m")
	v.SetDefault("edge_sync.spoke.sync_retry_interval", "30s")
	v.SetDefault("edge_sync.spoke.sync_timeout", "2h") // one manual sync pass
	v.SetDefault("edge_sync.spoke.delete_after_sync", false)
	v.SetDefault("edge_sync.spoke.delete_after_sync_delay", "0s")
	v.SetDefault("edge_sync.spoke.delete_after_sync_accept_compacted", false)
	v.SetDefault("edge_sync.spoke.delete_after_sync_ack_max_age", "168h")
	v.SetDefault("edge_sync.spoke.hub_url", "")
	v.SetDefault("edge_sync.spoke.spoke_id", "")
	v.SetDefault("edge_sync.spoke.hub_id", "")
	v.SetDefault("edge_sync.spoke.max_attempts", 5)   // before a file is marked failed
	v.SetDefault("edge_sync.spoke.max_concurrent", 2) // edge boxes are small
	// 1000, not 0: a page must fit under the hub's max_reconcile_entries
	// (default 10000) AND its derived byte limit, and it bounds how much of
	// the backlog the spoke loads into memory per page. 0 ("send the whole
	// backlog in one reconcile") is an explicit opt-in; the agent splits and
	// retries on a 413 either way, so no value can strand a backlog.
	v.SetDefault("edge_sync.spoke.batch_size", 1000)
	v.SetDefault("edge_sync.spoke.ledger_retention_days", 90) // terminal (synced/skipped) rows; 0 = never prune
	// true: compaction waits for delivery, outputs never sync (issue #610).
	// A spoke with sync configured but never triggered will DEFER compaction
	// until a pass runs — visible via the per-scan deferral log line.
	v.SetDefault("edge_sync.spoke.defer_compaction_until_synced", true)

	// Air-gap bundle export. allowed_dirs has no default on purpose: an empty
	// list refuses every export, so an operator must state where bundles may
	// be written rather than inherit a guess.
	// Hub-side air-gap import. allowed_dirs has no default for the same reason
	// the spoke's does not: an operator must state where drives are mounted.
	v.SetDefault("edge_sync.import.enabled", false)
	v.SetDefault("edge_sync.import.allowed_dirs", []string{})
	v.SetDefault("edge_sync.import.max_files", 10000)
	v.SetDefault("edge_sync.import.timeout", "4h") // one bundle import

	v.SetDefault("edge_sync.spoke.bundle.enabled", false)
	v.SetDefault("edge_sync.spoke.bundle.allowed_dirs", []string{})
	v.SetDefault("edge_sync.spoke.bundle.max_files", 10000)
	v.SetDefault("edge_sync.spoke.bundle.max_bytes", int64(64)<<30) // 64 GiB
	v.SetDefault("edge_sync.spoke.bundle.timeout", "2h")            // one bundle export
	// Relay transport (#1685). The target keys mirror a backup target's.
	v.SetDefault("edge_sync.spoke.relay.enabled", false)
	v.SetDefault("edge_sync.spoke.relay.interval", "5m")
	v.SetDefault("edge_sync.spoke.relay.ack_timeout", "72h")
	setObjectTargetDefaults(v, "edge_sync.spoke.relay.")
	v.SetDefault("edge_sync.import.relay.enabled", false)
	v.SetDefault("edge_sync.import.relay.interval", "1m")
	v.SetDefault("edge_sync.import.relay.staging_dir", "./data/edge_sync_relay_staging")
	setObjectTargetDefaults(v, "edge_sync.import.relay.")

	v.SetDefault("compaction.enabled", true)
	v.SetDefault("compaction.hourly_schedule", "5 * * * *")        // Every hour at :05
	v.SetDefault("compaction.daily_schedule", "0 3 * * *")         // 3 AM daily
	v.SetDefault("compaction.hourly_enabled", true)                // Enable hourly tier
	v.SetDefault("compaction.daily_enabled", true)                 // Enable daily tier
	v.SetDefault("compaction.hourly_min_age_hours", 0)             // 0 hours min age (compact immediately)
	v.SetDefault("compaction.hourly_min_files", 10)                // 10 files minimum
	v.SetDefault("compaction.daily_min_age_hours", 24)             // 24 hours min age
	v.SetDefault("compaction.daily_min_files", 12)                 // 12 files minimum
	v.SetDefault("compaction.daily_skip_file_age_check_days", 7)   // Skip file age check for partitions older than 7 days
	v.SetDefault("compaction.max_concurrent", 2)                   // 2 concurrent jobs
	v.SetDefault("compaction.cycle_timeout", "30m")                // Maximum duration per cycle
	v.SetDefault("compaction.exclude_databases", []string{})       // Databases skipped by scheduled cycles (scoped triggers bypass)
	v.SetDefault("compaction.refuse_misfiled_inputs", true)        // A job does not merge a file holding rows outside its directory's hour or day (#1825)
	v.SetDefault("compaction.max_files_per_batch", 30)             // 30 files per DuckDB read_parquet() call; valid range [2, 500]
	v.SetDefault("compaction.temp_directory", "./data/compaction") // Temp directory for compaction files
	v.SetDefault("compaction.memory_limit", "")                    // "" = auto (see CompactionConfig.MemoryLimit)
	v.SetDefault("compaction.threads", 0)                          // 0 = auto; see CompactionConfig.Threads
	// Phase 4: completion-manifest watcher tunables
	v.SetDefault("compaction.completion_watcher_interval_ms", 1000) // 1s poll rate
	v.SetDefault("compaction.completion_dir", "")                   // "" = derive from temp_directory
	v.SetDefault("compaction.completion_orphan_timeout_ms", 600000) // 10min stuck-in-writing_output sweep

	// WAL defaults
	v.SetDefault("wal.enabled", false)                 // Disabled by default for backwards compatibility
	v.SetDefault("wal.directory", "./data/wal")        // WAL directory
	v.SetDefault("wal.sync_mode", "fdatasync")         // Balanced mode: fdatasync, fsync, or async
	v.SetDefault("wal.max_size_mb", 100)               // Rotate WAL at 100MB
	v.SetDefault("wal.max_age_seconds", 3600)          // Rotate WAL after 1 hour
	v.SetDefault("wal.recovery_interval_seconds", 300) // Periodic recovery every 5 minutes
	v.SetDefault("wal.recovery_batch_size", 10000)     // Max records per recovery batch (rate limiting)
	v.SetDefault("wal.buffer_size", 10000)             // Async write buffer size in entries
	v.SetDefault("wal.sync_bytes", 1024*1024)          // Request a sync once this many bytes are unsynced
	v.SetDefault("wal.ack_mode", "auto")               // durable with the WAL on (#1499); queued with it off or with cluster.wal_coverage
	v.SetDefault("wal.ack_timeout_seconds", 30)        // A durable write waits at most this long for its sync (#1501); 0 = no bound
	v.SetDefault("wal.disk_pressure_enabled", true)    // Refuse writes (503) while the WAL volume is low on space (#676)
	v.SetDefault("wal.disk_min_free_mb", 0)            // 0 = max(512, 2 x max_size_mb), at most a fifth of the volume
	v.SetDefault("wal.max_directory_mb", 0)            // 0 = no cap on the WAL directory's bytes

	// Telemetry defaults
	v.SetDefault("telemetry.enabled", true)                                               // Enabled by default (opt-out)
	v.SetDefault("telemetry.endpoint", "https://telemetry.basekick.net/api/v1/telemetry") // Telemetry endpoint
	v.SetDefault("telemetry.interval_seconds", 86400)                                     // 24 hours
	v.SetDefault("telemetry.instance_id", "")                                             // "" = the id file in telemetry.data_dir (#1885)
	v.SetDefault("telemetry.data_dir", "./data")                                          // where the id file lives (#1885)

	// Delete defaults
	v.SetDefault("delete.enabled", false)                // Disabled by default for safety
	v.SetDefault("delete.confirmation_threshold", 10000) // Require confirm=true for > 10k rows
	v.SetDefault("delete.max_rows_per_delete", 1000000)  // Max 1M rows per delete
	v.SetDefault("delete.time_pruning", true)            // Read only the time range's partitions

	// Retention policy defaults
	v.SetDefault("retention.enabled", true)            // Enable policy management by default
	v.SetDefault("retention.db_path", "./data/arc.db") // Shared SQLite DB with auth

	// Iceberg export defaults (opt-in; disabled by default)
	v.SetDefault("iceberg.enabled", false)
	v.SetDefault("iceberg.namespace_prefix", "arc")
	v.SetDefault("iceberg.namespace_migration_dry_run", true)
	v.SetDefault("iceberg.reconcile_interval", 300)          // seconds
	v.SetDefault("iceberg.ingest_export_interval", 60)       // seconds; 0 = export on the timer only (#1750)
	v.SetDefault("iceberg.load_export_min_interval", 0)      // seconds; 0 = a REST catalog load never pulls an export forward (#1752)
	v.SetDefault("iceberg.min_version_age", 300)             // seconds a published version outlives its successor (#1751)
	v.SetDefault("iceberg.ingest_append_enabled", true)      // ingest exports add only the new files (#1751)
	v.SetDefault("iceberg.ingest_export_concurrency", 8)     // tables whose ingest appends run at once (#1778)
	v.SetDefault("iceberg.export_lag_table_series", 0)       // tables with their own lag series on /metrics; 0 = none (#1772)
	v.SetDefault("iceberg.reconcile_concurrency", 0)         // tables whose reconcile passes run at once; 0 = 4 on object storage, 1 on local (#1786)
	v.SetDefault("iceberg.catalog_db_path", "./data/arc.db") // shared SQLite DB with auth
	v.SetDefault("iceberg.retain_snapshots", 10)
	v.SetDefault("iceberg.orphan_sweep_enabled", true)
	v.SetDefault("iceberg.cold_rescan_interval", 3600) // seconds
	v.SetDefault("iceberg.layout", IcebergLayoutWarehouse)
	v.SetDefault("iceberg.rest_catalog_enabled", false)
	v.SetDefault("iceberg.glue.enabled", false)
	v.SetDefault("iceberg.glue.region", "")     // empty = storage.s3_region
	v.SetDefault("iceberg.glue.catalog_id", "") // empty = the caller's account
	v.SetDefault("iceberg.glue.sync_interval", 60)
	v.SetDefault("iceberg.warehouse", "") // Empty = the storage root, resolved at wire time (needs the backend)

	// Continuous query defaults
	v.SetDefault("continuous_query.enabled", true)            // Enable CQ management by default
	v.SetDefault("continuous_query.db_path", "./data/arc.db") // Shared SQLite DB with auth

	// Metrics defaults
	v.SetDefault("metrics.timeseries_retention_minutes", 30) // 30 minutes retention
	v.SetDefault("metrics.timeseries_interval_seconds", 5)   // Collect every 5 seconds

	// MQTT defaults (subscriptions are configured via REST API, stored in SQLite)
	v.SetDefault("mqtt.enabled", false) // disabled by default
	v.SetDefault("mqtt.max_message_bytes", DefaultMQTTMaxMessageBytes)
	v.SetDefault("mqtt.max_queued_bytes", DefaultMQTTMaxQueuedBytes)
	v.SetDefault("mqtt.max_decode_bytes", DefaultMQTTMaxDecodeBytes)

	// Query defaults
	v.SetDefault("query.timeout", 300)                           // 5 minute query timeout (0 = no timeout)
	v.SetDefault("query.cancel_on_client_disconnect", true)      // Can be disabled for clients that half-close their write side
	v.SetDefault("query.slow_query_threshold_ms", 0)             // Disabled by default (0 = no slow query logging)
	v.SetDefault("query.file_time_pruning", true)                // On by default since 27.01.1 (#659); false turns it off
	v.SetDefault("query.file_time_pruning_margin_seconds", 300)  // Writer clock-skew allowance
	v.SetDefault("query.max_sql_length", DefaultMaxSQLLength)    // #1448: bytes of SQL per query
	v.SetDefault("query.stable_schema", true)                    // #914: range-independent field binding via _schema/ anchors
	v.SetDefault("query.stable_schema_bootstrap", true)          // Build anchors for pre-26.09.2 measurements on first query
	v.SetDefault("query.stable_schema_bootstrap_max_files", 500) // Footers sampled per bootstrap (newest days, compacted files first)
	v.SetDefault("query.empty_range_anchor_scan", false)         // EXPERIMENTAL (26.09.2, #928), opt-in
	v.SetDefault("query.enable_s3_cache", false)                 // Disabled by default (opt-in feature)
	v.SetDefault("query.s3_cache_size", "128MB")                 // 128MB cache (256 blocks × 512KB)
	v.SetDefault("query.s3_cache_ttl_seconds", 3600)             // 1 hour
	// x-arc-freshness: flush (#1760), refused with 403 while off.
	v.SetDefault("query.fresh_flush_enabled", false)
	v.SetDefault("query.fresh_flush_min_interval_ms", defaultFreshFlushMinIntervalMS)
	v.SetDefault("query.fresh_flush_max_waiters", defaultFreshFlushMaxWaiters)

	// License defaults (Enterprise features)
	// Note: Server URL and validation interval are hardcoded in internal/license/client.go
	v.SetDefault("license.key", "")       // Must be provided
	v.SetDefault("license.file_path", "") // Offline license file (air-gapped); wins over license.key

	// Scheduler defaults (Enterprise features)
	// Note: CQ and retention schedulers are auto-enabled when their features are enabled AND license allows
	v.SetDefault("scheduler.retention_schedule", "0 3 * * *") // 3am daily

	// Reconciliation (Phase 5 manifest-vs-storage drift cleanup).
	// Off by default; conservative grace window + blast cap when enabled.
	v.SetDefault("reconciliation.enabled", false)
	v.SetDefault("reconciliation.schedule", "17 4 * * *") // 04:17 daily, offset from retention/compaction
	v.SetDefault("reconciliation.grace_window_seconds", 86400)
	v.SetDefault("reconciliation.clock_skew_allowance_seconds", 300)
	v.SetDefault("reconciliation.per_prefix_timeout_seconds", 300)
	v.SetDefault("reconciliation.max_run_duration_seconds", 1800)
	v.SetDefault("reconciliation.max_manifest_size", 200000)
	v.SetDefault("reconciliation.max_deletes_per_run", 10000)
	v.SetDefault("reconciliation.batch_size", 1000)
	// Secure-by-default: pre-manifest orphans are off. An operator on a
	// shared bucket with stray non-Arc files would otherwise see those
	// files deleted on first cron run. Operators who actually want
	// pre-manifest cleanup must opt in explicitly.
	v.SetDefault("reconciliation.delete_pre_manifest_orphans", false)
	// Secure-by-default: report-only on the first run. Even though the
	// feature itself is opt-in via reconciliation.enabled, flipping
	// enabled=true alone should not auto-delete on the very first cron
	// tick. Operators review the dry-run audit, then explicitly flip
	// manifest_only_dry_run=false to allow real deletes. Druid and
	// Iceberg ship the same posture.
	v.SetDefault("reconciliation.manifest_only_dry_run", true)
	v.SetDefault("reconciliation.sample_paths_cap", 10)
	v.SetDefault("reconciliation.max_root_walk_databases", 1000)
	v.SetDefault("reconciliation.recheck_concurrency", 8)

	// Cluster defaults (Enterprise feature)
	v.SetDefault("cluster.enabled", false)              // Disabled by default (standalone mode)
	v.SetDefault("cluster.node_id", "")                 // Auto-generated if empty
	v.SetDefault("cluster.role", "standalone")          // standalone, writer, reader, compactor
	v.SetDefault("cluster.cluster_name", "arc-cluster") // Default cluster name
	v.SetDefault("cluster.seeds", []string{})           // No seeds by default
	v.SetDefault("cluster.coordinator_addr", ":9100")   // Coordinator bind address
	v.SetDefault("cluster.advertise_addr", "")          // Auto-detected if empty
	v.SetDefault("cluster.health_check_interval", 5)    // 5 seconds
	v.SetDefault("cluster.health_check_timeout", 3)     // 3 seconds
	v.SetDefault("cluster.unhealthy_threshold", 3)      // 3 failed checks
	v.SetDefault("cluster.heartbeat_interval", 1)       // 1 second
	v.SetDefault("cluster.heartbeat_timeout", 5)        // 5 seconds

	// Raft consensus defaults (Phase 3)
	v.SetDefault("cluster.raft_data_dir", "./data/raft")   // Raft data directory
	v.SetDefault("cluster.raft_bind_addr", ":9200")        // Raft transport bind address
	v.SetDefault("cluster.raft_advertise_addr", "")        // Auto-detected if empty
	v.SetDefault("cluster.raft_bootstrap", false)          // Don't bootstrap by default
	v.SetDefault("cluster.raft_election_timeout", 1000)    // 1 second election timeout
	v.SetDefault("cluster.raft_heartbeat_timeout", 500)    // 500ms heartbeat timeout
	v.SetDefault("cluster.raft_snapshot_interval", 300)    // 5 minutes snapshot interval
	v.SetDefault("cluster.raft_snapshot_threshold", 10000) // 10k logs before snapshot
	v.SetDefault("cluster.raft_pre_vote", true)            // #1272; see Cluster.RaftPreVote

	// Request routing defaults (Phase 3)
	v.SetDefault("cluster.route_timeout", 5000)                // 5 second timeout for forwards
	v.SetDefault("cluster.write_forward_timeout_ms", 60000)    // #1270; see Cluster.WriteForwardTimeoutMs
	v.SetDefault("cluster.import_forward_timeout_ms", 3600000) // #1070; see Cluster.ImportForwardTimeoutMs
	v.SetDefault("cluster.route_retries", 3)                   // 3 retries for failed forwards

	v.SetDefault("cluster.replication_enabled", false) // Disabled by default
	// Peer file replication (Enterprise Phase 2)
	v.SetDefault("cluster.replication_pull_workers", 4)          // 4 concurrent pullers
	v.SetDefault("cluster.replication_pull_bytes_per_second", 0) // Unlimited aggregate inbound bytes per second
	v.SetDefault("cluster.replication_queue_size", 1024)         // 1024-entry callback queue
	v.SetDefault("cluster.replication_fetch_timeout_ms", 60000)  // 60s puller-side per-fetch timeout
	v.SetDefault("cluster.replication_serve_timeout_ms", 120000) // 120s origin-side body-stream timeout
	v.SetDefault("cluster.replication_retry_max_attempts", 3)    // 3 immediate retries
	// Peer file replication catch-up (Enterprise Phase 3)
	v.SetDefault("cluster.replication_catchup_enabled", true)                // Walk the manifest on startup to reconcile missing files
	v.SetDefault("cluster.replication_catchup_barrier_timeout_ms", 30000)    // 30s: must outlast the leader's post-outage replication backoff (up to ~10s) plus a snapshot install (#799)
	v.SetDefault("cluster.replication_catchup_queue_high_water", 0.8)        // Pause walker when queue is >80% full
	v.SetDefault("cluster.replication_reconciliation_interval_seconds", 300) // Periodic manifest recheck interval
	v.SetDefault("cluster.query_gate_on_catchup", false)                     // Off by default; opt-in correctness gate (#392)

	// Sharding defaults (Phase 4)
	v.SetDefault("cluster.sharding_enabled", false)        // Disabled by default
	v.SetDefault("cluster.sharding_num_shards", 3)         // 3 shards default
	v.SetDefault("cluster.sharding_shard_key", "database") // Database-level sharding
	v.SetDefault("cluster.sharding_replication_factor", 3) // RF=3 for fault tolerance
	v.SetDefault("cluster.sharding_route_timeout", 5000)   // 5 second timeout

	// Writer failover defaults (Phase 3)
	v.SetDefault("cluster.failover_enabled", false)  // Disabled by default
	v.SetDefault("cluster.failover_timeout", 30)     // 30 second failover timeout
	v.SetDefault("cluster.failover_cooldown", 60)    // 60 second cooldown between failovers
	v.SetDefault("cluster.ingest_fence_after_ms", 0) // 0 = derived from failover detection (#1207)
	v.SetDefault("cluster.wal_coverage", false)      // experimental (#1207); see Cluster.WALCoverage
	v.SetDefault("cluster.stream_takeover_grace", "60s")
	v.SetDefault("cluster.stream_takeover_departed_ttl", "24h")
	v.SetDefault("cluster.stream_takeover", false)            // experimental (#1207 S4b); see Cluster.StreamTakeover
	v.SetDefault("cluster.standby_store_max_bytes", int64(0)) // 0 = a quarter of the WAL volume, min 1 GiB (#1266)
	v.SetDefault("cluster.origin_stream_queue_bytes", int64(64<<20))
	v.SetDefault("cluster.stale_local_sweep", true) // #1071
	v.SetDefault("cluster.stale_local_sweep_max_fraction", 0.5)

	// Cluster security defaults
	v.SetDefault("cluster.shared_secret", "")
	v.SetDefault("cluster.tls_enabled", false)
	v.SetDefault("cluster.tls_cert_file", "")
	v.SetDefault("cluster.tls_key_file", "")
	v.SetDefault("cluster.tls_ca_file", "")

	// RBAC cascade-on-delete soft cap (Phase A.2 Item 2).
	// Default 50000 covers typical mid-enterprise tenants while keeping
	// the runFSM apply duration well clear of the Raft heartbeat
	// margin. Set to 0 to disable.
	v.SetDefault("cluster.rbac.max_cascade_descendants", 50000)

	// Pattern 2 multi-writer (Phase A PR 1). Default false: single-writer
	// behavior. Flip to true to allow N RoleWriter nodes sharing one
	// object-storage backend. See ClusterConfig.SharedStorageMode for
	// the full semantic change.
	v.SetDefault("cluster.shared_storage_mode", false)

	// Tiered storage defaults (Enterprise feature)
	// Simple 2-tier system: Hot (local) -> Cold (S3/Azure/GCS archive)
	v.SetDefault("tiered_storage.enabled", false)                       // Disabled by default
	v.SetDefault("tiered_storage.migration_schedule", "0 2 * * *")      // 2am daily
	v.SetDefault("tiered_storage.migration_max_concurrent", 4)          // 4 concurrent migrations
	v.SetDefault("tiered_storage.migration_batch_size", 100)            // 100 files per batch
	v.SetDefault("tiered_storage.default_hot_max_age_days", 30)         // 30 days in hot tier before archiving
	v.SetDefault("tiered_storage.migration_history_retention_days", 90) // 90 days migration history
	v.SetDefault("tiered_storage.scan_timeout", "2h")                   // One tier scan; see TieredStorageConfig.ScanTimeout
	v.SetDefault("tiered_storage.migration_timeout", "2h")              // One migration cycle; see TieredStorageConfig.MigrationTimeout

	// Cold tier defaults (S3/Azure/GCS). Objects are written in the bucket's
	// default storage class; there is deliberately no class or access-tier key.
	v.SetDefault("tiered_storage.cold.enabled", false)         // Disabled by default
	v.SetDefault("tiered_storage.cold.backend", "s3")          // S3 by default
	v.SetDefault("tiered_storage.cold.s3_bucket", "")          // Must be configured
	v.SetDefault("tiered_storage.cold.s3_region", "us-east-1") // Default region
	v.SetDefault("tiered_storage.cold.s3_endpoint", "")        // Empty for AWS, set for MinIO
	v.SetDefault("tiered_storage.cold.s3_access_key", "")      // Must be configured
	v.SetDefault("tiered_storage.cold.s3_secret_key", "")      // Must be configured
	v.SetDefault("tiered_storage.cold.s3_use_ssl", true)       // HTTPS by default
	v.SetDefault("tiered_storage.cold.s3_path_style", false)   // Virtual-hosted style for AWS
	v.SetDefault("tiered_storage.cold.s3_prefix", "")          // Bucket root by default (#1109)
	v.SetDefault("tiered_storage.cold.s3_ca_cert_file", "")    // Default trust store (#2045)
	v.SetDefault("tiered_storage.cold.azure_container", "")    // Must be configured for Azure
	v.SetDefault("tiered_storage.cold.azure_prefix", "")       // Container root by default (#1102)
	v.SetDefault("tiered_storage.cold.azure_connection_string", "")
	v.SetDefault("tiered_storage.cold.azure_account_name", "")
	v.SetDefault("tiered_storage.cold.azure_account_key", "")
	v.SetDefault("tiered_storage.cold.azure_sas_token", "")
	v.SetDefault("tiered_storage.cold.azure_endpoint", "")
	v.SetDefault("tiered_storage.cold.azure_use_managed_identity", false)
	v.SetDefault("tiered_storage.cold.gcs_bucket", "")           // Must be configured for GCS
	v.SetDefault("tiered_storage.cold.gcs_prefix", "")           // Bucket root by default
	v.SetDefault("tiered_storage.cold.gcs_credentials_file", "") // Empty = Application Default Credentials
	v.SetDefault("tiered_storage.cold.gcs_endpoint", "")         // Empty = storage.googleapis.com

	// Audit log defaults (Enterprise feature)
	v.SetDefault("audit_log.enabled", false)
	v.SetDefault("audit_log.retention_days", 90)
	v.SetDefault("audit_log.include_reads", false)

	// Query governance defaults (Enterprise feature)
	v.SetDefault("governance.enabled", false)
	v.SetDefault("governance.default_rate_limit_per_min", 0)
	v.SetDefault("governance.default_rate_limit_per_hour", 0)
	v.SetDefault("governance.default_max_queries_per_hour", 0)
	v.SetDefault("governance.default_max_queries_per_day", 0)
	v.SetDefault("governance.default_max_rows_per_query", 0)

	// Query management defaults (Enterprise feature)
	v.SetDefault("query_management.enabled", false)
	v.SetDefault("query_management.history_size", 100)

	// Backup defaults
	v.SetDefault("backup.enabled", true)
	v.SetDefault("backup.local_path", defaultBackupLocalPath)
	// Backup targets (#1085 stage B2b-1). Only the two keys whose names are
	// fixed can be defaulted here: a target's own fields are
	// backup.targets.<name>.*, and no name exists until a config file has been
	// read. setBackupTargetDefaults registers those per discovered target.
	//
	// Empty default_target means the destination is backup.local_path, exactly
	// as before targets existed.
	v.SetDefault("backup.default_target", "")
	v.SetDefault("backup.target_names", "")
	// The value both backup and restore were hardcoded to before #1085, so
	// leaving it unset changes nothing.
	v.SetDefault("backup.operation_timeout", "2h")
}

// normalizeTelemetry checks telemetry.instance_id and fills an empty
// telemetry.data_dir (#1885). The id must be a UUID: the telemetry pages
// promise a random UUID not linked to anything, and every count on the
// server is a count of distinct ids, so a free-form value ("prod") would
// merge unrelated installations. Stored in canonical form, so case and
// braces do not make two ids of one. Checked only with telemetry on; with it
// off the keys are never read.
func normalizeTelemetry(t *TelemetryConfig) error {
	if t.DataDir == "" {
		t.DataDir = "./data"
	}
	if !t.Enabled || t.InstanceID == "" {
		return nil
	}
	id, err := uuid.Parse(t.InstanceID)
	if err != nil {
		return fmt.Errorf("telemetry.instance_id (ARC_TELEMETRY_INSTANCE_ID) must be a UUID; generate one with uuidgen (a standalone node needs its own; on a cluster one value serves every node)")
	}
	// Placeholders anyone might copy would merge every installation that used
	// them: the nil and max UUIDs, and the textbook example.
	switch id {
	case uuid.Nil, uuid.Max, uuid.MustParse("550e8400-e29b-41d4-a716-446655440000"):
		return fmt.Errorf("telemetry.instance_id (ARC_TELEMETRY_INSTANCE_ID) is a placeholder UUID (%s); generate your own with uuidgen", id)
	}
	t.InstanceID = id.String()
	return nil
}

// fipsBuild is fips.BuildTagged; a variable so the refusal below can be
// tested in the default build.
var fipsBuild = fips.BuildTagged

// normalizeBootstrapToken trims surrounding whitespace from auth.bootstrap_token
// (ARC_AUTH_BOOTSTRAP_TOKEN), which seeds the first admin token and, with
// auth.force_bootstrap, the recovery token (#1713). A value read from a file
// usually ends in a newline (`openssl rand ... > f`, a Secret built with
// --from-file), and no Authorization or x-api-key header can carry one, so
// every request presenting a token stored with it answered 401. Whitespace inside
// the value is kept. Tokens already stored are not touched: this only changes
// the value Arc hands to the bootstrap.
//
// The warning never carries the value, not even in LoadWarning.Value, which
// cmd/arc/main.go logs verbatim. A value that is only whitespace is refused
// while auth is enabled, rather than silently generating a random admin token
// the operator never sees in their secret store; with auth disabled the key
// is never read.
func normalizeBootstrapToken(auth *AuthConfig) (*LoadWarning, error) {
	raw := auth.BootstrapToken
	trimmed := strings.TrimSpace(raw)
	if trimmed == raw {
		return nil, nil
	}
	auth.BootstrapToken = trimmed
	if !auth.Enabled {
		return nil, nil
	}
	if trimmed == "" {
		return nil, fmt.Errorf("auth.bootstrap_token (ARC_AUTH_BOOTSTRAP_TOKEN) is set but contains only whitespace: set a token of at least 32 characters, or unset the key to have Arc generate one")
	}
	return &LoadWarning{
		Key:     "auth.bootstrap_token",
		Value:   "(not shown)",
		Message: "auth.bootstrap_token (ARC_AUTH_BOOTSTRAP_TOKEN) had surrounding whitespace, such as the newline at the end of a file it was read from: it was removed, and the trimmed value is the token clients must present. Tokens already stored are unchanged: a token an earlier release stored with the whitespace cannot be sent in a header (see the release notes for #1713 to recover)",
	}, nil
}

// MinBootstrapTokenLength is the shortest auth.bootstrap_token Arc accepts, in
// bytes. internal/auth enforces the same rule on every token value it stores
// (a test there pins the two equal); config cannot import auth.
const MinBootstrapTokenLength = 32

// validateBootstrapToken refuses, at load, an auth.bootstrap_token that the
// bootstrap would reject (#1915). Before, Arc logged "Failed to create
// initial admin token" and ran with auth on and no admin token, answering
// 401 to everything. It runs after normalizeBootstrapToken, so the length is
// that of the trimmed value, and the message says so. With auth disabled the
// key is never read.
//
// auth.force_bootstrap without a token gets a warning: the flag acts only
// with auth.bootstrap_token, and without one Arc generates a token only on an
// empty auth database.
func validateBootstrapToken(auth AuthConfig) (*LoadWarning, error) {
	if !auth.Enabled {
		return nil, nil
	}
	if auth.BootstrapToken != "" && len(auth.BootstrapToken) < MinBootstrapTokenLength {
		return nil, fmt.Errorf("auth.bootstrap_token (ARC_AUTH_BOOTSTRAP_TOKEN) is %d bytes after surrounding whitespace is removed; it must be at least %d. Set a longer token (for example `openssl rand -hex 32`), or unset the key to have Arc generate one", len(auth.BootstrapToken), MinBootstrapTokenLength)
	}
	if auth.ForceBootstrap && auth.BootstrapToken == "" {
		msg := "auth.force_bootstrap adds a recovery token only together with auth.bootstrap_token (ARC_AUTH_BOOTSTRAP_TOKEN); without one, Arc generates an admin token only when the auth database has no tokens, and otherwise does nothing"
		if strings.TrimSpace(auth.PlatformToken) != "" {
			// With auth.platform_token set Arc never generates one (#2028).
			msg = "auth.force_bootstrap adds a recovery token only together with auth.bootstrap_token (ARC_AUTH_BOOTSTRAP_TOKEN); without one it does nothing (with auth.platform_token set, Arc does not generate a first-run admin token either)"
		}
		return &LoadWarning{
			Key:     "auth.force_bootstrap",
			Value:   "true",
			Message: msg,
		}, nil
	}
	return nil, nil
}

// normalizePlatformToken trims surrounding whitespace from
// auth.platform_token (ARC_AUTH_PLATFORM_TOKEN, #2028), for the reason
// normalizeBootstrapToken does: a value read from a file usually ends in a
// newline, which no header can carry. Unlike the bootstrap token, the trimmed
// value is applied at every start, so the trim needs no recovery story: the
// stored value follows the configured one. The value is never shown.
func normalizePlatformToken(auth *AuthConfig) (*LoadWarning, error) {
	raw := auth.PlatformToken
	trimmed := strings.TrimSpace(raw)
	if trimmed == raw {
		return nil, nil
	}
	auth.PlatformToken = trimmed
	if !auth.Enabled {
		return nil, nil
	}
	if trimmed == "" {
		return nil, fmt.Errorf("auth.platform_token (ARC_AUTH_PLATFORM_TOKEN) is set but contains only whitespace: set a token of at least %d characters, or unset the key", MinBootstrapTokenLength)
	}
	return &LoadWarning{
		Key:     "auth.platform_token",
		Value:   "(not shown)",
		Message: "auth.platform_token (ARC_AUTH_PLATFORM_TOKEN) had surrounding whitespace, such as the newline at the end of a file it was read from: it was removed, and the trimmed value is the token clients must present",
	}, nil
}

// validatePlatformToken refuses, at load, an auth.platform_token Arc cannot
// apply (#2028). It runs after both tokens are trimmed. With auth disabled
// the key is never read. No message carries the value.
//
//   - Shorter than MinBootstrapTokenLength: the auth package refuses it, and
//     the host would be left without its credential.
//   - With cluster.enabled: cluster auth is replicated through Raft, and the
//     platform token is applied to this node's database only. Standalone only.
//   - Equal to auth.bootstrap_token: two rows would hold one secret, and the
//     unprotected one could be expired or downgraded through the API.
func validatePlatformToken(auth AuthConfig, clusterEnabled bool) error {
	if !auth.Enabled || auth.PlatformToken == "" {
		return nil
	}
	if len(auth.PlatformToken) < MinBootstrapTokenLength {
		return fmt.Errorf("auth.platform_token (ARC_AUTH_PLATFORM_TOKEN) is %d bytes after surrounding whitespace is removed; it must be at least %d. Set a longer token (for example `openssl rand -hex 32`)", len(auth.PlatformToken), MinBootstrapTokenLength)
	}
	if clusterEnabled {
		return fmt.Errorf("auth.platform_token (ARC_AUTH_PLATFORM_TOKEN) is for standalone instances and cannot be used with cluster.enabled=true: unset one of the two")
	}
	if auth.PlatformToken == auth.BootstrapToken {
		return fmt.Errorf("auth.platform_token (ARC_AUTH_PLATFORM_TOKEN) and auth.bootstrap_token (ARC_AUTH_BOOTSTRAP_TOKEN) have the same value: use a different value for each, or unset auth.bootstrap_token")
	}
	return nil
}

// refuseGCSInFIPSBuild refuses a "gcs" backend at key in the FIPS build, which
// has no native GCS backend (#1587). Config load is where this has to happen:
// the factory's own refusal would stop a primary at startup, but would leave a
// node running without its cold tier, or without the backup API.
func refuseGCSInFIPSBuild(key string) error {
	if !fipsBuild {
		return nil
	}
	return fmt.Errorf("%s is \"gcs\": %w", key, storage.ErrGCSNotInFIPSBuild)
}

// checkGCSEndpoint validates storage.gcs_endpoint at load, so a bad value is
// reported before the logger exists rather than as a failed boot. https only:
// DuckDB reads GCS over https on the endpoint's host whatever the scheme
// given here (it takes a bare host, #1105), so an http endpoint would send
// the storage backend and query reads to different places, and an emulator
// that serves only http cannot serve DuckDB at all.
func checkGCSEndpoint(key, endpoint string) error {
	if endpoint == "" {
		return nil
	}
	u, err := storage.GCSEndpointURL(endpoint)
	if err != nil {
		return fmt.Errorf("%s: %w", key, err)
	}
	if !strings.HasPrefix(u, "https://") {
		return fmt.Errorf("%s %q must be an https URL", key, endpoint)
	}
	return nil
}

// checkObjectPrefix validates one configured object-store key prefix. key is
// the operator-facing configuration key, so a rejection names the key the
// operator must change.
//
// It also used to warn about a prefix whose last segment was year-shaped,
// because the query path then read the two segments BEFORE that year as the
// database and measurement. That advisory is gone with the cause: the query
// path removes the configured prefix before it looks for a partition year
// (#1108), so such a prefix resolves correctly and there is nothing left to
// advise. A year-shaped tail is now simply a valid prefix.
//
// Validated HERE, at load, rather than only inside the backend constructors,
// for one reason that is not symmetry: a backend-construction failure at the
// COLD-tier call site is logged at Error and the process continues with a nil
// cold backend (cmd/arc/main.go), so an unusable cold prefix would leave the
// cold tier silently dead. And the error that reports it is logged through
// zerolog, where installErrSanitizer masks quoted spans globally, so the
// operator is shown dots for both the value and the offending character. A
// load-time error is printed before the logger exists, so the value survives.
// Same reason, same shape, as backup.operation_timeout.
//
// The backends keep their own validation: this is defence in depth, and the
// compaction subprocess and the backup manager build backends without ever
// passing through Load.
func (c *Config) checkObjectPrefix(key, value string) error {
	if _, err := storage.ValidateObjectPrefix(value); err != nil {
		return fmt.Errorf("invalid %s: %w", key, err)
	}
	return nil
}

// normalizeExtensionNames lower-cases and de-duplicates database.extensions,
// keeping first-seen order. The list arrives through parseTargetDatabases,
// the accessor that reads both the TOML array and the comma-separated
// ARC_DATABASE_EXTENSIONS spelling (GetStringSlice keeps "spatial,vss" as one
// entry). Whether a name is supported is database.New's to decide (#440).
func normalizeExtensionNames(names []string) []string {
	out := make([]string, 0, len(names))
	seen := make(map[string]bool, len(names))
	for _, n := range names {
		n = strings.ToLower(n)
		if !seen[n] {
			seen[n] = true
			out = append(out, n)
		}
	}
	return out
}

// parseSeeds reads cluster.seeds in every spelling an operator writes: a TOML
// array, a comma-separated TOML string, or ARC_CLUSTER_SEEDS (#1675).
//
// It was parseStringSlice(v.GetString("cluster.seeds")), and viper's GetString
// returns "" for a TOML array, so seeds = ["a:9100", "b:9100"] read as no seeds
// at all, with no warning: the node logged "no known peers, aborting election"
// and never joined. Only the comma string worked, which is the form every
// shipped deployment (compose, Kubernetes, Helm) passes through the environment.
//
// parseTargetDatabases handles the array and scalar shapes; each element is then
// comma-split as well, because a comma never belongs in host:port, so
// seeds = ["a:9100,b:9100"] means two seeds rather than one undialable address.
func parseSeeds(value any) []string {
	var out []string
	for _, item := range parseTargetDatabases(value) {
		out = append(out, parseStringSlice(item)...)
	}
	return out
}

// parseStringSlice parses a comma-separated string into a slice of strings.
// This is needed because Viper's GetStringSlice doesn't automatically parse
// comma-separated values from environment variables.
func parseStringSlice(s string) []string {
	if s == "" {
		return nil
	}
	parts := strings.Split(s, ",")
	result := make([]string, 0, len(parts))
	for _, p := range parts {
		trimmed := strings.TrimSpace(p)
		if trimmed != "" {
			result = append(result, trimmed)
		}
	}
	return result
}

// parseAllowedDirs reads edge_sync.import.allowed_dirs and
// edge_sync.spoke.bundle.allowed_dirs (#1680): a TOML array keeps each path
// whole, and a string, from arc.toml or the environment, is split on commas
// only, never on whitespace.
//
// It was v.GetStringSlice, which splits a string on whitespace, so
// ARC_EDGE_SYNC_IMPORT_ALLOWED_DIRS="/Volumes/Air Gap" became two allow-list
// entries, "/Volumes/Air" and "Gap", and the second was then resolved against
// the working directory by edgesync.NewDestinationPolicy (resolveDir accepts a
// missing leaf), silently admitting a directory nobody named while refusing
// the one they did. A path containing a comma needs the array spelling.
func parseAllowedDirs(value any) []string {
	return parseTargetDatabases(value)
}

// requireAbsoluteAllowedDirs refuses a relative allowed_dirs entry (#1680).
//
// edgesync.NewDestinationPolicy resolves an entry with filepath.Abs and accepts
// a missing leaf, so a relative entry silently means "under whatever directory
// Arc was started from". No documented configuration uses one, and every way
// an operator ends up with one by accident is a split in the wrong place: a
// path with a space under the old whitespace split ("/Volumes/Air Gap" ->
// "Gap"), or a path with a comma in the string spelling now ("/mnt/a,b" ->
// "b"). Refusing it turns each of those into a startup error that names the
// fragment, instead of an allow-list entry nobody wrote.
func requireAbsoluteAllowedDirs(key string, dirs []string) error {
	for _, d := range dirs {
		if !filepath.IsAbs(d) {
			return fmt.Errorf("%s: %q is not an absolute path; every allowed directory must be "+
				"absolute (a relative one would resolve against Arc's working directory). "+
				"In the string or environment spelling a comma separates entries, so a path "+
				"that contains a comma must be written in the TOML array", key, d)
		}
	}
	return nil
}

// EffectiveCores reports how many CPUs this process may actually use.
//
// Forwarder: internal/syscpu owns the implementation and the reasoning about
// quotas, cpusets and the GOMAXPROCS environment variable. It lives there
// rather than here so internal/license and internal/telemetry can ask the same
// question without importing this package's dependency closure.
//
// Note for anything reporting a core count OUTWARD: that wants
// syscpu.CoresAtStartup, not this. See its doc.
func EffectiveCores() int {
	return syscpu.EffectiveCores()
}

// effectiveCoresFn is the seam the config tests inject through. CI runners have
// no CPU quota, so a quota-derived default is untestable without one. Follows
// internal/sysmem's rootFS: unexported, so no test-only surface escapes.
var effectiveCoresFn = EffectiveCores

// systemMemoryLimitFn is the seam the config tests inject through, like
// effectiveCoresFn: CI runners rarely run under a cgroup memory limit, so the
// cgroup-derived defaults are untestable without one.
var systemMemoryLimitFn = sysmem.Limit

// getDefaultMaxConnections is the auto value for database.max_connections: 2x
// the machine's cores, clamped to 4..64. It sets BOTH SetMaxOpenConns and
// SetMaxIdleConns on the DuckDB pool (internal/database/duckdb.go).
//
// It bounds statements in flight, not CPU work, which is why it is deliberately
// NOT derived from the container's CPU quota the way compaction.threads is
// (#1030). Arc queries are frequently S3-I/O-bound, so taking a 2-CPU pod from
// 64 pool slots to 4 would convert concurrency into client timeouts against the
// 30s HTTP write timeout rather than match work to capacity. runtime.NumCPU()
// already reflects cpuset limits, which are the container limit that genuinely
// removes CPUs from this process.
//
// It is not a free knob either way: this pool is the only GLOBAL admission
// control on concurrent query execution (internal/query's partition limit is
// per-query), and the Go-side Arrow and result memory of an in-flight query is
// not bounded by DuckDB's memory_limit. Under a container memory limit DuckDB
// gets that limit minus a reserve (#1367): 1.5 GiB or 20% from 3 GiB up, but
// only half the container below 3 GiB (1 GiB at 2 GiB). The Go heap lives in
// the reserve, so operators in small containers should lower this rather than
// expect the default to.
func getDefaultMaxConnections() int {
	return defaultMaxConnections(runtime.NumCPU())
}

func defaultMaxConnections(cores int) int {
	maxConns := cores * 2
	if maxConns < 4 {
		return 4 // Minimum 4 connections
	}
	if maxConns > 64 {
		return 64 // Cap at 64 to avoid excessive resource usage
	}
	return maxConns
}

// memoryLimitValueRe splits a validated memory-limit string into its numeric
// value and unit. Same shape as memoryLimitRe, with capture groups.
var memoryLimitValueRe = regexp.MustCompile(`^(\d+(?:\.\d+)?)\s*(B|KB|MB|GB|TB|%)?$`)

// validateCompactionMemoryLimit rejects compaction.memory_limit values that
// DuckDB's SET memory_limit would refuse: percent forms and unit-less numbers
// (both of which memoryLimitRe allows, because database.memory_limit shares
// that regex). The distinction matters here and not for database.memory_limit
// because the main database's failed SET aborts startup loudly, while the
// compaction subprocess only WARNS on a failed SET — an un-SETtable value
// would silently leave every subprocess unbounded, defeating the limit
// entirely. Empty is valid ("auto"). Verified against DuckDB: absolute sizes
// with a B/KB/MB/GB/TB unit work (decimals and internal whitespace included);
// "%" and bare numbers are parser errors.
func validateCompactionMemoryLimit(limit string) error {
	return validateDuckDBMemoryLimit("compaction.memory_limit", limit)
}

// validateDuckDBMemoryLimit rejects every form DuckDB's SET memory_limit
// rejects, for any key that feeds it.
//
// memoryLimitRe makes the unit OPTIONAL and permits "%", and DuckDB accepts
// neither: "536870912" and "50%" both fail with `Unknown unit for memory`. Before
// this was shared, database.memory_limit was checked against the loose regex
// only, so "50%" or "0" passed config load and then hard-failed startup inside
// configureDatabase — a crash at a point where the only signal is a DuckDB
// parser error. compaction.memory_limit already enforced the strict rule; this is
// the same rule, applied to both.
func validateDuckDBMemoryLimit(key, limit string) error {
	if limit == "" {
		return nil
	}
	if !memoryLimitRe.MatchString(limit) {
		return fmt.Errorf("invalid %s value: %q", key, limit)
	}
	m := memoryLimitValueRe.FindStringSubmatch(strings.TrimSpace(limit))
	if m == nil || m[2] == "" || m[2] == "%" {
		// The accepted set is spelled out because DuckDB's own rejection message
		// advertises KiB/MiB/GiB/TiB, every one of which Arc's regex refuses — so
		// an operator who follows DuckDB's hint lands on a second, vaguer error.
		return fmt.Errorf("invalid %s value: %q (needs an absolute size with one of these units: B, KB, MB, GB, TB — e.g. \"2GB\" or \"512MB\". Percent forms, unit-less numbers and binary units like MiB are not accepted)", key, limit)
	}
	return nil
}

// deriveCompactionMemoryLimit computes the auto value for
// compaction.memory_limit: database.memory_limit divided by the effective
// max_concurrent, so all concurrent compaction subprocesses together stay
// within roughly one database.memory_limit. The unit is preserved; the value
// is floored to 2 decimals so the division never rounds the total up. Falls
// back to dbLimit unchanged when it cannot parse (dbLimit is already
// regex-validated, so this is defensive) or when division would produce a
// nonsensical near-zero limit.
//
// An empty dbLimit (operator explicitly disabled the database limit, letting
// An empty dbLimit no longer returns "": since #1026 that is the DEFAULT, and
// leaving the subprocess to skip its SET would let each one take DuckDB's own 80%
// of the whole cgroup. It now derives a concrete share from detected memory —
// see deriveCompactionMemoryLimitFromSystem.
// A percent or unit-less dbLimit also returns "": DuckDB's SET memory_limit
// rejects both forms, so such a config aborts startup at the main database's
// loud SET before compaction ever runs — deriving from it would only smuggle
// an un-SETtable value past validateCompactionMemoryLimit (which checks the
// operator-set value BEFORE this derivation fills it in).
//
// The remaining fallbacks (unparseable input, near-zero result) return
// dbLimit verbatim — i.e. the pre-derivation behavior of one full database
// limit per subprocess. Both are unreachable through Load, which has already
// regex-validated dbLimit; they exist only so a future caller can't get an
// empty limit out of a non-empty input by accident.
// duckdbDefaultMemoryFraction is the fraction of a detected limit DuckDB gives
// itself when memory_limit is unset. Measured, not assumed: a 36 GiB host yields
// 28.7 GiB, and a --memory=512m container yields 409.5 MiB.
const duckdbDefaultMemoryFraction = 0.8

// deriveCompactionMemoryLimitFromSystem computes a per-subprocess DuckDB memory
// limit from the memory this process may actually use.
//
// The arithmetic divides by maxConcurrent+1, not maxConcurrent, because the
// subprocesses and the main Arc process are separate processes in the SAME
// cgroup — the budget is shared, not per-process.
//
// Be clear about what this does and does not achieve. It bounds the
// SUBPROCESSES' combined budget to roughly one share. It does NOT make the total
// fit in the container: on a host the main process takes DuckDB's own 80%, so at
// the default max_concurrent of 2 the worst case is 80% + 2*26.7% = 133%; under
// a cgroup limit the main process gets the limit minus a reserve instead
// (deriveDefaultDatabaseMemoryLimit), at most the same 80%. This sizing is
// deliberately not derived from that main-process value (#1369 review).
//
// This is a large improvement on what it replaced — a 2Gi pod previously
// budgeted 32 GB for the main process and 16 GB for each subprocess — but it
// is not a guarantee.
//
// It is tolerable because these are mostly SPILL THRESHOLDS rather than
// reservations: DuckDB allocates up to the limit only if a query needs it, and
// compaction subprocesses are short-lived and only run when there is work.
// Mostly, because below roughly 85 MB DuckDB stops spilling and raises Out of
// Memory instead — measured. Compaction classifies that as recoverable and halves
// its batch, so a container too small for its max_concurrent makes no progress
// rather than crashing. Bounding the total properly
// means deciding how much of the machine Arc may use in aggregate, which is
// #1025's subject, not this one's.
//
// Returns "" when nothing can be detected, which leaves today's behaviour in
// place rather than substituting a guess.
func deriveCompactionMemoryLimitFromSystem(maxConcurrent int) string {
	if maxConcurrent <= 0 {
		maxConcurrent = 2 // matches compaction.NewManager's default
	}
	detected, _, ok := systemMemoryLimitFn()
	if !ok || detected == 0 {
		return ""
	}

	budget := uint64(float64(detected) * duckdbDefaultMemoryFraction)
	share := budget / uint64(maxConcurrent+1)
	if share == 0 {
		return ""
	}

	// NO FLOOR, deliberately. A floor that can exceed the share re-creates the
	// exact bug this fixes: a 128 MB container handed a 256 MB "floor" would be
	// given twice its hard limit. A share too small to be useful means the
	// container is too small for the configured max_concurrent, and inventing
	// headroom would hide that until the kernel OOM-kills the pod. Returning the
	// honest share lets DuckDB spill, which is slow but survivable.
	return formatDuckDBBytes(share)
}

const (
	// defaultDatabaseMemoryReserve is the memory left outside DuckDB's budget
	// under a cgroup limit when database.memory_limit is unset (#1367). From a
	// 13.6 h reader run on local storage under a 3 GiB limit with the defaults
	// (external file cache auto, so off), where DuckDB never reached its own
	// limit: anon + kernel memory minus DuckDB's reported total was 1.09 GiB
	// at most (median 0.65) and still rising 10-20 MiB/h at the end. 1.09 plus
	// 25%, rounded up to 256 MiB. That part is mostly native memory DuckDB
	// does not count; the Go runtime was under 0.2 GiB of it. So this is
	// headroom observed at one point of a rising series, not a bound on the
	// process.
	defaultDatabaseMemoryReserve = 1536 << 20
	// minimumDefaultDatabaseMemory keeps a derived limit above the point where
	// DuckDB stops spilling and raises Out of Memory (roughly 85 MB, measured)
	// when the container allows it. Below 160 MiB the 80% cap wins and the
	// result is DuckDB's own default, as before.
	minimumDefaultDatabaseMemory = 128 << 20
)

// deriveDefaultDatabaseMemoryLimit returns the database.memory_limit to use
// when the key is unset, or "" to leave DuckDB's own default in place.
//
// Only a cgroup limit changes anything. On a host without one, DuckDB's 80% of
// the machine's memory is kept: the reserve was measured in a 3 GiB container,
// and nothing here says a host needs it.
//
// Under a cgroup limit L the result is max(L - max(reserve, L/5), L/2), with
// L/2 raised to 128 MiB but never above L*0.8:
//   - from L = 5*reserve (7.5 GiB) up it is L*0.8, numerically DuckDB's own
//     default. L is sysmem's effective limit (memory.high when it is below
//     memory.max), which DuckDB's own detection may not read the same way;
//   - below that DuckDB gets L - reserve (3 GiB -> 1.5 GiB, 4 GiB -> 2.5 GiB),
//     but never less than half the container (2 GiB -> 1 GiB);
//   - it never exceeds DuckDB's own L*0.8, so it only ever lowers the budget.
//
// The result is monotonic and continuous in L, so a pod resized by a byte
// never sees its budget jump.
//
// This is a budget for DuckDB's buffer manager, not a cap on the process: the
// memory that killed the #1367 reader with the external file cache on grew
// outside DuckDB's accounting, and no value of this key bounds it.
func deriveDefaultDatabaseMemoryLimit(detected uint64, source sysmem.Source, ok bool) string {
	if !ok || detected == 0 || (source != sysmem.SourceCgroupV1 && source != sysmem.SourceCgroupV2) {
		return ""
	}
	reserve := max(uint64(defaultDatabaseMemoryReserve), detected/5)
	var limit uint64
	if detected > reserve {
		limit = detected - reserve
	}
	duckdbDefault := uint64(float64(detected) * duckdbDefaultMemoryFraction)
	floor := min(max(detected/2, uint64(minimumDefaultDatabaseMemory)), duckdbDefault)
	limit = min(max(limit, floor), duckdbDefault)
	if limit == 0 {
		return ""
	}
	return formatDuckDBBytes(limit)
}

// formatDuckDBBytes renders a byte count in the one form that is both exact and
// accepted by every validator here.
//
// "B" is required and deliberate. memoryLimitRe makes the unit optional, so a
// bare number passes config validation and then hard-fails inside DuckDB with
// `Unknown unit for memory: ”`. The binary units DuckDB would render (MiB/GiB)
// are the ones memoryLimitRe rejects, and MB/GB are powers of 1000 so they
// cannot express a byte count exactly. "<bytes>B" is exact: 536870912B is
// 512.0 MiB.
func formatDuckDBBytes(b uint64) string {
	return strconv.FormatUint(b, 10) + "B"
}

func deriveCompactionMemoryLimit(dbLimit string, maxConcurrent int) string {
	if dbLimit == "" {
		// database.memory_limit is unset, or Arc derived it itself (#1367; Load
		// passes "" then). With no share, EVERY compaction subprocess would
		// apply DuckDB's own cgroup-aware value independently, each taking 80%
		// of the same cgroup. A main process plus the default two subprocesses
		// would budget 240% of the container, and subprocess.go only WARNS when
		// a SET fails, so it would do it silently.
		//
		// Derive a concrete share from detected memory instead.
		return deriveCompactionMemoryLimitFromSystem(maxConcurrent)
	}
	m := memoryLimitValueRe.FindStringSubmatch(strings.TrimSpace(dbLimit))
	if m == nil {
		return dbLimit
	}
	if m[2] == "" || m[2] == "%" {
		return ""
	}
	// Load has already rejected negative max_concurrent; 0 means the default
	// of 2, matching compaction.NewManager.
	if maxConcurrent <= 0 {
		maxConcurrent = 2
	}
	if maxConcurrent == 1 {
		return dbLimit
	}
	value, err := strconv.ParseFloat(m[1], 64)
	if err != nil {
		return dbLimit
	}
	derived := math.Floor(value/float64(maxConcurrent)*100) / 100
	if derived <= 0 {
		return dbLimit
	}
	return strconv.FormatFloat(derived, 'f', -1, 64) + m[2]
}

// getDefaultCompactionThreads is the auto value for compaction.threads. It
// derives from the CPUs this process may use and the maximum number of
// concurrent subprocesses, with a minimum of one thread per subprocess.
//
// Derived from EffectiveCores, not runtime.NumCPU: each compaction job is a
// separate process in the SAME cgroup, so a 2-CPU pod on a 64-core host ran
// every job with SET threads=32 while the main process correctly got 2 (#1030).
// Oversubscription costs memory as well as scheduling — DuckDB's sort and scan
// buffers scale with the thread count, which is the other reason
// internal/compaction/subprocess.go caps it at all. Measured under --cpus=2 on
// 351 files, varying only the per-subprocess memory budget: at 4.47GB (what a
// container with no memory limit derives) 32 threads finishes in 9.8s against
// one thread's 13.0s, but at 1GB and at 512MB the 32-thread run dies with
// DuckDB's own Out of Memory Error while one thread completes. A 2-CPU/2Gi pod
// on a 64-core node derives ~546MB per subprocess, so the old default landed in
// the failing range exactly where this issue was reported. Where a container
// caps CPU but not memory this default now costs throughput; set the key.
//
// Two concurrent jobs is the default and keeps the existing half-core
// per-subprocess behavior. Above that default, divide available cores across
// the concurrent subprocesses so raising max_concurrent does not multiply the
// aggregate DuckDB thread count (#1037). This is based on effective available
// cores, not an attempt to distinguish CPU quotas from cpusets or an operator's
// GOMAXPROCS setting.
func getDefaultCompactionThreads(maxConcurrent int) int {
	return defaultCompactionThreads(effectiveCoresFn(), maxConcurrent)
}

func defaultCompactionThreads(cores, maxConcurrent int) int {
	// The floor of 2 does double duty: it keeps the pre-#1037 half-core default
	// byte-identical at the default max_concurrent, and it absorbs the
	// non-positive sentinel the same way compaction.NewManager does (0 means
	// "use 2"). Load has already rejected a negative max_concurrent, so the only
	// non-positive value that reaches here is an explicit max_concurrent = 0.
	divisor := max(2, maxConcurrent)
	threads := cores / divisor
	if threads < 1 {
		threads = 1
	}
	return threads
}

// getDefaultFlushWorkers is the auto value for ingest.flush_workers: 2x the
// machine's cores, min 8, max 64.
//
// Deliberately NOT quota-derived, unlike compaction.threads above. This pool
// does the Parquet encode (CPU) and the storage upload (network I/O), and the
// I/O half dominates. Measured against a stub sleeping 500ms per PUT with the Go
// path held to 2 cores, ABAB, same offered load per arm (131.6M vs 131.5M rows
// acked): 8 workers pushed 61% as many rows to storage over the same 90s window
// as 64 did, 68.0M against 111.3M, with both arms at their upload-concurrency
// ceiling — 13.6 of a theoretical 16 uploads/s, and 112 of 128. Throughput here
// is bound by concurrent uploads, not by cores. Against a 1ms stub the two were
// indistinguishable and both ingest-limited, so the small pool is not losing a
// race nobody runs. The rest of the offered rows were queued or in flight at the
// cutoff rather than lost, and the small pool held far more of them: ~22,500
// deferrals against 1,187-3,768. That is the wrong direction for the small
// container that would be the one to get it, since ingest buffer memory is
// deliberately uncapped.
//
// It would not help even where it applied: the floor of 8 makes a quota-derived
// value a no-op for any quota of 4 cores or fewer, so the headline 2-CPU pod
// gets 8 workers either way. And shrinking the pool shrinks flush_queue_size
// with it, which post-#997/#1027 is not a loss path but does trade a bounded
// queue of fixed snapshots for unbounded growth of the deferred buffers.
//
// No acknowledged write is lost at any pool size: with 8 workers, 49,765,000
// rows acked became 49,765,000 written, 0 flush failures, all 8,065 deferrals
// drained.
func getDefaultFlushWorkers() int {
	return defaultFlushWorkers(runtime.NumCPU())
}

func defaultFlushWorkers(cores int) int {
	workers := cores * 2
	if workers < 8 {
		return 8 // Minimum for reasonable concurrency
	}
	if workers > 64 {
		return 64 // Cap to avoid excessive resource usage
	}
	return workers
}

func getDefaultFlushQueueSize() int {
	return defaultFlushQueueSize(getDefaultFlushWorkers())
}

// defaultFlushQueueSize absorbs bursts without dropping tasks; 4x workers is
// good burst capacity.
func defaultFlushQueueSize(workers int) int {
	queueSize := workers * 4
	if queueSize < 100 {
		return 100
	}
	return queueSize
}

// ValidateTLS validates TLS configuration when TLS is enabled.
// Returns nil if TLS is disabled or if configuration is valid.
func (cfg *ServerConfig) ValidateTLS() error {
	if !cfg.TLSEnabled {
		return nil
	}

	if cfg.TLSCertFile == "" {
		return fmt.Errorf("TLS enabled but server.tls_cert_file not specified")
	}
	if cfg.TLSKeyFile == "" {
		return fmt.Errorf("TLS enabled but server.tls_key_file not specified")
	}

	// Verify cert file exists and is accessible
	certInfo, err := os.Stat(cfg.TLSCertFile)
	if err != nil {
		if os.IsNotExist(err) {
			return fmt.Errorf("TLS certificate file not found: %s", cfg.TLSCertFile)
		}
		return fmt.Errorf("cannot access TLS certificate file %s: %w", cfg.TLSCertFile, err)
	}
	if certInfo.IsDir() {
		return fmt.Errorf("TLS certificate path is a directory, not a file: %s", cfg.TLSCertFile)
	}

	// Verify key file exists and is accessible
	keyInfo, err := os.Stat(cfg.TLSKeyFile)
	if err != nil {
		if os.IsNotExist(err) {
			return fmt.Errorf("TLS key file not found: %s", cfg.TLSKeyFile)
		}
		return fmt.Errorf("cannot access TLS key file %s: %w", cfg.TLSKeyFile, err)
	}
	if keyInfo.IsDir() {
		return fmt.Errorf("TLS key path is a directory, not a file: %s", cfg.TLSKeyFile)
	}

	return nil
}

// parseMaxBufferedBytes parses ingest.max_buffered_bytes: "auto", a size of
// at least 1MB, or a size of 0 (off).
func parseMaxBufferedBytes(s string) (n int64, auto bool, err error) {
	return parseSizeOrAuto("ingest.max_buffered_bytes", s)
}

// parseSizeOrAuto parses a byte limit that takes "auto", a size of at least
// minMaxBufferedBytes, or 0 for off; key names it in the error.
func parseSizeOrAuto(key, s string) (n int64, auto bool, err error) {
	if strings.EqualFold(strings.TrimSpace(s), "auto") {
		return 0, true, nil
	}
	n, err = ParseSize(s)
	if err != nil {
		return 0, false, fmt.Errorf("invalid %s: %w (use \"auto\", a size such as \"2GB\", or \"0\" for off)", key, err)
	}
	if n > 0 && n < minMaxBufferedBytes {
		return 0, false, fmt.Errorf("invalid %s value %q: must be at least 1MB, \"auto\", or 0 for off", key, s)
	}
	return n, false, nil
}

// parseMaxConnections reads server.max_connections (#2089) strictly: it is a
// safety limit, so a value that is not a whole number >= 0 ("10k", "1e3", a
// typo) is refused rather than read as 0, which would mean no cap.
func parseMaxConnections(s string) (int, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, nil
	}
	n, err := strconv.Atoi(s)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("invalid server.max_connections value %q: must be a whole number >= 0 (0 = derived from the open-file limit)", s)
	}
	return n, nil
}

// parseMaxUnauthenticatedPayloadSize reads server.max_unauthenticated_payload_size
// (#2031). "" and "0" are off. A value that does not parse, or is negative, is
// an error; a non-zero spelling that rounds to 0 bytes, or a value at or above
// server.max_payload_size (where it could not lower anything), is off with a
// warning.
func parseMaxUnauthenticatedPayloadSize(s string, maxPayloadSize int64) (int64, *LoadWarning, error) {
	const key = "server.max_unauthenticated_payload_size"
	trimmed := strings.TrimSpace(s)
	if trimmed == "" {
		return 0, nil, nil
	}
	n, err := ParseSize(trimmed)
	if err != nil {
		return 0, nil, fmt.Errorf("invalid %s: %w (use a size such as \"64KB\", or \"0\" for off)", key, err)
	}
	if n == 0 {
		// "0", "0KB" and the like are the plain off. A non-zero number that
		// came out as 0 bytes (a fraction such as "0.5B") was probably meant
		// as a limit.
		num := strings.TrimSpace(strings.TrimRight(strings.ToUpper(trimmed), "KMGB "))
		if f, perr := strconv.ParseFloat(num, 64); perr != nil || f != 0 {
			return 0, &LoadWarning{Key: key, Value: s, Message: key + " parses to 0 bytes, which is off: every body is read whole before authentication. Set a size such as \"64KB\" to turn it on"}, nil
		}
		return 0, nil, nil
	}
	if n >= maxPayloadSize {
		return 0, &LoadWarning{Key: key, Value: s, Message: fmt.Sprintf("%s is not below server.max_payload_size (%d bytes), so it could not lower anything: off", key, maxPayloadSize)}, nil
	}
	return n, nil, nil
}

// ParseSize parses a human-readable size string (e.g., "1GB", "500MB", "100KB") to bytes.
// Supports: B, KB, MB, GB (case-insensitive).
// Returns the size in bytes or an error if the format is invalid.
func ParseSize(sizeStr string) (int64, error) {
	sizeStr = strings.TrimSpace(strings.ToUpper(sizeStr))
	if sizeStr == "" {
		return 0, fmt.Errorf("empty size string")
	}

	// Define multipliers (order matters: check longer suffixes first)
	type unitInfo struct {
		suffix     string
		multiplier int64
	}
	units := []unitInfo{
		{"GB", 1024 * 1024 * 1024},
		{"MB", 1024 * 1024},
		{"KB", 1024},
		{"B", 1},
	}

	// Try each suffix from longest to shortest
	for _, unit := range units {
		if strings.HasSuffix(sizeStr, unit.suffix) {
			numStr := strings.TrimSuffix(sizeStr, unit.suffix)
			numStr = strings.TrimSpace(numStr)

			// Ensure the remaining string is a valid number (no trailing non-numeric chars)
			var num float64
			var trailing string
			n, _ := fmt.Sscanf(numStr, "%f%s", &num, &trailing)
			if n == 0 {
				return 0, fmt.Errorf("invalid size number: %s", numStr)
			}
			if trailing != "" {
				// There's extra text after the number - likely an unrecognized unit like "T" in "1TB"
				return 0, fmt.Errorf("invalid size format: %s (use e.g., '1GB', '500MB', '100KB')", sizeStr)
			}
			if num < 0 {
				return 0, fmt.Errorf("size cannot be negative: %s", sizeStr)
			}
			// Bound before converting: an out-of-range float-to-int64
			// conversion is implementation-defined, and on amd64 gives
			// MinInt64, a negative size the checks above have already passed.
			if num*float64(unit.multiplier) >= math.MaxInt64 {
				return 0, fmt.Errorf("size too large: %s", sizeStr)
			}
			return int64(num * float64(unit.multiplier)), nil
		}
	}

	// Try parsing as plain number (bytes)
	var num int64
	var trailing string
	n, _ := fmt.Sscanf(sizeStr, "%d%s", &num, &trailing)
	if n == 0 || trailing != "" {
		return 0, fmt.Errorf("invalid size format: %s (use e.g., '1GB', '500MB', '100KB')", sizeStr)
	}
	if num < 0 {
		return 0, fmt.Errorf("size cannot be negative: %s", sizeStr)
	}
	return num, nil
}

// checkIcebergBackend refuses the primary-backend shapes Iceberg export does not support (#939).
//
//   - storage.backend other than "local" or "s3": the exporter publishes through iceberg-go's
//     FileIO, and Arc links its s3:// driver only.
//   - storage.backend="s3" on Google Cloud Storage's S3-compatible endpoint: Arc reaches GCS
//     through a request signer and checksum policy set on its own S3 client, which iceberg-go's
//     client does not get, so its writes would be refused.
//   - storage.backend="s3" with an iceberg.warehouse outside the storage root: iceberg-go opens
//     every added data file through the table's FileIO, which is bound to the warehouse's bucket,
//     so a warehouse in another bucket fails the first add; one under another prefix of the same
//     bucket is outside what backups and the orphan sweep treat as Arc's.
//   - a cold tier other than S3 (checkIcebergColdTier).
//   - cluster.shared_storage_mode without cluster.failover_enabled: without the compactor lease
//     every compactor-role node exports, and two exporters writing one table's metadata fork it.
func (cfg *Config) checkIcebergBackend() error {
	switch cfg.Storage.Backend {
	case "local":
	case "s3":
		if storage.IsGCSEndpoint(cfg.Storage.S3Endpoint) {
			return fmt.Errorf("iceberg.enabled=true is not supported with storage.backend=\"s3\" on Google Cloud Storage's " +
				"S3-compatible endpoint (storage.s3_endpoint=storage.googleapis.com): Iceberg export supports local and S3 primary storage")
		}
		if err := checkIcebergWarehouseUnderS3Root(cfg.Iceberg.Warehouse, cfg.Storage.S3Bucket, cfg.Storage.S3Prefix); err != nil {
			return err
		}
	default:
		return fmt.Errorf("iceberg.enabled=true requires storage.backend=\"local\" or \"s3\" (got %q): "+
			"Iceberg export does not support %s primary storage", cfg.Storage.Backend, cfg.Storage.Backend)
	}
	if cfg.Cluster.Enabled && cfg.Cluster.SharedStorageMode && !cfg.Cluster.FailoverEnabled {
		return fmt.Errorf("iceberg.enabled=true with cluster.shared_storage_mode=true requires cluster.failover_enabled=true: " +
			"the compactor lease is what keeps a single node exporting, and two exporters writing the same table's " +
			"metadata in shared storage fork its history")
	}
	return nil
}

// checkIcebergColdTier refuses a cold tier Iceberg export cannot track (#939): it follows files
// migrated to an S3 cold tier into the table, and the cold URIs are registered through iceberg-go,
// which Arc links for s3:// only. An Azure or GCS cold tier would drop migrated files from the
// table, and so would S3 on Google Cloud Storage's interop endpoint, whose signer iceberg-go's
// client does not get.
func (cfg *Config) checkIcebergColdTier() error {
	cold := cfg.TieredStorage.Cold
	if cold.Backend != "s3" {
		return fmt.Errorf("iceberg.enabled=true with cold-tier tiering requires tiered_storage.cold.backend=\"s3\" (got %q): "+
			"files migrated to a %s cold tier would leave the Iceberg table. Disable one of them", cold.Backend, cold.Backend)
	}
	if storage.IsGCSEndpoint(cold.S3Endpoint) {
		return fmt.Errorf("iceberg.enabled=true is not supported with an S3 cold tier on Google Cloud Storage's " +
			"S3-compatible endpoint (tiered_storage.cold.s3_endpoint=storage.googleapis.com)")
	}
	return nil
}

// checkIcebergWarehouseUnderS3Root refuses an explicit iceberg.warehouse that is not
// s3://<storage.s3_bucket>/ under storage.s3_prefix, compared on whole path segments
// (s3://b/ab is not under s3://b/a). An empty warehouse means the default, the storage root.
func checkIcebergWarehouseUnderS3Root(warehouse, bucket, prefix string) error {
	warehouse = strings.TrimSpace(warehouse)
	if warehouse == "" {
		return nil
	}
	root := "s3://" + bucket + "/" + strings.TrimSuffix(prefix, "/")
	refuse := func(why string) error {
		return fmt.Errorf("iceberg.warehouse=%q must be inside the storage root %s (%s): Iceberg data files are opened "+
			"through the warehouse's bucket, and metadata outside the root is not covered by backups", warehouse, strings.TrimSuffix(root, "/"), why)
	}
	u, err := url.Parse(warehouse)
	if err != nil {
		return refuse("not a URI")
	}
	if u.Scheme != "s3" {
		return refuse("not an s3:// URI")
	}
	if u.Host != bucket {
		return refuse("a different bucket")
	}
	if u.RawQuery != "" || u.Fragment != "" || u.User != nil {
		return refuse("a URI with a query, fragment or user")
	}
	path := strings.TrimPrefix(u.Path, "/")
	if path != "" {
		if _, err := storage.ValidateObjectPrefix(path); err != nil {
			return refuse(err.Error())
		}
	}
	want, err := storage.ValidateObjectPrefix(prefix)
	if err != nil {
		return refuse(err.Error())
	}
	if !strings.HasPrefix(strings.TrimSuffix(path, "/")+"/", want) && want != "" {
		return refuse("a path outside storage.s3_prefix")
	}
	return nil
}

// glueCatalogID is a 12-digit AWS account ID.
var glueCatalogID = regexp.MustCompile(`^[0-9]{12}$`)

// checkIcebergGlue validates iceberg.glue.* (#1690 option B).
func (c *Config) checkIcebergGlue() error {
	g := c.Iceberg.Glue
	if !g.Enabled {
		return nil
	}
	if !c.Iceberg.Enabled {
		return fmt.Errorf("iceberg.glue.enabled=true requires iceberg.enabled=true: Glue is given the tables the Iceberg export publishes")
	}
	if c.Storage.Backend != "s3" {
		return fmt.Errorf("iceberg.glue.enabled=true requires storage.backend=\"s3\" (got %q): Glue tables point at S3 locations", c.Storage.Backend)
	}
	if ep := strings.ToLower(strings.TrimSpace(c.Storage.S3Endpoint)); ep != "" && !strings.Contains(ep, "amazonaws.com") {
		return fmt.Errorf("iceberg.glue.enabled=true needs data on AWS S3, but storage.s3_endpoint is %q: AWS engines reading Glue could not read it, "+
			"and the S3 credentials would not be valid for Glue", c.Storage.S3Endpoint)
	}
	if g.CatalogID != "" && !glueCatalogID.MatchString(g.CatalogID) {
		return fmt.Errorf("iceberg.glue.catalog_id must be a 12-digit AWS account ID (got %q)", g.CatalogID)
	}
	if g.SyncInterval < 5 {
		return fmt.Errorf("iceberg.glue.sync_interval must be >= 5 seconds (got %d)", g.SyncInterval)
	}
	return nil
}

// waitVisibleMaxBufferAgeMS is the largest ingest.max_buffer_age_ms that
// leaves a write waiting with x-arc-wait: visible half its 20 s budget
// (#1759).
const waitVisibleMaxBufferAgeMS = 10000

// Bounds of ingest.wait_visible_min_interval_ms (#1759) and
// query.fresh_flush_min_interval_ms (#1760). Visible writes and fresh
// queries share one per-measurement record of the last flush and one
// forced-flush budget: an early flush from either makes the measurement not
// due for the other, and either can take the slots the other would use.
//   - The floor, a second, caps the early flushes of one measurement at 3600
//     an hour, what the age trigger alone makes at max_buffer_age_ms = 1000.
//     0 would allow a flush per waiting write.
//   - The ceiling, an hour, is ingest.MaxForceInterval: how long the buffer
//     remembers a measurement's last flush. Past it the entry is pruned and
//     the measurement is due again, so a longer interval would not hold.
const (
	defaultWaitVisibleMinIntervalMS = 5000
	MinWaitVisibleMinIntervalMS     = 1000
	MaxWaitVisibleMinIntervalMS     = 3_600_000
)

// query.fresh_flush_* defaults and bounds (#1760).
const (
	defaultFreshFlushMinIntervalMS = 5000
	defaultFreshFlushMaxWaiters    = 64
	MaxFreshFlushMaxWaiters        = 1024
	// freshFlushMaxBufferAgeMS is the largest ingest.max_buffer_age_ms that
	// leaves a fresh query half its 30 s wait when it cannot flush early.
	freshFlushMaxBufferAgeMS = 15000
)

// freshFlushWarnings are the advisories for query.fresh_flush_enabled
// (#1760), each only with the key on.
func freshFlushWarnings(cfg *Config) []LoadWarning {
	if !cfg.Query.FreshFlushEnabled {
		return nil
	}
	var out []LoadWarning
	refused := func(key, value, why string) {
		out = append(out, LoadWarning{Key: key, Value: value,
			Message: "query.fresh_flush_enabled has no effect " + why + ": a query carrying x-arc-freshness: flush is refused with 400"})
	}
	if cfg.Cluster.Enabled {
		refused("query.fresh_flush_enabled", "true", "with cluster.enabled = true")
	}
	if b := cfg.Storage.Backend; b != "local" {
		refused("storage.backend", b, "on object storage")
	}
	if cfg.TieredStorage.Enabled {
		refused("tiered_storage.enabled", "true", "while tiered storage is active (enabled and licensed)")
	}
	age := cfg.Ingest.MaxBufferAgeMS
	if age > freshFlushMaxBufferAgeMS {
		out = append(out, LoadWarning{
			Key:     "ingest.max_buffer_age_ms",
			Value:   strconv.Itoa(age),
			Message: fmt.Sprintf("ingest.max_buffer_age_ms is above %d with query.fresh_flush_enabled = true: a query carrying x-arc-freshness: flush that cannot flush a measurement early (flushed within query.fresh_flush_min_interval_ms, or no spare flush capacity) waits for its age or size flush, at most 30 s, so it can be answered 504 (timeout)", freshFlushMaxBufferAgeMS),
		})
	}
	if t := cfg.Query.Timeout; t > 0 && age >= t*1000 {
		out = append(out, LoadWarning{
			Key:     "ingest.max_buffer_age_ms",
			Value:   strconv.Itoa(age),
			Message: fmt.Sprintf("ingest.max_buffer_age_ms (%d) is at or above query.timeout (%d s) with query.fresh_flush_enabled = true: a query carrying x-arc-freshness: flush that waits for an age flush can time out first (504)", age, t),
		})
	}
	// At an age <= 0 (never validated) every sweep flushes every buffer.
	if iv := cfg.Query.FreshFlushMinIntervalMS; age > 0 && iv > age {
		out = append(out, LoadWarning{
			Key:     "query.fresh_flush_min_interval_ms",
			Value:   strconv.Itoa(iv),
			Message: fmt.Sprintf("query.fresh_flush_min_interval_ms (%d) is above ingest.max_buffer_age_ms (%d): on a measurement written continuously the age flush comes first, so a query carrying x-arc-freshness: flush flushes early only a measurement idle for longer than the difference", iv, age),
		})
	}
	return out
}

// waitVisibleWarnings are the advisories for ingest.wait_visible_enabled
// (#1759), each only with the key on.
func waitVisibleWarnings(cfg *Config) []LoadWarning {
	if !cfg.Ingest.WaitVisibleEnabled {
		return nil
	}
	var out []LoadWarning
	if cfg.Cluster.Enabled {
		out = append(out, LoadWarning{
			Key:     "ingest.wait_visible_enabled",
			Value:   "true",
			Message: "ingest.wait_visible_enabled has no effect with cluster.enabled = true: a write carrying x-arc-wait: visible is refused with 400 and nothing written",
		})
	}
	// The same test as the handlers' storageConfirmable (api.WaitVisibleConfig).
	if b := cfg.Storage.Backend; b != "local" {
		out = append(out, LoadWarning{
			Key:     "storage.backend",
			Value:   b,
			Message: "ingest.wait_visible_enabled = true on object storage: a write carrying x-arc-wait: visible still waits for its rows' flush, then is answered 202 (storage_not_confirmable); only local storage confirms visibility in this version",
		})
	}
	if cfg.Ingest.MaxBufferAgeMS > waitVisibleMaxBufferAgeMS {
		out = append(out, LoadWarning{
			Key:     "ingest.max_buffer_age_ms",
			Value:   strconv.Itoa(cfg.Ingest.MaxBufferAgeMS),
			Message: fmt.Sprintf("ingest.max_buffer_age_ms is above %d with ingest.wait_visible_enabled = true: a write carrying x-arc-wait: visible that cannot flush its measurement early (flushed within ingest.wait_visible_min_interval_ms, or no spare flush capacity) waits for its rows' age or size flush, at most 20 s, so on a measurement that does not reach ingest.max_buffer_size within the age it can be answered 202 (timeout) instead of 204", waitVisibleMaxBufferAgeMS),
		})
	}
	// At an age <= 0 (never validated) every sweep flushes every buffer, so
	// the comparison means nothing.
	if iv := cfg.Ingest.WaitVisibleMinIntervalMS; cfg.Ingest.MaxBufferAgeMS > 0 && iv > cfg.Ingest.MaxBufferAgeMS {
		out = append(out, LoadWarning{
			Key:     "ingest.wait_visible_min_interval_ms",
			Value:   strconv.Itoa(iv),
			Message: fmt.Sprintf("ingest.wait_visible_min_interval_ms (%d) is above ingest.max_buffer_age_ms (%d): on a measurement written continuously the age flush comes first, so a write carrying x-arc-wait: visible is flushed early only on a measurement that was idle for longer than the difference", iv, cfg.Ingest.MaxBufferAgeMS),
		})
	}
	return out
}
