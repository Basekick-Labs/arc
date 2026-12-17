package tiering

import "time"

// Tier represents a storage tier
type Tier string

const (
	// TierHot represents local/fast storage for recent data
	TierHot Tier = "hot"
	// TierCold represents S3/Azure/GCS archive storage for historical data
	TierCold Tier = "cold"
)

// String returns the string representation of a Tier
func (t Tier) String() string {
	return string(t)
}

// IsValid returns true if the tier is a valid tier value
func (t Tier) IsValid() bool {
	switch t {
	case TierHot, TierCold:
		return true
	default:
		return false
	}
}

// TierFromString converts a string to a Tier
func TierFromString(s string) Tier {
	switch s {
	case "hot":
		return TierHot
	case "cold":
		return TierCold
	default:
		return TierHot // Default to hot tier
	}
}

// FileMetadata represents metadata about a file in the tiering system
type FileMetadata struct {
	ID            int64      `json:"id"`
	Path          string     `json:"path"`
	Database      string     `json:"database"`
	Measurement   string     `json:"measurement"`
	PartitionTime time.Time  `json:"partition_time"`
	Tier          Tier       `json:"tier"`
	SizeBytes     int64      `json:"size_bytes"`
	CreatedAt     time.Time  `json:"created_at"`
	MigratedAt    *time.Time `json:"migrated_at,omitempty"`
	// QuarantinedAt is set once tiering has established that the file's
	// storage key is permanently unusable and stopped selecting it for
	// migration or reconciliation (#758). The tier is left as it was.
	QuarantinedAt    *time.Time `json:"quarantined_at,omitempty"`
	QuarantineReason string     `json:"quarantine_reason,omitempty"`
}

// MigrationCandidate represents a file that is eligible for tier migration
type MigrationCandidate struct {
	Path          string        `json:"path"`
	Database      string        `json:"database"`
	Measurement   string        `json:"measurement"`
	PartitionTime time.Time     `json:"partition_time"`
	SizeBytes     int64         `json:"size_bytes"`
	CurrentTier   Tier          `json:"current_tier"`
	TargetTier    Tier          `json:"target_tier"`
	Age           time.Duration `json:"age"`
}

// MigrationRecord represents a completed or failed migration
type MigrationRecord struct {
	ID          int64      `json:"id"`
	FilePath    string     `json:"file_path"`
	Database    string     `json:"database"`
	FromTier    Tier       `json:"from_tier"`
	ToTier      Tier       `json:"to_tier"`
	SizeBytes   int64      `json:"size_bytes"`
	StartedAt   time.Time  `json:"started_at"`
	CompletedAt *time.Time `json:"completed_at,omitempty"`
	Error       string     `json:"error,omitempty"`
}

// TieredPath represents a storage path with its tier information
type TieredPath struct {
	Path    string `json:"path"`
	Tier    Tier   `json:"tier"`
	Backend string `json:"backend"` // "local", "s3", "azure", "gcs"
}

// TierStats holds statistics for a single tier
type TierStats struct {
	Tier        Tier   `json:"tier"`
	Enabled     bool   `json:"enabled"`
	Backend     string `json:"backend"`
	FileCount   int64  `json:"file_count"`
	TotalSizeMB int64  `json:"total_size_mb"`
}

// StatusResponse represents the tiering status API response
type StatusResponse struct {
	Enabled      bool                 `json:"enabled"`
	LicenseValid bool                 `json:"license_valid"`
	Reason       string               `json:"reason,omitempty"`
	Tiers        map[string]TierStats `json:"tiers,omitempty"`
	// QuarantinedFiles counts file index rows tiering will never act on
	// again because their storage key is permanently unusable (#758). It
	// should be zero; each one needs a rename by hand.
	QuarantinedFiles int64            `json:"quarantined_files"`
	Scheduler        *SchedulerStatus `json:"scheduler,omitempty"`
	// ReplicationEvents counts the tier metadata updates this node made for
	// files it did not write itself: files the cluster replication puller
	// pulled, and local copies the delete workers removed. Dropped counts
	// reports discarded — a drainer that stopped making progress for long
	// enough to hit the queue's memory bound, a shutdown with work still
	// queued, or a licence that had lapsed — and is zero on a healthy node; a
	// non-zero one means some rows wait for the next tier scan, which costs
	// this node partition pruning until then. Absent on a node with no
	// cluster replication.
	ReplicationEvents *TierEventCounts `json:"replication_events,omitempty"`
	// LastScan is this node's most recent tier scan, absent until it has
	// run one. It is the only way a TRUNCATED scan is observable after the
	// fact: the startup scan has no HTTP response to carry its result, and
	// a health check cannot ask POST /tiering/scan without starting a scan.
	// A LastScan with truncated set means tier rows are incomplete and no
	// stale hot row was retired, which costs this node partition pruning
	// until a scan completes (#1154).
	LastScan   *ScanResult `json:"last_scan,omitempty"`
	LastScanAt *time.Time  `json:"last_scan_at,omitempty"`
	// ColdMetadata says whether this node's cold tier rows are a complete
	// record of the cold store. Only when they are does a read whose cold
	// listing failed answer from hot data for a range with no cold rows;
	// otherwise that read fails (#1550). Absent without a cold tier.
	ColdMetadata *ColdMetadataStatus `json:"cold_metadata,omitempty"`
	// ColdMissingObjects is the last check of cold rows whose object is gone
	// from cold storage (#1551). Absent without a usable cold tier, before
	// the first cold sync, and on a cluster reader (#1563).
	ColdMissingObjects *ColdMissingObjectsStatus `json:"cold_missing_objects,omitempty"`
}

// ColdMetadataStatus is StatusResponse.ColdMetadata.
type ColdMetadataStatus struct {
	Authoritative bool   `json:"authoritative"`
	Reason        string `json:"reason,omitempty"`
}

// TierEventCounts is the drainer's tally for StatusResponse.
type TierEventCounts struct {
	Applied int64 `json:"applied"`
	Dropped int64 `json:"dropped"`
	Failed  int64 `json:"failed"`
}

// SchedulerStatus represents the migration scheduler status
type SchedulerStatus struct {
	Running  bool       `json:"running"`
	Schedule string     `json:"schedule"`
	NextRun  *time.Time `json:"next_run,omitempty"`
	LastRun  *time.Time `json:"last_run,omitempty"`
	// RoleGated is true when a cluster gate is wired and this node is not
	// the primary writer: its cycles sync tier metadata but never migrate.
	// Operators asking "why is this node not migrating" read this field.
	RoleGated bool `json:"role_gated"`
	// ColdWritesBlocked is why migration to cold is off on this node (the
	// cold store failed the startup write check, #2079), or "".
	ColdWritesBlocked string `json:"cold_writes_blocked,omitempty"`
}
