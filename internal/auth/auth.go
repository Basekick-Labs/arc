package auth

import (
	"context"
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/basekick-labs/arc/internal/metrics"
	"github.com/rs/zerolog"
	"golang.org/x/sync/singleflight"

	_ "github.com/mattn/go-sqlite3"
)

// PermissionsNone is the explicit sentinel a caller passes to CreateToken /
// CreateTokenWithValue to request a token with NO OSS-level permissions (an
// RBAC-only token, whose access comes solely from team/role grants).
//
// It exists because the permissions parameter is overloaded: an empty string
// ("") means "use the default read,write" — a contract relied on by bootstrap
// and existing callers (see TestCreateTokenWithValue "default permissions are
// read,write when empty"). Without a distinct sentinel there is no way to
// express "deliberately empty", so requests for a least-privilege RBAC-only
// token were silently upgraded to read,write — a privilege-escalation-shaped
// bug (a token meant to be scoped to one database via RBAC instead got
// wildcard read,write). The sentinel is normalised to a stored empty string
// by storePermissions; the verify path already maps stored-empty to an empty
// permission set (RBAC-only).
const PermissionsNone = "\x00none"

// storePermissions resolves the overloaded permissions argument into the exact
// string persisted in api_tokens.permissions:
//   - ""              => "read,write" (default contract, unchanged)
//   - PermissionsNone => ""           (deliberate RBAC-only, no OSS perms)
//   - anything else   => as-is
func storePermissions(permissions string) string {
	switch permissions {
	case "":
		return "read,write"
	case PermissionsNone:
		return ""
	default:
		return permissions
	}
}

// TokenInfo represents token metadata returned by verify
type TokenInfo struct {
	ID          int64     `json:"id"`
	Name        string    `json:"name"`
	Description string    `json:"description,omitempty"`
	Permissions []string  `json:"permissions"`
	CreatedAt   time.Time `json:"created_at"`
	// LastUsedAt is a pointer so omitempty omits it for a never-used token — a
	// value time.Time is never omitted and would render "0001-01-01T00:00:00Z"
	// (#546). Matches the sibling ExpiresAt pointer.
	LastUsedAt *time.Time `json:"last_used_at,omitempty"`
	Enabled    bool       `json:"enabled"`
	ExpiresAt  *time.Time `json:"expires_at"`
	// Fingerprint identifies the token's stored hash (tokenFingerprint),
	// never its secret. A forwarding node asserts it with the token's ID
	// (#1305): an ID alone can name a different token on a node that kept a
	// pre-26.06.1 local row at that ID (cluster_apply.go).
	Fingerprint string `json:"-"`
	// NodeLocal marks, in the admin list and get on a cluster node, a token
	// the cluster does not manage: it exists only in this node's database
	// (#1630). NodeID is that node. Both are unset everywhere else, including
	// on every authentication.
	NodeLocal bool   `json:"node_local,omitempty"`
	NodeID    string `json:"node_id,omitempty"`
	// Platform marks, in the admin list and get, the token auth.platform_token
	// manages (#2028): the API refuses every write to it. Unset everywhere
	// else, including on every authentication.
	Platform bool `json:"platform,omitempty"`
}

// TokenFingerprint is the hex SHA-256 of a token's stored hash: what
// TokenInfo.Fingerprint carries, computable from the cluster state's copy of
// the hash too (#1627).
func TokenFingerprint(tokenHash string) string { return tokenFingerprint(tokenHash) }

// tokenFingerprint is the hex SHA-256 of a token's stored hash.
func tokenFingerprint(tokenHash string) string {
	sum := sha256.Sum256([]byte(tokenHash))
	return hex.EncodeToString(sum[:])
}

// cacheEntry represents a cached token.
//
// Two distinct expiries are in play and must not be confused:
//
//   - expiresAt (this struct) is the CACHE deadline — how long this memoized
//     lookup may be reused before it must be re-read from SQLite. Derived from
//     cacheTTL, capped at the token's own expiry (see VerifyToken).
//   - info.ExpiresAt is the TOKEN's credential expiry — the point past which
//     the token is no longer a valid credential at all, regardless of caching.
//
// VerifyToken enforces info.ExpiresAt on the cache-hit path as well as the
// database path. Checking only the cache deadline let a token that expired
// while cached stay authorized for up to cacheTTL.
type cacheEntry struct {
	info      *TokenInfo
	expiresAt time.Time
}

// lastUsedUpdate is a pending "this token was used at this time" record,
// applied asynchronously by lastUsedLoop.
type lastUsedUpdate struct {
	tokenID int64
	at      time.Time
}

// lastUsedBufferSize bounds the number of pending last_used_at updates.
//
// Updates are only produced on a cache miss (a cache hit returns before the
// send), so in steady state this queue is nearly empty. The buffer absorbs a
// burst of distinct tokens; past that, sends are dropped rather than blocking
// the authentication hot path. Dropping is safe: last_used_at is a coarse
// observability stat, and under a burst the surviving updates carry
// approximately the same information.
const lastUsedBufferSize = 256

// AuthManager handles API token authentication with SQLite storage
type AuthManager struct {
	// reconcileNow: SetClusterReconcileNow (#1987).
	reconcileNow atomic.Pointer[clusterTokenReconcileNow]
	// nodeLocalChanged: SetNodeLocalTokensChanged (#1992).
	nodeLocalChanged atomic.Pointer[func()]

	db           *sql.DB
	dbPath       string
	cacheTTL     time.Duration
	maxCacheSize int

	cache          map[string]cacheEntry // cache key (sha256 of token) -> cached info
	idCache        map[int64]cacheEntry  // token ID -> cached info, for forwarded requests (TokenForForward)
	cacheMu        sync.RWMutex
	cacheHits      atomic.Int64
	cacheMisses    atomic.Int64
	cacheEvictions atomic.Int64
	// cacheCoalesced counts requests that joined another request's lookup of
	// the same token instead of running their own (verifyFlight, #2104).
	cacheCoalesced atomic.Int64

	// cacheGen counts InvalidateCache calls. It is bumped under cacheMu
	// before the maps are cleared; a lookup notes it before reading the
	// database and stores its result only if it is unchanged, so a lookup
	// that read a row before a revoke, rotate or delete cannot put the old
	// row back in either cache after InvalidateCache (#2104). It is also
	// part of verifyFlight's key, so a request arriving after an
	// invalidation never joins a lookup that started before it.
	cacheGen atomic.Uint64

	// verifyFlight coalesces concurrent VerifyToken misses for one token
	// into one lookup: one SQLite read and one PBKDF2 verification (600 000
	// iterations) instead of one per request. Without it, 100 sessions
	// presenting the same token to a freshly started node — or at the
	// moment its cache entry expires — each ran their own (#2104).
	verifyFlight singleflight.Group

	// verifyHashFn, when set, replaces verifyTokenHash in VerifyToken's
	// lookup. A test seam; nil in production.
	verifyHashFn func(token, hash string) bool

	// legacyVerifyMu runs verifications against legacy (pre-PBKDF2) hashes
	// one at a time. Every presented token whose prefix matches no row is
	// still checked against every enabled __legacy__ row, so an invalid
	// token costs one hash per legacy row. Those checks used to run one at a
	// time because the lookup held the auth database's single connection;
	// with the connection released before hashing (#2104), distinct invalid
	// tokens would otherwise hash on every core at once.
	legacyVerifyMu sync.Mutex

	// forwardReadHook, when set, runs in TokenForForward between the row
	// read and the idCache insert. A test seam; nil in production.
	forwardReadHook func()

	// shutdown is closed by Close to stop every background goroutine this
	// manager owns: the cache janitor (cleanupLoop) and the last_used_at
	// writer (lastUsedLoop).
	//
	// Named for what it governs rather than for one of its consumers. It was
	// previously "cleanupDone", which read as though it covered only the cache
	// janitor — a janitor that never touches the database. That reading is
	// part of why the last_used_at writer was originally left untracked
	// entirely (#325): the manager appeared to already have a shutdown signal,
	// so it was not obvious that nothing was waiting on the DB writer.
	shutdown chan struct{}

	// lastUsedCh carries token IDs whose last_used_at needs updating. A single
	// writer goroutine (lastUsedLoop) drains it, so the number of concurrent
	// UPDATEs is bounded at one regardless of request volume — important
	// because the auth DB is limited to a single connection (SetMaxOpenConns(1),
	// SQLite has one writer). Sends never block: a full channel drops the
	// update, which is acceptable for a best-effort "when was this token last
	// seen" statistic.
	lastUsedCh chan lastUsedUpdate
	// lastUsedWG tracks lastUsedLoop so Close can wait for the final drain
	// before closing the database, rather than letting an in-flight UPDATE
	// race db.Close() and log a spurious "sql: database is closed" error.
	lastUsedWG sync.WaitGroup

	logger zerolog.Logger

	// tokenRowHook is called with a token ID after this node writes that
	// token's api_tokens row. RBAC registers its per-token cache here: its
	// membership query reads the row's raft_materialised (#1630).
	tokenRowHook atomic.Pointer[func(int64)]

	// proposer is the Raft seam for cluster-wide auth state replication.
	// When non-nil (Enterprise cluster mode), every write method routes
	// through here so the change applies on every node via the FSM. When
	// nil (OSS / standalone), the write methods fall through to the
	// existing direct-SQLite path — runtime behavior unchanged for OSS.
	// Set via SetRaftProposer, typically once at startup from
	// cmd/arc/main.go after both AuthManager and the cluster coordinator
	// are constructed. Phase A: Cluster Auth Convergence.
	//
	// proposerMu guards reads of `proposer` against the rare reconfigure
	// case (Stop() unsetting it during shutdown). All hot-path writes
	// take it for read.
	proposer   RaftProposer
	proposerMu sync.RWMutex

	// platformID is the arc-platform row's ID while auth.platform_token is
	// set, 0 otherwise (#2028). See platformTokenID.
	platformID atomic.Int64
}

// Logger returns the auth component logger.
func (am *AuthManager) Logger() zerolog.Logger {
	return am.logger
}

// NewAuthManager creates a new authentication manager
func NewAuthManager(dbPath string, cacheTTL time.Duration, maxCacheSize int, logger zerolog.Logger) (*AuthManager, error) {
	// dbPath is a bare filesystem path by contract (e.g. "./data/arc.db" — see
	// the auth.db_path default in internal/config). The sql.Open call below
	// appends "?_journal_mode=WAL&..." unconditionally, so dbPath must NOT
	// already be a file: URI or carry query parameters. ":memory:" (and the
	// "file::memory:" shared-cache form) are the only non-filesystem inputs,
	// used by tests; they have no on-disk footprint, so skip all file ops.
	isInMemory := dbPath == ":memory:" || strings.HasPrefix(dbPath, "file::memory:")

	if !isInMemory {
		// Ensure the parent directory exists.
		if err := os.MkdirAll(filepath.Dir(dbPath), 0700); err != nil {
			return nil, fmt.Errorf("failed to create db directory: %w", err)
		}

		// Pre-create the SQLite file with owner-only permissions (0600) so
		// there is no window where the file exists with the default umask
		// (typically 0644, world-readable) before the Chmod below runs. The
		// auth DB holds token hashes; it must never be world-readable. If the
		// file already exists, OpenFile leaves its permissions unchanged, which
		// the explicit Chmod after Ping then tightens.
		f, err := os.OpenFile(dbPath, os.O_CREATE|os.O_RDWR, 0600)
		if err != nil {
			return nil, fmt.Errorf("failed to create auth DB file: %w", err)
		}
		f.Close()
	}

	db, err := sql.Open("sqlite3", dbPath+"?_journal_mode=WAL&_busy_timeout=5000&_foreign_keys=ON")
	if err != nil {
		return nil, fmt.Errorf("failed to open auth database: %w", err)
	}

	// Set connection pool settings
	db.SetMaxOpenConns(1) // SQLite only supports one writer
	db.SetMaxIdleConns(1)
	db.SetConnMaxLifetime(time.Hour)

	// Force a connection so the SQLite file is initialized on disk
	// (sql.Open validates the DSN but defers file creation to first use).
	if err := db.Ping(); err != nil {
		db.Close()
		return nil, fmt.Errorf("failed to ping auth database: %w", err)
	}

	if !isInMemory {
		// Tighten to 0600 even if the file pre-existed with looser permissions
		// from an earlier deployment.
		if err := os.Chmod(dbPath, 0600); err != nil {
			db.Close()
			return nil, fmt.Errorf("failed to set auth DB permissions: %w", err)
		}
	}

	am := &AuthManager{
		db:           db,
		dbPath:       dbPath,
		cacheTTL:     cacheTTL,
		maxCacheSize: maxCacheSize,
		cache:        make(map[string]cacheEntry),
		idCache:      make(map[int64]cacheEntry),
		shutdown:     make(chan struct{}),
		lastUsedCh:   make(chan lastUsedUpdate, lastUsedBufferSize),
		logger:       logger.With().Str("component", "auth").Logger(),
	}

	if err := am.initDB(); err != nil {
		db.Close()
		return nil, err
	}

	if !isInMemory {
		// SQLite in WAL mode creates -wal and -shm files alongside the main
		// database on first write (initDB above). Apply 0600 to these as well —
		// they're created with the process umask (typically 0644) and can
		// contain recently-committed token hashes. We run this after initDB
		// so the files are guaranteed to exist on a fresh install; on
		// pre-existing deployments this tightens permissions that were set
		// by an earlier version.
		//
		// Chmod directly and ignore not-exist errors — avoids the TOCTOU
		// race between Stat+Chmod. On a fresh install with no -wal yet
		// (unlikely after initDB, but possible), the not-exist is harmless.
		//
		// Resolve symlinks first: SQLite creates -wal/-shm beside the DB's
		// real path, so if dbPath is a symlink (e.g. /etc/arc/auth.db ->
		// /var/lib/arc/auth.db), "dbPath+ext" points at a non-existent
		// sibling of the link and the Chmod would silently no-op, leaving
		// the real WAL/SHM at the process umask. EvalSymlinks gives the
		// canonical path; fall back to dbPath if it can't be resolved.
		walBase := dbPath
		if resolved, err := filepath.EvalSymlinks(dbPath); err == nil {
			walBase = resolved
		} else {
			// Fall back to dbPath, but surface it: if dbPath is in fact a
			// symlink, the WAL/SHM chmod below targets the wrong (link-side)
			// paths and silently no-ops, leaving the real files at the umask.
			am.logger.Warn().Err(err).Str("db_path", dbPath).
				Msg("Could not resolve auth DB symlinks; WAL/SHM permissions may not be hardened if the path is a symlink")
		}
		for _, ext := range []string{"-wal", "-shm"} {
			p := walBase + ext
			if err := os.Chmod(p, 0600); err != nil && !os.IsNotExist(err) {
				db.Close()
				return nil, fmt.Errorf("failed to set auth DB %s permissions: %w", ext, err)
			}
		}
	}

	// Start background cleanup
	go am.cleanupLoop()

	// Start the single last_used_at writer
	am.lastUsedWG.Add(1)
	go am.lastUsedLoop()

	am.logger.Debug().
		Str("db_path", dbPath).
		Dur("cache_ttl", cacheTTL).
		Int("max_cache_size", maxCacheSize).
		Msg("AuthManager initialized")

	return am, nil
}

// initDB creates the tokens table if it doesn't exist
func (am *AuthManager) initDB() error {
	_, err := am.db.Exec(`
		CREATE TABLE IF NOT EXISTS api_tokens (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			name TEXT NOT NULL UNIQUE,
			token_hash TEXT NOT NULL,
			description TEXT,
			permissions TEXT DEFAULT 'read,write',
			created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
			last_used_at TIMESTAMP,
			expires_at TIMESTAMP,
			enabled INTEGER DEFAULT 1
		)
	`)
	if err != nil {
		return fmt.Errorf("failed to create api_tokens table: %w", err)
	}

	// Create index for faster lookups
	_, err = am.db.Exec(`CREATE INDEX IF NOT EXISTS idx_api_tokens_enabled ON api_tokens(enabled)`)
	if err != nil {
		return fmt.Errorf("failed to create index: %w", err)
	}

	// Migration: add expires_at column if it doesn't exist (for databases created by Python)
	_, err = am.db.Exec(`ALTER TABLE api_tokens ADD COLUMN expires_at TIMESTAMP`)
	if err != nil {
		// Ignore "duplicate column" error - column already exists
		if !strings.Contains(err.Error(), "duplicate column") {
			am.logger.Debug().Err(err).Msg("expires_at column already exists or migration failed")
		}
	}

	// Migration: add token_prefix column for O(1) token lookup optimization
	// token_prefix stores first 16 chars of SHA256(token) for fast filtering
	_, err = am.db.Exec(`ALTER TABLE api_tokens ADD COLUMN token_prefix TEXT`)
	if err != nil {
		if !strings.Contains(err.Error(), "duplicate column") {
			am.logger.Debug().Err(err).Msg("token_prefix column already exists or migration failed")
		}
	}

	// Create index on token_prefix for fast lookups
	_, err = am.db.Exec(`CREATE INDEX IF NOT EXISTS idx_api_tokens_prefix ON api_tokens(token_prefix)`)
	if err != nil {
		am.logger.Debug().Err(err).Msg("Failed to create token_prefix index")
	}

	// Backfill token_prefix for existing tokens that don't have it
	// This is a one-time migration that will be skipped if all tokens have prefixes
	am.backfillTokenPrefixes()

	// raft_materialised marks a row this node wrote from the cluster's Raft
	// state (#1336). Only a marked row may be changed or removed by a cluster
	// apply or by the reconcile against the FSM; an unmarked row is local —
	// a pre-26.06.1 token, or one created while the node ran standalone after
	// a failed coordinator start — and nothing replicated may touch it.
	if err := addRaftMaterialisedColumn(am.db, "api_tokens"); err != nil {
		return err
	}
	am.backfillRaftMaterialisedTokens()

	// Initialize RBAC tables (Enterprise feature)
	if err := am.initRBACTables(); err != nil {
		return fmt.Errorf("failed to initialize RBAC tables: %w", err)
	}

	return nil
}

// initRBACTables creates the RBAC tables for enterprise features
func (am *AuthManager) initRBACTables() error {
	// Organizations table
	_, err := am.db.Exec(`
		CREATE TABLE IF NOT EXISTS rbac_organizations (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			name TEXT NOT NULL UNIQUE,
			description TEXT,
			created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
			updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
			enabled INTEGER DEFAULT 1
		)
	`)
	if err != nil {
		return fmt.Errorf("failed to create rbac_organizations table: %w", err)
	}

	// Teams table
	_, err = am.db.Exec(`
		CREATE TABLE IF NOT EXISTS rbac_teams (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			organization_id INTEGER NOT NULL,
			name TEXT NOT NULL,
			description TEXT,
			created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
			updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
			enabled INTEGER DEFAULT 1,
			FOREIGN KEY (organization_id) REFERENCES rbac_organizations(id) ON DELETE CASCADE,
			UNIQUE(organization_id, name)
		)
	`)
	if err != nil {
		return fmt.Errorf("failed to create rbac_teams table: %w", err)
	}

	// Roles table
	_, err = am.db.Exec(`
		CREATE TABLE IF NOT EXISTS rbac_roles (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			team_id INTEGER NOT NULL,
			database_pattern TEXT NOT NULL,
			permissions TEXT NOT NULL,
			created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
			FOREIGN KEY (team_id) REFERENCES rbac_teams(id) ON DELETE CASCADE
		)
	`)
	if err != nil {
		return fmt.Errorf("failed to create rbac_roles table: %w", err)
	}

	// Measurement permissions table
	_, err = am.db.Exec(`
		CREATE TABLE IF NOT EXISTS rbac_measurement_permissions (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			role_id INTEGER NOT NULL,
			measurement_pattern TEXT NOT NULL,
			permissions TEXT NOT NULL,
			created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
			FOREIGN KEY (role_id) REFERENCES rbac_roles(id) ON DELETE CASCADE
		)
	`)
	if err != nil {
		return fmt.Errorf("failed to create rbac_measurement_permissions table: %w", err)
	}

	// Token memberships table
	_, err = am.db.Exec(`
		CREATE TABLE IF NOT EXISTS rbac_token_memberships (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			token_id INTEGER NOT NULL,
			team_id INTEGER NOT NULL,
			created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
			FOREIGN KEY (token_id) REFERENCES api_tokens(id) ON DELETE CASCADE,
			FOREIGN KEY (team_id) REFERENCES rbac_teams(id) ON DELETE CASCADE,
			UNIQUE(token_id, team_id)
		)
	`)
	if err != nil {
		return fmt.Errorf("failed to create rbac_token_memberships table: %w", err)
	}

	// raft_materialised on every RBAC table: see initDB (#1336).
	for _, table := range []string{"rbac_organizations", "rbac_teams", "rbac_roles", "rbac_measurement_permissions", "rbac_token_memberships"} {
		if err := addRaftMaterialisedColumn(am.db, table); err != nil {
			return err
		}
	}

	// Where the last reconcile against the cluster FSM left off (#1336): a
	// single row holding the Raft term and the FSM's applied index. A later
	// boot whose history is BELOW it is running on a rebuilt Raft.
	if _, err := am.db.Exec(`
		CREATE TABLE IF NOT EXISTS cluster_auth_reconcile_state (
			id INTEGER PRIMARY KEY CHECK (id = 1),
			raft_term INTEGER NOT NULL,
			applied_index INTEGER NOT NULL
		)
	`); err != nil {
		return fmt.Errorf("failed to create cluster_auth_reconcile_state table: %w", err)
	}

	// Create indexes for performance
	indexes := []string{
		`CREATE INDEX IF NOT EXISTS idx_rbac_teams_org ON rbac_teams(organization_id)`,
		`CREATE INDEX IF NOT EXISTS idx_rbac_roles_team ON rbac_roles(team_id)`,
		`CREATE INDEX IF NOT EXISTS idx_rbac_measurement_perms_role ON rbac_measurement_permissions(role_id)`,
		`CREATE INDEX IF NOT EXISTS idx_rbac_token_memberships_token ON rbac_token_memberships(token_id)`,
		`CREATE INDEX IF NOT EXISTS idx_rbac_token_memberships_team ON rbac_token_memberships(team_id)`,
	}

	for _, idx := range indexes {
		if _, err := am.db.Exec(idx); err != nil {
			am.logger.Debug().Err(err).Str("index", idx).Msg("Failed to create RBAC index")
		}
	}

	am.logger.Debug().Msg("RBAC tables initialized")
	return nil
}

// addRaftMaterialisedColumn adds the #1336 marker column to table. A
// "duplicate column" error means an earlier start already added it.
func addRaftMaterialisedColumn(db *sql.DB, table string) error {
	_, err := db.Exec(`ALTER TABLE ` + table + ` ADD COLUMN raft_materialised INTEGER NOT NULL DEFAULT 0`)
	if err != nil && !strings.Contains(err.Error(), "duplicate column") {
		return fmt.Errorf("add raft_materialised to %s: %w", table, err)
	}
	return nil
}

// clusterCreatedAtGlob matches the created_at text only a cluster apply
// writes. ApplyCreateToken binds a Go time.Time, which go-sqlite3 stores as
// "2006-01-02 15:04:05.999999999-07:00": always with a UTC offset. Every
// local path leaves created_at to CURRENT_TIMESTAMP, which never carries one
// ("2026-09-10 21:32:45").
const clusterCreatedAtGlob = `[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9] [0-9][0-9]:[0-9][0-9]:[0-9][0-9]*[+-][0-9][0-9]:[0-9][0-9]`

// backfillRaftMaterialisedTokens marks the token rows a cluster apply wrote
// before the marker existed (#1336). Without it, a replicated token deleted
// while this node was away before the upgrade would be indistinguishable
// from a local one and keep authenticating. Idempotent; a failure leaves the
// rows unmarked, which only means they are reported instead of reconciled.
func (am *AuthManager) backfillRaftMaterialisedTokens() {
	result, err := am.db.Exec(
		`UPDATE api_tokens SET raft_materialised = 1 WHERE raft_materialised = 0 AND created_at GLOB ?`,
		clusterCreatedAtGlob,
	)
	if err != nil {
		am.logger.Error().Err(err).Msg("Failed to mark cluster-written api_tokens rows; they are reported instead of reconciled")
		return
	}
	if n, _ := result.RowsAffected(); n > 0 {
		am.logger.Info().Int64("rows", n).Msg("Marked api_tokens rows written by the cluster before #1336")
	}
}

// backfillTokenPrefixes populates token_prefix for tokens that don't have it
// This handles migration from older versions where token_prefix didn't exist
func (am *AuthManager) backfillTokenPrefixes() {
	// Check if there are any tokens without prefix
	var count int
	err := am.db.QueryRow(`SELECT COUNT(*) FROM api_tokens WHERE token_prefix IS NULL OR token_prefix = ''`).Scan(&count)
	if err != nil || count == 0 {
		return // No migration needed
	}

	am.logger.Info().Int("count", count).Msg("Backfilling token_prefix for existing tokens")

	// For existing tokens, we can't compute the prefix from the bcrypt hash
	// We'll need to mark them with a special value that forces full scan
	// When tokens are rotated or new tokens created, they'll get proper prefixes
	_, err = am.db.Exec(`UPDATE api_tokens SET token_prefix = '__legacy__' WHERE token_prefix IS NULL OR token_prefix = ''`)
	if err != nil {
		am.logger.Error().Err(err).Msg("Failed to backfill token_prefix")
	}
}

// cleanupLoop runs periodic cache cleanup
func (am *AuthManager) cleanupLoop() {
	interval := am.cacheTTL
	if interval < 10*time.Second {
		interval = 10 * time.Second
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			am.cleanupExpiredCache()
		case <-am.shutdown:
			return
		}
	}
}

// recordLastUsed queues a last_used_at update for the given token.
//
// This runs on the authentication hot path, so it must never block: if the
// buffer is full the update is dropped. last_used_at is a best-effort stat,
// and a burst large enough to fill the buffer is one where the dropped
// updates would have carried nearly the same timestamp as the queued ones.
func (am *AuthManager) recordLastUsed(tokenID int64, at time.Time) {
	select {
	case am.lastUsedCh <- lastUsedUpdate{tokenID: tokenID, at: at}:
	default:
		// Queue full — drop. Debug rather than Warn: under sustained load this
		// would otherwise emit one line per authentication.
		am.logger.Debug().
			Int64("token_id", tokenID).
			Msg("last_used_at update queue full, dropping update")
	}
}

// lastUsedLoop is the single writer applying last_used_at updates.
//
// Serializing through one goroutine bounds concurrent UPDATEs at one, which
// matters because the auth DB runs with SetMaxOpenConns(1) — the previous
// fire-and-forget goroutine-per-verification could pile an unbounded number of
// writers onto that single connection, competing with live authentication
// queries.
//
// On shutdown it drains whatever is already queued before returning, so Close
// can wait for it and no UPDATE races db.Close().
func (am *AuthManager) lastUsedLoop() {
	defer am.lastUsedWG.Done()

	for {
		select {
		case u := <-am.lastUsedCh:
			am.applyLastUsed(u)
		case <-am.shutdown:
			// Drain what is already queued, then stop. Only updates already in
			// the buffer are applied — VerifyToken may still be sending
			// concurrently, and those are dropped rather than waited on, since
			// the database is about to close.
			for {
				select {
				case u := <-am.lastUsedCh:
					am.applyLastUsed(u)
				default:
					return
				}
			}
		}
	}
}

// applyLastUsed performs the UPDATE for a single queued record.
func (am *AuthManager) applyLastUsed(u lastUsedUpdate) {
	if _, err := am.db.Exec(
		"UPDATE api_tokens SET last_used_at = ? WHERE id = ?", u.at, u.tokenID,
	); err != nil {
		am.logger.Error().
			Err(err).
			Int64("token_id", u.tokenID).
			Msg("Failed to update last_used_at")
	}
}

// cleanupExpiredCache removes expired entries from cache
func (am *AuthManager) cleanupExpiredCache() {
	now := time.Now()
	var expiredCount int

	am.cacheMu.Lock()
	for key, entry := range am.cache {
		if now.After(entry.expiresAt) {
			delete(am.cache, key)
			expiredCount++
		}
	}
	am.cacheMu.Unlock()

	if expiredCount > 0 {
		am.logger.Debug().Int("expired_count", expiredCount).Msg("Cleaned up expired cache entries")
	}
}

// pbkdf2Prefix marks a token hash produced by hashToken (PBKDF2-HMAC-SHA256).
// Format: $pbkdf2-sha256$<iter>$<saltB64>$<hashB64> (base64 std, no padding
// concerns since we encode/decode with the same codec).
const pbkdf2Prefix = "$pbkdf2-sha256$"

// pbkdf2Iterations is the PBKDF2 work factor. API tokens are 256-bit random
// values (see generateToken), so this is defense-in-depth rather than the sole
// barrier against guessing; 600k matches current OWASP guidance for
// PBKDF2-HMAC-SHA256 and keeps verify latency acceptable for the auth cache
// miss path.
const pbkdf2Iterations = 600_000

// pbkdf2MaxIterations bounds the iteration count accepted at verify time. A
// value above this can only come from a corrupted or hostile hash (verifying
// it would be a CPU-DoS vector — e.g. a rogue cluster node proposing a
// TokenEntry with a huge iter). The ceiling is well above pbkdf2Iterations so
// raising the minting cost later still verifies.
const pbkdf2MaxIterations = 10_000_000

// pbkdf2KeyLen is the derived-key length in bytes (256-bit).
const pbkdf2KeyLen = 32

// pbkdf2SaltLen is the per-token random salt length in bytes.
const pbkdf2SaltLen = 16

// pbkdf2MaxEncodedLen bounds the total length of a $pbkdf2-sha256$ encoded hash
// accepted at verify time. A well-formed hash is ~80 bytes; 128 is generous
// headroom. This is a cheap O(1) guard applied before any Atoi/base64 decode so
// an oversized hostile hash cannot force large allocations or scans.
const pbkdf2MaxEncodedLen = 128

// hashToken generates a PBKDF2-HMAC-SHA256 hash of the token for storage.
//
// PBKDF2 is a FIPS 140-3-approved KDF (SP 800-132) implemented in the stdlib
// crypto/pbkdf2 (Go 1.24+), which is inside the FIPS module boundary. Arc
// previously used bcrypt (golang.org/x/crypto/bcrypt), which is NOT
// FIPS-approved and sits OUTSIDE the module boundary — and crucially is NOT
// rejected by GODEBUG=fips140=only because it is not stdlib crypto. New tokens
// are therefore always PBKDF2 in BOTH build variants; verifyTokenHash handles
// verifying any pre-existing bcrypt/sha256 hashes (see verifyLegacyTokenHash,
// which fails closed in the fips build).
func (am *AuthManager) hashToken(token string) (string, error) {
	salt := make([]byte, pbkdf2SaltLen)
	if _, err := rand.Read(salt); err != nil {
		return "", fmt.Errorf("generate token salt: %w", err)
	}
	dk, err := pbkdf2.Key(sha256.New, token, salt, pbkdf2Iterations, pbkdf2KeyLen)
	if err != nil {
		return "", fmt.Errorf("derive token hash: %w", err)
	}
	return fmt.Sprintf("%s%d$%s$%s",
		pbkdf2Prefix,
		pbkdf2Iterations,
		base64.RawStdEncoding.EncodeToString(salt),
		base64.RawStdEncoding.EncodeToString(dk),
	), nil
}

// verifyTokenHash checks if a token matches a stored hash.
//
// PBKDF2 hashes (the format hashToken now emits) verify in both build
// variants. Legacy bcrypt ($2…) and sha256 hashes are delegated to
// verifyLegacyTokenHash, which is build-tag-specific: the default build
// verifies them as before (backward compatibility); the fips build fails
// closed and logs a "rotate this token" warning, because verifying a legacy
// hash would call a non-FIPS-approved algorithm (bcrypt) or a bare unsalted
// SHA-256.
func (am *AuthManager) verifyTokenHash(token, hash string) bool {
	if strings.HasPrefix(hash, pbkdf2Prefix) {
		return verifyPBKDF2TokenHash(token, hash)
	}
	return am.verifyLegacyTokenHash(token, hash)
}

// verifyPBKDF2TokenHash parses and verifies a $pbkdf2-sha256$ encoded hash in
// constant time. A malformed encoding returns false (fail closed).
func verifyPBKDF2TokenHash(token, hash string) bool {
	// Cheap length guard FIRST, before any Atoi/base64 decode. A well-formed
	// hash is ~80 bytes (10-digit iter + 24-char b64 salt + 48-char b64 key +
	// separators). Rejecting oversized input up front prevents an attacker-
	// supplied hash (e.g. a rogue cluster-proposed TokenEntry persisted to
	// SQLite) from forcing a multi-megabyte base64 decode or Atoi scan on every
	// matching auth attempt — the allocation/CPU happens BEFORE the semantic
	// length checks below would reject it.
	if len(hash) > pbkdf2MaxEncodedLen {
		return false
	}
	rest := strings.TrimPrefix(hash, pbkdf2Prefix)
	parts := strings.Split(rest, "$")
	if len(parts) != 3 {
		return false
	}
	// Bound the iteration count. hashToken always writes pbkdf2Iterations, so a
	// value far above that can only come from a corrupted or hostile hash
	// (e.g. a rogue cluster node proposing a TokenEntry with a huge iter).
	// Verifying it would burn CPU — cap it to bound the work. The ceiling is
	// generous (well above pbkdf2Iterations) so a future increase to the
	// minting cost still verifies.
	iter, err := strconv.Atoi(parts[0])
	if err != nil || iter <= 0 || iter > pbkdf2MaxIterations {
		return false
	}
	// Pin salt and key lengths to what hashToken emits. This rejects malformed
	// hashes early and prevents a hostile hash from forcing oversized
	// allocations / derivations.
	salt, err := base64.RawStdEncoding.DecodeString(parts[1])
	if err != nil || len(salt) != pbkdf2SaltLen {
		return false
	}
	want, err := base64.RawStdEncoding.DecodeString(parts[2])
	if err != nil || len(want) != pbkdf2KeyLen {
		return false
	}
	got, err := pbkdf2.Key(sha256.New, token, salt, iter, len(want))
	if err != nil {
		return false
	}
	return subtle.ConstantTimeCompare(got, want) == 1
}

// cacheKey generates a cache key for in-memory token lookup.
// This is NOT password storage - it's a fast cache index for O(1) lookups.
// The actual token is stored securely with bcrypt in the database.
// #nosec G401 -- Not password hashing, just cache key derivation for lookups
func cacheKey(token string) string {
	h := sha256.Sum256([]byte(token))
	return hex.EncodeToString(h[:])
}

// tokenPrefix generates a prefix for fast database token lookup.
// This enables O(1) database lookup via index instead of O(n) full table scan.
// The actual token is stored securely with bcrypt - this is just a lookup index.
// #nosec G401 -- Not password hashing, just lookup index derivation
func tokenPrefix(token string) string {
	h := sha256.Sum256([]byte(token))
	return hex.EncodeToString(h[:])[:16]
}

// generateToken creates a secure random token
func generateToken() (string, error) {
	bytes := make([]byte, 32)
	if _, err := rand.Read(bytes); err != nil {
		return "", err
	}
	return base64.URLEncoding.EncodeToString(bytes), nil
}

// insertToken inserts a pre-hashed token into the database.
// It is the shared implementation used by CreateToken and CreateTokenWithValue.
// The permissions argument MUST already be resolved (via storePermissions) by
// the caller — insertToken persists it verbatim and does not re-default, so the
// sentinel is never double-resolved.
func (am *AuthManager) insertToken(hash, prefix, name, description, permissions string, expiresAt *time.Time) error {

	// .UTC(): go-sqlite3 text-encodes a time.Time using the value's own
	// location, so without this a caller in a non-UTC zone stores
	// "2026-09-10 15:32:45.958903-06:00" while the same instant from a UTC
	// caller stores "2026-09-10 21:32:45.958903+00:00". Go parses either back
	// to the correct instant, but the varying offset means two rows holding
	// the same moment sort differently as text — so a future
	// `WHERE expires_at > ?` would silently disagree with itself depending on
	// which node wrote the row. Normalizing on write removes that variance,
	// matching the cluster apply path (ApplyCreateToken, #459/#460) and the
	// "Arc-stamped timestamps are UTC" rule from #546.
	//
	// This does NOT make the column string-comparable with created_at, which
	// SQLite's CURRENT_TIMESTAMP writes without an offset or fractional
	// seconds ("2026-09-10 21:32:45"). expires_at must keep being compared as
	// a parsed instant (see VerifyToken), never as text.
	var expiresAtVal interface{}
	if expiresAt != nil {
		expiresAtVal = expiresAt.UTC()
	}

	// ON CONFLICT DO NOTHING turns a taken name into "0 rows inserted"
	// instead of a driver error whose text would have to be matched. It is
	// untargeted on purpose: it names no constraint, so it cannot fail with
	// "ON CONFLICT clause does not match" on a table created by an older
	// release. api_tokens has two uniqueness constraints, the AUTOINCREMENT
	// id this INSERT does not set and name, so 0 rows means the name is
	// taken. #1625.
	result, err := am.db.Exec(`
		INSERT INTO api_tokens (name, token_hash, token_prefix, description, permissions, expires_at)
		VALUES (?, ?, ?, ?, ?, ?)
		ON CONFLICT DO NOTHING
	`, name, hash, prefix, description, permissions, expiresAtVal)
	if err != nil {
		return fmt.Errorf("failed to create token: %w", err)
	}
	inserted, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("failed to create token: %w", err)
	}
	if inserted == 0 {
		return errTokenNameExists(name)
	}

	return nil
}

// CreateToken creates a new API token.
//
// In cluster mode, this proposes a CreateToken command through Raft and
// waits up to proposeTimeout for the apply to land. The context bounds
// that wait so a client disconnect or higher-level timeout cancels the
// proposal cleanly. In OSS / standalone mode the context is currently
// unused (the SQLite write is a single statement) but the signature is
// kept consistent across both paths for callers (Gemini #451 round-3
// review).
func (am *AuthManager) CreateToken(ctx context.Context, name, description, permissions string, expiresAt *time.Time) (string, error) {
	if err := am.refuseReservedName(name); err != nil {
		return "", err // #2028
	}
	token, err := generateToken()
	if err != nil {
		return "", fmt.Errorf("failed to generate token: %w", err)
	}

	hash, err := am.hashToken(token)
	if err != nil {
		return "", fmt.Errorf("failed to hash token: %w", err)
	}
	prefix := tokenPrefix(token)

	// Resolve permissions to the exact stored value once, here, so both the
	// cluster-propose path and the direct-SQLite insertToken path persist the
	// same string (insertToken does NOT re-resolve). "" => read,write default;
	// PermissionsNone => "" (deliberate RBAC-only).
	permissions = storePermissions(permissions)

	// Cluster mode: propose via Raft, which runs ApplyCreateToken on every
	// node (including this one) and writes to local SQLite via the apply
	// callback. The plaintext token value never lands in the Raft log —
	// only the bcrypt hash and prefix. Returned to the caller out of band.
	if p := am.getProposer(); p != nil {
		// A name a row the cluster does not manage holds here: the token
		// would commit and never be usable on this node (#1987).
		if err := am.localNameRefusal(p, name, 0); err != nil {
			return "", err
		}
		var expiresAtNano int64
		if expiresAt != nil {
			expiresAtNano = expiresAt.UnixNano()
		}
		// Use clusterTokenEntryWire mirroring fsm.go's TokenEntry. The
		// proposer wraps this payload struct in a raft.Command envelope.
		payload := struct {
			Token clusterTokenEntryWire `json:"token"`
		}{
			Token: clusterTokenEntryWire{
				Name:              name,
				Description:       description,
				Permissions:       permissions,
				TokenHash:         hash,
				TokenPrefix:       prefix,
				CreatedAtUnixNano: time.Now().UnixNano(),
				ExpiresAtUnixNano: expiresAtNano,
				Enabled:           true,
			},
		}
		if err := am.proposeCommand(ctx, ProposalCommandCreateToken, payload); err != nil {
			// The FSM refuses a duplicate name; the cluster proposer tags
			// that refusal ErrNameConflict. Report it as the standalone path
			// does.
			if errors.Is(err, ErrNameConflict) {
				if nerr := nodeLocalNameRefusal(p, name); nerr != nil {
					return "", nerr // a node-local token on some node (#1992)
				}
				return "", errTokenNameExists(name)
			}
			return "", fmt.Errorf("create token: %w", err)
		}
		if err := am.confirmMaterialised(ctx, p, name, hash, true); err != nil {
			return "", err
		}
		am.logger.Info().
			Str("name", name).
			Str("permissions", permissions).
			Msg("Created API token via Raft")
		return token, nil
	}

	// Standalone / OSS: direct SQLite write, unchanged from pre-Phase-A
	// behaviour. ctx is accepted for signature consistency but unused on
	// this path — a single SQLite INSERT can't observe cancellation
	// without re-plumbing the entire database/sql layer.
	_ = ctx
	if err := am.insertToken(hash, prefix, name, description, permissions, expiresAt); err != nil {
		return "", err
	}

	am.logger.Info().
		Str("name", name).
		Str("permissions", permissions).
		Msg("Created API token")

	return token, nil
}

// VerifyToken verifies a token and returns token info if valid
func (am *AuthManager) VerifyToken(token string) *TokenInfo {
	if token == "" {
		return nil
	}

	key := cacheKey(token)
	now := time.Now()

	// Check cache first
	am.cacheMu.RLock()
	entry, cached := am.cache[key]
	am.cacheMu.RUnlock()

	if cached && now.Before(entry.expiresAt) {
		if entry.info.ExpiresAt != nil && now.After(*entry.info.ExpiresAt) {
			// The token expired while this entry was still within its cache
			// TTL. The cache deadline alone does not imply the credential is
			// still valid, so evict and fall through to the database path,
			// which owns the "token has expired" decision and its log line.
			//
			// The pointer comparison keeps this safe against a concurrent
			// refill: the map holds cacheEntry by value and every insert below
			// allocates a fresh *TokenInfo, so a newer entry for the same key
			// is never mistaken for the one just read.
			am.cacheMu.Lock()
			if cur, still := am.cache[key]; still && cur.info == entry.info {
				delete(am.cache, key)
			}
			am.cacheMu.Unlock()
		} else {
			am.cacheHits.Add(1)
			metrics.Get().IncAuthCacheHit()
			return entry.info
		}
	}

	return am.verifyMiss(token, key, now)
}

// verifyMiss is VerifyToken after a cache miss: one lookup per token at a
// time (#2104). Requests that miss while a lookup of the same token is under
// way wait for it and share its result, and only the lookup counts as a
// miss. Do, never DoChan: a panic in the lookup then re-panics in each
// waiting request, where the server's recover handles it as before.
func (am *AuthManager) verifyMiss(token, key string, now time.Time) *TokenInfo {
	gen := am.cacheGen.Load()
	led := false
	v, _, _ := am.verifyFlight.Do(key+"#"+strconv.FormatUint(gen, 10), func() (any, error) {
		led = true
		// A lookup that finished between this request's cache read and
		// its Do has already cached the token: no second PBKDF2.
		am.cacheMu.RLock()
		entry, cached := am.cache[key]
		am.cacheMu.RUnlock()
		if cached && now.Before(entry.expiresAt) && (entry.info.ExpiresAt == nil || !now.After(*entry.info.ExpiresAt)) {
			am.cacheHits.Add(1)
			metrics.Get().IncAuthCacheHit()
			return entry.info, nil
		}
		am.cacheMisses.Add(1)
		metrics.Get().IncAuthCacheMiss()
		return am.lookupToken(token, key, gen, now), nil
	})
	if !led {
		am.cacheCoalesced.Add(1)
		metrics.Get().IncAuthCacheCoalesced()
	}
	info, _ := v.(*TokenInfo)
	// The lookup checked expiry against its leader's clock; a request that
	// joined it later checks its own, so a token that expired while the
	// lookup ran is not accepted for it.
	if info != nil && info.ExpiresAt != nil && time.Now().After(*info.ExpiresAt) {
		return nil
	}
	return info
}

// tokenCandidate is one api_tokens row a presented token may match.
type tokenCandidate struct {
	id          int64
	name        string
	tokenHash   string
	description sql.NullString
	permissions sql.NullString
	createdAt   time.Time
	lastUsedAt  sql.NullTime
	expiresAt   sql.NullTime
	enabled     bool
}

// lookupToken is VerifyToken's database path. The candidate rows are read in
// full and the rows closed BEFORE any hash is verified: the auth database
// has one connection (SetMaxOpenConns(1)), and a PBKDF2 verification held it
// for its whole run, so lookups of different tokens, and every other user of
// the database, queued behind each one (#2104; disableOtherHolders reads its
// rows the same way). The result is cached only if no InvalidateCache ran
// since gen was read: with the connection released, a revoke can now commit
// and clear the cache while the hash is being verified. Unlike
// disableOtherHolders, a row that fails to scan, or a read error, drops
// only the candidates it affects: every candidate kept is a real enabled
// row, so a read error can reject a valid token but never accept one.
func (am *AuthManager) lookupToken(token, key string, gen uint64, now time.Time) *TokenInfo {
	// Generate prefix for optimized lookup
	prefix := tokenPrefix(token)

	// Query database using token_prefix index for O(1) lookup
	// Fallback to full scan for legacy tokens (prefix = '__legacy__')
	rows, err := am.db.Query(`
		SELECT id, name, token_hash, description, permissions, created_at, last_used_at, expires_at, enabled
		FROM api_tokens
		WHERE enabled = 1 AND (token_prefix = ? OR token_prefix = '__legacy__')
	`, prefix)
	if err != nil {
		am.logger.Error().Err(err).Msg("Failed to query tokens")
		return nil
	}
	var cands []tokenCandidate
	for rows.Next() {
		var c tokenCandidate
		if err := rows.Scan(&c.id, &c.name, &c.tokenHash, &c.description, &c.permissions, &c.createdAt, &c.lastUsedAt, &c.expiresAt, &c.enabled); err != nil {
			am.logger.Error().Err(err).Msg("Failed to scan token row")
			continue
		}
		cands = append(cands, c)
	}
	if err := rows.Err(); err != nil {
		am.logger.Error().Err(err).Msg("Failed to read tokens")
	}
	rows.Close()

	verify := am.verifyTokenHash
	if am.verifyHashFn != nil {
		verify = am.verifyHashFn
	}

	// Find matching token by verifying hash
	// With prefix index, this typically checks only 1-2 tokens instead of all
	for _, c := range cands {
		var ok bool
		if strings.HasPrefix(c.tokenHash, pbkdf2Prefix) {
			ok = verify(token, c.tokenHash)
		} else {
			am.legacyVerifyMu.Lock()
			ok = verify(token, c.tokenHash)
			am.legacyVerifyMu.Unlock()
		}
		if !ok {
			continue
		}

		// Check expiration
		if c.expiresAt.Valid && now.After(c.expiresAt.Time) {
			am.logger.Warn().Str("name", c.name).Msg("Token has expired")
			return nil
		}

		// Hand the last_used_at update to the single writer goroutine. Never
		// blocks the authentication path: if the queue is full the update is
		// dropped (see lastUsedBufferSize).
		am.recordLastUsed(c.id, now)

		// Build token info
		info := &TokenInfo{
			ID:          c.id,
			Name:        c.name,
			Description: c.description.String,
			Permissions: []string{}, // empty by default for RBAC-only tokens
			CreatedAt:   c.createdAt,
			Enabled:     c.enabled,
			Fingerprint: tokenFingerprint(c.tokenHash),
		}
		if c.permissions.Valid && c.permissions.String != "" {
			info.Permissions = strings.Split(c.permissions.String, ",")
		}
		if c.lastUsedAt.Valid {
			info.LastUsedAt = &c.lastUsedAt.Time
		}
		if c.expiresAt.Valid {
			info.ExpiresAt = &c.expiresAt.Time
		}

		// Add to cache, unless the cache was invalidated since the rows
		// were read: the row may have been revoked, rotated or deleted
		// meanwhile. This request still gets the result it read, as it would
		// had it finished a moment earlier; the next one reads again.
		am.cacheMu.Lock()
		if am.cacheGen.Load() != gen {
			am.cacheMu.Unlock()
			return info
		}
		// Evict oldest if cache is full
		if len(am.cache) >= am.maxCacheSize {
			var oldestKey string
			var oldestTime time.Time
			for k, v := range am.cache {
				if oldestKey == "" || v.expiresAt.Before(oldestTime) {
					oldestKey = k
					oldestTime = v.expiresAt
				}
			}
			if oldestKey != "" {
				delete(am.cache, oldestKey)
				am.cacheEvictions.Add(1)
			}
		}
		// Cap the cache deadline at the token's own expiry. Defense in depth:
		// the read path already rejects an entry whose token has expired, and
		// this additionally keeps cleanupExpiredCache and the size-eviction
		// scan above (both of which order by the cache deadline) from holding
		// or preferring entries that can no longer authorize anything. The
		// expiry is always in the future here — the database path above
		// rejects an already-expired token before reaching this point.
		deadline := now.Add(am.cacheTTL)
		if info.ExpiresAt != nil && info.ExpiresAt.Before(deadline) {
			deadline = *info.ExpiresAt
		}
		am.cache[key] = cacheEntry{
			info:      info,
			expiresAt: deadline,
		}
		am.cacheMu.Unlock()

		return info
	}

	am.logger.Debug().Msg("Authentication failed: invalid token")
	return nil
}

// HasPermission checks if a token has a specific permission
func (am *AuthManager) HasPermission(info *TokenInfo, permission string) bool {
	if info == nil {
		return false
	}
	for _, p := range info.Permissions {
		if p == "admin" || p == permission {
			return true
		}
	}
	return false
}

// ListTokens returns all tokens (without revealing hashes)
func (am *AuthManager) ListTokens() ([]TokenInfo, error) {
	rows, err := am.db.Query(`
		SELECT id, name, description, permissions, created_at, last_used_at, expires_at, enabled, raft_materialised, token_hash
		FROM api_tokens
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	labeler := am.newTokenLabeler()

	var tokens []TokenInfo
	for rows.Next() {
		var (
			id          int64
			name        string
			description sql.NullString
			permissions sql.NullString
			createdAt   time.Time
			lastUsedAt  sql.NullTime
			expiresAt   sql.NullTime
			enabled     bool
			marked      sql.NullInt64
			hash        string
		)

		if err := rows.Scan(&id, &name, &description, &permissions, &createdAt, &lastUsedAt, &expiresAt, &enabled, &marked, &hash); err != nil {
			return nil, err
		}

		info := TokenInfo{
			ID:          id,
			Name:        name,
			Description: description.String,
			Permissions: []string{}, // empty by default for RBAC-only tokens
			CreatedAt:   createdAt,
			Enabled:     enabled,
		}
		labeler.label(&info, &tokenWriteRow{id: id, name: name, hash: hash, createdAt: createdAt, enabled: enabled, marked: marked.Int64 == 1})
		info.Platform = am.IsPlatformToken(id)
		if permissions.Valid && permissions.String != "" {
			info.Permissions = strings.Split(permissions.String, ",")
		}
		if lastUsedAt.Valid {
			info.LastUsedAt = &lastUsedAt.Time
		}
		if expiresAt.Valid {
			info.ExpiresAt = &expiresAt.Time
		}

		tokens = append(tokens, info)
	}

	return tokens, nil
}

// TokenForForward returns the token a peer asserted for a request it
// forwarded here (#1305), or nil when this node has no token with that ID and
// fingerprint (not replicated yet, or a different token kept at that ID),
// or it is disabled or expired: the checks VerifyToken applies to a presented
// token, which a forwarded request no longer carries. Cached by ID like
// VerifyToken's cache, cleared by the same InvalidateCache.
func (am *AuthManager) TokenForForward(id int64, fingerprint string) *TokenInfo {
	now := time.Now()
	am.cacheMu.RLock()
	entry, ok := am.idCache[id]
	am.cacheMu.RUnlock()
	info := entry.info
	if !ok || now.After(entry.expiresAt) {
		gen := am.cacheGen.Load()
		var err error
		info, err = am.GetTokenByID(id)
		if err != nil || info == nil {
			return nil
		}
		if am.forwardReadHook != nil {
			am.forwardReadHook()
		}
		// GetTokenByID releases the connection before this insert, so a
		// revoke can commit and InvalidateCache run in between; the row read
		// before it is not cached then (#2104).
		am.cacheMu.Lock()
		if am.cacheGen.Load() == gen {
			if len(am.idCache) >= am.maxCacheSize {
				am.idCache = make(map[int64]cacheEntry)
			}
			am.idCache[id] = cacheEntry{info: info, expiresAt: now.Add(am.cacheTTL)}
		}
		am.cacheMu.Unlock()
	}
	if !info.Enabled || subtle.ConstantTimeCompare([]byte(info.Fingerprint), []byte(fingerprint)) != 1 {
		return nil
	}
	if info.ExpiresAt != nil && now.After(*info.ExpiresAt) {
		return nil
	}
	return info
}

// GetTokenByID returns token info by ID
func (am *AuthManager) GetTokenByID(id int64) (*TokenInfo, error) {
	var (
		name        string
		description sql.NullString
		permissions sql.NullString
		createdAt   time.Time
		lastUsedAt  sql.NullTime
		expiresAt   sql.NullTime
		enabled     bool
		tokenHash   string
	)

	err := am.db.QueryRow(`
		SELECT name, description, permissions, created_at, last_used_at, expires_at, enabled, token_hash
		FROM api_tokens WHERE id = ?
	`, id).Scan(&name, &description, &permissions, &createdAt, &lastUsedAt, &expiresAt, &enabled, &tokenHash)

	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}

	info := &TokenInfo{
		ID:          id,
		Name:        name,
		Description: description.String,
		Permissions: []string{}, // empty by default for RBAC-only tokens
		CreatedAt:   createdAt,
		Enabled:     enabled,
		Fingerprint: tokenFingerprint(tokenHash),
		Platform:    am.IsPlatformToken(id),
	}
	if permissions.Valid && permissions.String != "" {
		info.Permissions = strings.Split(permissions.String, ",")
	}
	if lastUsedAt.Valid {
		info.LastUsedAt = &lastUsedAt.Time
	}
	if expiresAt.Valid {
		info.ExpiresAt = &expiresAt.Time
	}

	return info, nil
}

// errTokenNotFound is the error every token write returns for an ID with no
// token. Tagged ErrNotFound so the HTTP handlers map it with errors.Is; the
// message is the one the API has always reported.
func errTokenNotFound() error {
	return tagError(ErrNotFound, errors.New("token not found"))
}

// errTokenNameExists is the error a token create or rename returns for a name
// another token holds, on both the SQLite path (a write that changed no row
// because of the name) and the cluster path (the FSM's refusal, which the
// cluster proposer tags ErrNameConflict). Tagged ErrNameConflict: a duplicate
// name is a client error, not a server fault. The message is the one the API
// has always reported, and ForceAddRecoveryToken matches "already exists" in
// it.
func errTokenNameExists(name string) error {
	return tagError(ErrNameConflict, fmt.Errorf("token with name '%s' already exists", name))
}

// ErrTokenRevoked tags a rotate of a revoked token. Revocation is permanent:
// no route re-enables a token, so a rotated secret could never authenticate.
// The rotate handler maps it to 409. #1625. (The one re-enable is at start,
// not through a route: ApplyPlatformToken restores the arc-platform row, with
// the configured value, and the API cannot rotate that row. #2028.)
var ErrTokenRevoked = errors.New("token is revoked")

// errTokenRevoked is the error RotateToken returns for a revoked token.
func errTokenRevoked() error {
	return tagError(ErrTokenRevoked, errors.New("token is revoked and cannot be rotated"))
}

// requireLocalToken returns the local SQLite copy of the token with this ID,
// or errTokenNotFound when it holds none.
//
// The standalone RotateToken calls it before it generates a value, and the
// standalone UpdateToken and RotateToken after a write that changed no row,
// to tell "not found" from a name conflict or a revoked token. The cluster
// write paths make the same check through classifyTokenWrite (#1630), which
// also decides whether the cluster manages the row. The FSM treats an update,
// revoke, rotate or delete of an unknown ID as an idempotent no-op so that log
// replay after a delete stays clean, so the proposal itself cannot report it:
// without this check each of those routes answered 200 for an ID that never
// existed. The same pre-check, and the same short window on a follower that has
// not yet applied a token created elsewhere, as RBACManager.DeleteOrganization.
func (am *AuthManager) requireLocalToken(id int64) (*TokenInfo, error) {
	info, err := am.GetTokenByID(id)
	if err != nil {
		return nil, fmt.Errorf("failed to look up token: %w", err)
	}
	if info == nil {
		return nil, errTokenNotFound()
	}
	return info, nil
}

// UpdateToken updates token metadata. It is UpdateTokenScoped without a
// ?node= value: on a cluster node, a token the cluster does not manage is
// refused with a TokenScopeError (#1630).
func (am *AuthManager) UpdateToken(ctx context.Context, id int64, name, description, permissions *string, expiresAt *time.Time) error {
	_, err := am.UpdateTokenScoped(ctx, id, name, description, permissions, expiresAt, TokenWriteOptions{})
	return err
}

// UpdateTokenScoped updates token metadata.
//
// The context bounds the cluster-mode Raft proposal wait. In OSS mode
// it's currently unused (single SQLite UPDATE statement). Gemini #451
// round-3 review. On a cluster node a token the cluster does not manage is
// updated in this node's SQLite only, when opts names this node (#1630).
func (am *AuthManager) UpdateTokenScoped(ctx context.Context, id int64, name, description, permissions *string, expiresAt *time.Time, opts TokenWriteOptions) (TokenWriteResult, error) {
	// #2028: the platform token takes no change at all, an empty one
	// included; no other token may take its name.
	if err := am.RefuseProtectedTokenWrite(id, "changed"); err != nil {
		return TokenWriteResult{}, err
	}
	if name != nil {
		if err := am.refuseReservedName(*name); err != nil {
			return TokenWriteResult{}, err
		}
	}
	// Cluster mode: propose via Raft with a ChangedFields list so the FSM
	// applier knows which fields are "leave alone" vs "set to empty".
	if p := am.getProposer(); p != nil {
		t, err := am.resolveTokenWrite(p, id, opts)
		if err != nil {
			return TokenWriteResult{}, err
		}
		switch t.class {
		case classNodeLocal:
			return am.updateNodeLocalToken(p, t, name, description, permissions, expiresAt)
		case classNotInClusterState, classHistoryMismatch:
			return TokenWriteResult{}, t.localOnlyRefusal()
		}
		var changed []string
		payload := struct {
			ID                int64    `json:"id"`
			Name              string   `json:"name,omitempty"`
			Description       string   `json:"description,omitempty"`
			Permissions       string   `json:"permissions,omitempty"`
			ExpiresAtUnixNano int64    `json:"expires_at_unix_nano,omitempty"`
			ChangedFields     []string `json:"changed_fields"`
		}{ID: id}
		if name != nil {
			payload.Name = *name
			changed = append(changed, "name")
		}
		if description != nil {
			payload.Description = *description
			changed = append(changed, "description")
		}
		if permissions != nil {
			payload.Permissions = *permissions
			changed = append(changed, "permissions")
		}
		if expiresAt != nil {
			payload.ExpiresAtUnixNano = expiresAt.UnixNano()
			changed = append(changed, "expires_at")
		}
		if len(changed) == 0 {
			return t.result(), nil
		}
		if name != nil && *name != t.row.name {
			if err := am.localNameRefusal(p, *name, id); err != nil {
				return TokenWriteResult{}, err
			}
		}
		payload.ChangedFields = changed
		if err := am.proposeCommand(ctx, ProposalCommandUpdateToken, payload); err != nil {
			if name != nil && errors.Is(err, ErrNameConflict) {
				if nerr := nodeLocalNameRefusal(p, *name); nerr != nil {
					return TokenWriteResult{}, nerr // #1992
				}
				return TokenWriteResult{}, errTokenNameExists(*name)
			}
			return TokenWriteResult{}, fmt.Errorf("update token: %w", err)
		}
		return t.result(), nil
	}
	_ = ctx

	// Standalone / OSS: direct SQLite.
	query, args := tokenUpdateSQL(id, name, description, permissions, expiresAt)
	if query == "" {
		// Nothing to write, but an unknown ID is still not found.
		_, err := am.requireLocalToken(id)
		return TokenWriteResult{}, err
	}

	result, err := am.db.Exec(query, args...)
	if err != nil {
		return TokenWriteResult{}, err
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return TokenWriteResult{}, err
	}
	if rowsAffected == 0 {
		if name == nil {
			return TokenWriteResult{}, errTokenNotFound()
		}
		// A rename that changed no row: the ID is unknown or the name is
		// taken.
		if _, err := am.requireLocalToken(id); err != nil {
			return TokenWriteResult{}, err
		}
		return TokenWriteResult{}, errTokenNameExists(*name)
	}

	am.InvalidateCache()
	am.tokenRowChanged(id)
	return TokenWriteResult{}, nil
}

// tokenUpdateSQL builds the SQLite UPDATE of a token's metadata, or "" when
// no field is set. A rename to a name another token holds changes no row,
// instead of failing with a driver error whose text would have to be
// matched; one statement, so SQLite's single writer leaves no window between
// the check and the write (#1625). extraWhere is ANDed into the row match.
func tokenUpdateSQL(id int64, name, description, permissions *string, expiresAt *time.Time, extraWhere ...string) (string, []interface{}) {
	var updates []string
	var args []interface{}

	if name != nil {
		updates = append(updates, "name = ?")
		args = append(args, *name)
	}
	if description != nil {
		updates = append(updates, "description = ?")
		args = append(args, *description)
	}
	if permissions != nil {
		updates = append(updates, "permissions = ?")
		args = append(args, *permissions)
	}
	if expiresAt != nil {
		updates = append(updates, "expires_at = ?")
		// .UTC() for the same reason as insertToken: keep one timezone
		// domain in the column.
		args = append(args, expiresAt.UTC())
	}
	if len(updates) == 0 {
		return "", nil
	}

	args = append(args, id)
	query := fmt.Sprintf("UPDATE api_tokens SET %s WHERE id = ?", strings.Join(updates, ", "))
	for _, w := range extraWhere {
		query += " AND " + w
	}
	if name != nil {
		query += " AND NOT EXISTS (SELECT 1 FROM api_tokens WHERE name = ? AND id <> ?)"
		args = append(args, *name, id)
	}
	return query, args
}

// updateNodeLocalToken is UpdateTokenScoped for a token the cluster does not
// manage: this node's row only, and only while it is still unmarked. A rename
// to a name a cluster token holds is refused: the cluster token's row could
// then never be written on this node (its insert would fail UNIQUE(name)).
func (am *AuthManager) updateNodeLocalToken(p RaftProposer, t *tokenWriteTarget, name, description, permissions *string, expiresAt *time.Time) (TokenWriteResult, error) {
	if name != nil && *name != t.row.name {
		if view, ok := p.(ClusterTokenView); ok {
			if _, held := view.ClusterTokenIDByName(*name); held {
				return TokenWriteResult{}, &TokenScopeError{Code: TokenCodeNameHeldByCluster, TokenID: t.row.id, NodeID: t.nodeID,
					Message: fmt.Sprintf("token with name '%s' already exists in the cluster; a token the cluster does not manage cannot take its name", *name)}
			}
		}
	}
	query, args := tokenUpdateSQL(t.row.id, name, description, permissions, expiresAt, "raft_materialised = 0")
	if query == "" {
		return t.result(), nil
	}
	res, err := am.db.Exec(query, args...)
	if err != nil {
		return TokenWriteResult{}, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return TokenWriteResult{}, err
	}
	if n == 0 {
		row, err := am.getTokenRowForWrite(t.row.id)
		if err != nil {
			return TokenWriteResult{}, err
		}
		switch {
		case row == nil:
			return TokenWriteResult{}, errTokenNotFound()
		case row.marked || name == nil:
			return TokenWriteResult{}, errTokenChanged(t.row.id, t.nodeID)
		}
		return TokenWriteResult{}, errTokenNameExists(*name)
	}
	am.InvalidateCache()
	am.tokenRowChanged(t.row.id)
	am.logLocalWrite(t, "update")
	if name != nil && *name != t.row.name {
		am.reconcileFreed(t.row.name, 0)  // #1987: the ID stays this row's
		am.NotifyNodeLocalTokensChanged() // #1992
	}
	return t.result(), nil
}

// DeleteToken deletes a token by ID. It is DeleteTokenScoped without a
// ?node= value.
func (am *AuthManager) DeleteToken(ctx context.Context, id int64) error {
	_, err := am.DeleteTokenScoped(ctx, id, TokenWriteOptions{})
	return err
}

// DeleteTokenScoped deletes a token by ID. The context bounds the
// cluster-mode Raft proposal wait. Gemini #451 round-3 review. On a cluster
// node a token the cluster does not manage is deleted from this node's SQLite
// only, when opts names this node (#1630).
func (am *AuthManager) DeleteTokenScoped(ctx context.Context, id int64, opts TokenWriteOptions) (TokenWriteResult, error) {
	if err := am.RefuseProtectedTokenWrite(id, "deleted"); err != nil {
		return TokenWriteResult{}, err // #2028
	}
	if p := am.getProposer(); p != nil {
		t, err := am.resolveTokenWrite(p, id, opts)
		if err != nil {
			return TokenWriteResult{}, err
		}
		if t.class != classCluster {
			return am.localTokenWrite(t, "delete", "DELETE FROM api_tokens WHERE id = ? AND raft_materialised = ?")
		}
		payload := struct {
			ID int64 `json:"id"`
		}{ID: id}
		if err := am.proposeCommand(ctx, ProposalCommandDeleteToken, payload); err != nil {
			return TokenWriteResult{}, fmt.Errorf("delete token: %w", err)
		}
		am.logger.Info().Int64("token_id", id).Msg("Deleted API token via Raft")
		return t.result(), nil
	}
	_ = ctx

	result, err := am.db.Exec("DELETE FROM api_tokens WHERE id = ?", id)
	if err != nil {
		return TokenWriteResult{}, err
	}

	rowsAffected, _ := result.RowsAffected()
	if rowsAffected == 0 {
		return TokenWriteResult{}, errTokenNotFound()
	}

	am.InvalidateCache()
	am.tokenRowChanged(id)
	am.logger.Info().Int64("token_id", id).Msg("Deleted API token")
	return TokenWriteResult{}, nil
}

// RevokeToken disables a token. It is RevokeTokenScoped without a ?node=
// value.
func (am *AuthManager) RevokeToken(ctx context.Context, id int64) error {
	_, err := am.RevokeTokenScoped(ctx, id, TokenWriteOptions{})
	return err
}

// RevokeTokenScoped disables a token. The context bounds the cluster-mode
// Raft proposal wait. Gemini #451 round-3 review. On a cluster node a token
// the cluster does not manage is disabled in this node's SQLite only, when
// opts names this node (#1630): it then stops authenticating here on the next
// request, and keeps working on any other node that holds a copy.
func (am *AuthManager) RevokeTokenScoped(ctx context.Context, id int64, opts TokenWriteOptions) (TokenWriteResult, error) {
	if err := am.RefuseProtectedTokenWrite(id, "revoked"); err != nil {
		return TokenWriteResult{}, err // #2028
	}
	if p := am.getProposer(); p != nil {
		t, err := am.resolveTokenWrite(p, id, opts)
		if err != nil {
			return TokenWriteResult{}, err
		}
		if t.class == classHistoryMismatch {
			return TokenWriteResult{}, t.localOnlyRefusal()
		}
		if t.class != classCluster {
			return am.localTokenWrite(t, "revoke", "UPDATE api_tokens SET enabled = 0 WHERE id = ? AND raft_materialised = ?")
		}
		payload := struct {
			ID int64 `json:"id"`
		}{ID: id}
		if err := am.proposeCommand(ctx, ProposalCommandRevokeToken, payload); err != nil {
			return TokenWriteResult{}, fmt.Errorf("revoke token: %w", err)
		}
		am.logger.Info().Int64("token_id", id).Msg("Revoked API token via Raft")
		return t.result(), nil
	}
	_ = ctx

	result, err := am.db.Exec("UPDATE api_tokens SET enabled = 0 WHERE id = ?", id)
	if err != nil {
		return TokenWriteResult{}, err
	}

	rowsAffected, _ := result.RowsAffected()
	if rowsAffected == 0 {
		return TokenWriteResult{}, errTokenNotFound()
	}

	am.InvalidateCache()
	am.tokenRowChanged(id)
	am.logger.Info().Int64("token_id", id).Msg("Revoked API token")
	return TokenWriteResult{}, nil
}

// RotateToken generates a new token value while keeping metadata. It is
// RotateTokenScoped without a ?node= value.
func (am *AuthManager) RotateToken(ctx context.Context, id int64) (string, error) {
	token, _, err := am.RotateTokenScoped(ctx, id, TokenWriteOptions{})
	return token, err
}

// RotateTokenScoped generates a new token value while keeping metadata. The
// context bounds the cluster-mode Raft proposal wait. Gemini #451
// round-3 review. On a cluster node a token the cluster does not manage is
// rotated in this node's SQLite only, when opts names this node (#1630): the
// new value authenticates on this node only.
func (am *AuthManager) RotateTokenScoped(ctx context.Context, id int64, opts TokenWriteOptions) (string, TokenWriteResult, error) {
	// #2028: the host rotates the platform token by restarting with a new
	// auth.platform_token, never through the API.
	if err := am.RefuseProtectedTokenWrite(id, "rotated"); err != nil {
		return "", TokenWriteResult{}, err
	}
	// Checked before a value is generated, in both modes: an unknown or
	// revoked token is refused without the cost of a new secret. In cluster
	// mode the FSM drops a rotate of an unknown ID and applies a rotate of a
	// revoked one, and either way the caller would be handed a token that
	// authenticates nothing; the re-read after the proposal (below) covers a
	// revoke or delete that this check could not see yet. Standalone, the
	// UPDATE's own enabled = 1 is the atomic guard and this is the fast
	// path. #1625.
	p := am.getProposer()
	var t *tokenWriteTarget
	if p != nil {
		var err error
		t, err = am.resolveTokenWrite(p, id, opts)
		if err != nil {
			return "", TokenWriteResult{}, err
		}
		if t.class == classNotInClusterState || t.class == classHistoryMismatch {
			return "", TokenWriteResult{}, t.localOnlyRefusal()
		}
		if !t.row.enabled {
			return "", TokenWriteResult{}, errTokenRevoked()
		}
	} else {
		info, err := am.requireLocalToken(id)
		if err != nil {
			return "", TokenWriteResult{}, err
		}
		if !info.Enabled {
			return "", TokenWriteResult{}, errTokenRevoked()
		}
	}

	token, err := generateToken()
	if err != nil {
		return "", TokenWriteResult{}, fmt.Errorf("failed to generate token: %w", err)
	}

	hash, err := am.hashToken(token)
	if err != nil {
		return "", TokenWriteResult{}, fmt.Errorf("failed to hash token: %w", err)
	}

	// Generate new prefix for O(1) lookup optimization
	prefix := tokenPrefix(token)

	if t != nil && t.class == classNodeLocal {
		return am.rotateNodeLocalToken(t, token, hash, prefix)
	}

	// Cluster mode: propose via Raft. The plaintext token is returned to
	// the caller out of band — only hash + prefix go through the log.
	if t != nil {
		payload := struct {
			ID        int64  `json:"id"`
			NewHash   string `json:"new_hash"`
			NewPrefix string `json:"new_prefix"`
		}{ID: id, NewHash: hash, NewPrefix: prefix}
		if err := am.proposeCommand(ctx, ProposalCommandRotateToken, payload); err != nil {
			return "", TokenWriteResult{}, fmt.Errorf("rotate token: %w", err)
		}
		value, err := am.confirmClusterRotate(id, token)
		if err != nil {
			return "", TokenWriteResult{}, err
		}
		return value, t.result(), nil
	}
	_ = ctx

	if err := am.writeRotatedToken(id, hash, prefix); err != nil {
		return "", TokenWriteResult{}, err
	}

	am.InvalidateCache()
	am.tokenRowChanged(id)
	am.logger.Info().Int64("token_id", id).Msg("Rotated API token")
	return token, TokenWriteResult{}, nil
}

// rotateNodeLocalToken writes a node-local rotate: this node's row only,
// while it is still unmarked and enabled (the #1625 guard).
func (am *AuthManager) rotateNodeLocalToken(t *tokenWriteTarget, token, hash, prefix string) (string, TokenWriteResult, error) {
	res, err := am.db.Exec("UPDATE api_tokens SET token_hash = ?, token_prefix = ? WHERE id = ? AND enabled = 1 AND raft_materialised = 0", hash, prefix, t.row.id)
	if err != nil {
		return "", TokenWriteResult{}, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return "", TokenWriteResult{}, err
	}
	if n == 0 {
		row, err := am.getTokenRowForWrite(t.row.id)
		switch {
		case err != nil:
			return "", TokenWriteResult{}, err
		case row == nil:
			return "", TokenWriteResult{}, errTokenNotFound()
		case !row.marked && !row.enabled:
			return "", TokenWriteResult{}, errTokenRevoked()
		}
		return "", TokenWriteResult{}, errTokenChanged(t.row.id, t.nodeID)
	}
	am.InvalidateCache()
	am.tokenRowChanged(t.row.id)
	am.logLocalWrite(t, "rotate")
	return token, t.result(), nil
}

// writeRotatedToken is the standalone rotate's write. enabled = 1 in the same
// statement is the atomic guard: RotateToken's pre-check runs before the new
// value is hashed, and a revoke that lands in between must not get its hash
// replaced and a dead secret returned (#1625). No route re-enables a token,
// so a rotated revoked token could never authenticate. On no row changed it
// returns errTokenNotFound for a deleted token and errTokenRevoked for a
// revoked one.
func (am *AuthManager) writeRotatedToken(id int64, hash, prefix string) error {
	result, err := am.db.Exec("UPDATE api_tokens SET token_hash = ?, token_prefix = ? WHERE id = ? AND enabled = 1", hash, prefix, id)
	if err != nil {
		return err
	}
	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if rowsAffected == 0 {
		if _, err := am.requireLocalToken(id); err != nil {
			return err
		}
		return errTokenRevoked()
	}
	return nil
}

// confirmClusterRotate re-reads the local row after a committed cluster rotate,
// and refuses the new value when the token is gone (404) or revoked (409): the
// FSM applies a rotate of a revoked token and drops one of a deleted token, so
// in either case the value would never authenticate. #1625.
//
// How exact this is depends on where the proposal ran:
//   - Leader: Apply returns after the FSM applied every entry up to the rotate,
//     and the apply callbacks write this node's SQLite synchronously, so any
//     revoke or delete ordered before the rotate is visible. A revoke ordered
//     just after it may be visible too; the 409 is still true, since the value
//     is dead.
//   - Follower with cluster policies enabled: the forwarded proposal waits
//     until this node has applied the rotate's index (forwardAndWaitHere), so
//     the same holds.
//   - Follower before cluster policies are enabled, or when that wait times
//     out (it logs and carries on): this node may not yet have applied a
//     revoke or delete ordered before the rotate, and the rotate answers 200
//     with a value that never authenticates.
//
// A failed re-read does not fail the rotate: it has committed, and a 500
// would discard a valid new secret. The value is returned and the failure
// logged at Warn.
func (am *AuthManager) confirmClusterRotate(id int64, token string) (string, error) {
	after, err := am.GetTokenByID(id)
	switch {
	case err != nil:
		am.logger.Warn().Err(err).Int64("token_id", id).
			Msg("Rotated API token via Raft, but could not re-read it to confirm it is still enabled; returning the new value")
	case after == nil:
		return "", errTokenNotFound()
	case !after.Enabled:
		return "", errTokenRevoked()
	}
	am.logger.Info().Int64("token_id", id).Msg("Rotated API token via Raft")
	return token, nil
}

// ensureFirstToken is the shared implementation for EnsureInitialToken and EnsureInitialTokenWithValue.
// It uses INSERT OR IGNORE to atomically create a token only when none exist, avoiding a TOCTOU race.
// Returns the token value if a new token was created, or empty string if one already existed.
//
// In cluster mode this routes through Raft: every node calls ensureFirstToken
// with its own (random) tokenValue on boot, but only one Raft proposal can
// succeed cluster-wide. The FSM applier rejects subsequent CreateToken
// commands whose Name = "admin" with a "token name already exists" error;
// non-winning nodes get that back from proposeCommand and treat it as
// "already initialised" (empty string return — same shape as the SQLite
// path's "rows == 0" check). The plaintext is only known to the proposer
// and only the winning leader prints the banner.
func (am *AuthManager) ensureFirstToken(ctx context.Context, tokenValue, description string) (string, error) {
	hash, err := am.hashToken(tokenValue)
	if err != nil {
		return "", fmt.Errorf("failed to hash token: %w", err)
	}
	prefix := tokenPrefix(tokenValue)

	if am.getProposer() != nil {
		payload := struct {
			Token clusterTokenEntryWire `json:"token"`
			// Exempt from the node-local name check (#1992): see raft.CreateTokenPayload.
			ExemptNodeLocal bool `json:"exempt_node_local,omitempty"`
		}{
			Token: clusterTokenEntryWire{
				Name:              "admin",
				Description:       description,
				Permissions:       "read,write,delete,admin",
				TokenHash:         hash,
				TokenPrefix:       prefix,
				CreatedAtUnixNano: time.Now().UnixNano(),
				Enabled:           true,
			},
			ExemptNodeLocal: true,
		}
		// Cluster bootstrap can race a Raft leader-flap window: WaitForLeader
		// in main.go observed an election, but by the time we ship the
		// proposal the leader may have stepped down. A bounded retry with
		// exponential backoff for ErrLeaderUnknown lets us ride out a
		// re-election without surfacing a scary error to the operator.
		// "Already exists" is still an immediate empty-return (the leader
		// applied a peer's proposal before ours).
		//
		// The backoff respects ctx so a shutdown signal during a
		// pathological no-leader window doesn't block process exit (Gemini
		// #451 round-2 review).
		const maxAttempts = 4
		backoff := 250 * time.Millisecond
		var err error
		for attempt := 0; attempt < maxAttempts; attempt++ {
			err = am.proposeCommand(ctx, ProposalCommandCreateToken, payload)
			if err == nil {
				// Reported, not withdrawn: the secret works on every node
				// but one where a local row holds the name or ID (#1987).
				_ = am.confirmMaterialised(ctx, am.getProposer(), "admin", hash, false)
				return tokenValue, nil
			}
			if strings.Contains(err.Error(), "already exists") {
				return "", nil
			}
			if !errors.Is(err, ErrLeaderUnknown) {
				break
			}
			if attempt == maxAttempts-1 {
				break // don't sleep after the last attempt
			}
			select {
			case <-time.After(backoff):
				backoff *= 2 // exponential: 250ms, 500ms, 1s
			case <-ctx.Done():
				return "", ctx.Err()
			}
		}
		return "", err
	}

	// Standalone / OSS: direct SQLite path.
	// Use a single atomic statement: INSERT only if the table is empty.
	// This eliminates the COUNT→INSERT race when multiple nodes start simultaneously.
	//
	// While auth.platform_token is set, the platform row does not count
	// (#2028): it is the host's credential, not the customer's first token,
	// so a fresh instance with both settings installs both. With the setting
	// off, a leftover arc-platform row counts like any other token.
	query := `
		INSERT OR IGNORE INTO api_tokens (name, token_hash, token_prefix, description, permissions)
		SELECT 'admin', ?, ?, ?, 'read,write,delete,admin'
		WHERE NOT EXISTS (SELECT 1 FROM api_tokens)
	`
	args := []interface{}{hash, prefix, description}
	if pid := am.platformTokenID(); pid != 0 {
		query = `
		INSERT OR IGNORE INTO api_tokens (name, token_hash, token_prefix, description, permissions)
		SELECT 'admin', ?, ?, ?, 'read,write,delete,admin'
		WHERE NOT EXISTS (SELECT 1 FROM api_tokens WHERE id <> ?)
	`
		args = append(args, pid)
	}
	result, err := am.db.Exec(query, args...)
	if err != nil {
		return "", fmt.Errorf("failed to create initial token: %w", err)
	}

	rows, _ := result.RowsAffected()
	if rows == 0 {
		return "", nil // Tokens already existed — no-op
	}

	return tokenValue, nil
}

// EnsureInitialToken creates an admin token if no tokens exist.
//
// The context bounds the cluster-mode retry loop (in OSS / no-proposer
// mode it's ignored, since the underlying SQLite INSERT is a single
// statement). Pass a shutdown-aware context if you want bootstrap to
// abort cleanly when the process is being torn down — relevant when
// the Raft cluster never achieves leader election (Gemini #451 review).
func (am *AuthManager) EnsureInitialToken(ctx context.Context) (string, error) {
	// With auth.platform_token set the host already holds a credential, so
	// no random token is minted and nothing needs printing (#2028).
	if am.PlatformTokenConfigured() {
		return "", nil
	}
	token, err := generateToken()
	if err != nil {
		return "", fmt.Errorf("failed to generate token: %w", err)
	}

	result, err := am.ensureFirstToken(ctx, token, "Initial admin token (auto-generated on first run)")
	if err != nil {
		return "", err
	}
	if result != "" {
		am.logger.Info().Msg("First run detected - created initial admin token")
	}
	return result, nil
}

// CreateTokenWithValue creates a new API token using a caller-provided token value instead of generating one.
// The value must be at least 32 characters long to ensure adequate entropy.
// The context bounds the cluster-mode Raft proposal wait. Gemini #451
// round-3 review.
func (am *AuthManager) CreateTokenWithValue(ctx context.Context, tokenValue, name, description, permissions string, expiresAt *time.Time) (string, error) {
	return am.createTokenWithValue(ctx, tokenValue, name, description, permissions, expiresAt, false)
}

// createTokenWithValue is CreateTokenWithValue; exemptNodeLocal skips the
// cluster's node-local name check (#1992), for the recovery token only.
func (am *AuthManager) createTokenWithValue(ctx context.Context, tokenValue, name, description, permissions string, expiresAt *time.Time, exemptNodeLocal bool) (string, error) {
	if len(tokenValue) < 32 {
		return "", fmt.Errorf("bootstrap token must be at least 32 characters long")
	}
	if err := am.refuseReservedName(name); err != nil {
		return "", err // #2028
	}

	hash, err := am.hashToken(tokenValue)
	if err != nil {
		return "", fmt.Errorf("failed to hash token: %w", err)
	}
	prefix := tokenPrefix(tokenValue)
	// Resolve once (see CreateToken): "" => read,write; PermissionsNone => "".
	permissions = storePermissions(permissions)

	// Cluster mode: propose via Raft — same shape as CreateToken.
	if p := am.getProposer(); p != nil {
		// The recovery token (its only caller) is neither refused nor
		// withdrawn for a local row here (#1987): an operator recovering
		// access needs it on the nodes where it works, and is told below
		// when this is not one of them.
		var expiresAtNano int64
		if expiresAt != nil {
			expiresAtNano = expiresAt.UnixNano()
		}
		payload := struct {
			Token clusterTokenEntryWire `json:"token"`
			// Exempt from the node-local name check (#1992): see raft.CreateTokenPayload.
			ExemptNodeLocal bool `json:"exempt_node_local,omitempty"`
		}{
			Token: clusterTokenEntryWire{
				Name:              name,
				Description:       description,
				Permissions:       permissions,
				TokenHash:         hash,
				TokenPrefix:       prefix,
				CreatedAtUnixNano: time.Now().UnixNano(),
				ExpiresAtUnixNano: expiresAtNano,
				Enabled:           true,
			},
			ExemptNodeLocal: exemptNodeLocal,
		}
		if err := am.proposeCommand(ctx, ProposalCommandCreateToken, payload); err != nil {
			return "", fmt.Errorf("create token with value: %w", err)
		}
		_ = am.confirmMaterialised(ctx, p, name, hash, false)
		am.logger.Info().
			Str("name", name).
			Str("permissions", permissions).
			Msg("Created API token with provided value via Raft")
		return tokenValue, nil
	}
	_ = ctx

	if err := am.insertToken(hash, prefix, name, description, permissions, expiresAt); err != nil {
		return "", err
	}

	am.logger.Info().
		Str("name", name).
		Str("permissions", permissions).
		Msg("Created API token with provided value")

	return tokenValue, nil
}

// EnsureInitialTokenWithValue creates the initial admin token using a caller-provided value.
// If tokens already exist, this is a no-op (returns empty string).
//
// The context bounds the cluster-mode retry loop. See EnsureInitialToken
// for the contract.
func (am *AuthManager) EnsureInitialTokenWithValue(ctx context.Context, tokenValue string) (string, error) {
	if len(tokenValue) < 32 {
		return "", fmt.Errorf("bootstrap token must be at least 32 characters long")
	}

	result, err := am.ensureFirstToken(ctx, tokenValue, "Initial admin token (set via ARC_AUTH_BOOTSTRAP_TOKEN)")
	if err != nil {
		return "", err
	}
	if result == "" {
		am.explainSkippedBootstrap(tokenValue)
	} else {
		am.logger.Info().Msg("First run detected - created initial admin token from ARC_AUTH_BOOTSTRAP_TOKEN")
	}
	return result, nil
}

// ForceAddRecoveryToken adds a new admin token with the provided value without removing existing tokens.
// This is a recovery path for when the admin token has been lost. Requires ARC_AUTH_FORCE_BOOTSTRAP=true.
// Existing tokens are preserved so that legitimate admins can still revoke the recovery token if it was
// injected by a bad actor.
func (am *AuthManager) ForceAddRecoveryToken(ctx context.Context, tokenValue string) (string, error) {
	if len(tokenValue) < 32 {
		return "", fmt.Errorf("bootstrap token must be at least 32 characters long")
	}

	am.logger.Warn().Msg("ARC_AUTH_FORCE_BOOTSTRAP=true: adding recovery admin token (existing tokens preserved)")

	token, err := am.createTokenWithValue(ctx, tokenValue, recoveryTokenName, "Recovery admin token added via ARC_AUTH_FORCE_BOOTSTRAP", "read,write,delete,admin", nil, true)
	if err != nil {
		if strings.Contains(err.Error(), "already exists") {
			am.explainExistingRecoveryToken(tokenValue)
			return "", nil
		}
		return "", err
	}

	am.logger.Warn().Msg("Recovery admin token created; existing tokens untouched — use the API to revoke any unwanted tokens after regaining access")

	return token, nil
}

// SetTokenRowChangedHook registers fn, called with a token ID after this
// node writes that token's row (an apply, an adoption, or a write through the
// API). A nil fn removes it. RBAC uses it to drop its cache for that token.
func (am *AuthManager) SetTokenRowChangedHook(fn func(tokenID int64)) {
	if fn == nil {
		am.tokenRowHook.Store(nil)
		return
	}
	am.tokenRowHook.Store(&fn)
}

// tokenRowChanged calls the hook registered by SetTokenRowChangedHook, if any.
func (am *AuthManager) tokenRowChanged(id int64) {
	if fn := am.tokenRowHook.Load(); fn != nil {
		(*fn)(id)
	}
}

// InvalidateCache clears the token cache
func (am *AuthManager) InvalidateCache() {
	am.cacheMu.Lock()
	am.cacheGen.Add(1) // under cacheMu: lookups compare it under the same lock (#2104)
	cleared := len(am.cache)
	am.cache = make(map[string]cacheEntry)
	am.idCache = make(map[int64]cacheEntry)
	am.cacheMu.Unlock()

	am.logger.Info().Int("cleared", cleared).Msg("Token cache invalidated")
}

// GetCacheStats returns cache statistics
func (am *AuthManager) GetCacheStats() map[string]interface{} {
	am.cacheMu.RLock()
	cacheSize := len(am.cache)
	am.cacheMu.RUnlock()

	hits := am.cacheHits.Load()
	misses := am.cacheMisses.Load()
	evictions := am.cacheEvictions.Load()
	coalesced := am.cacheCoalesced.Load()
	// A coalesced request ran no lookup of its own: it counts toward the
	// requests and, with the hits, toward the hit rate (#2104).
	total := hits + misses + coalesced
	hitRate := float64(0)
	if total > 0 {
		hitRate = float64(hits+coalesced) / float64(total) * 100
	}

	return map[string]interface{}{
		"cache_size":          cacheSize,
		"max_cache_size":      am.maxCacheSize,
		"cache_ttl_seconds":   am.cacheTTL.Seconds(),
		"utilization_percent": float64(cacheSize) / float64(am.maxCacheSize) * 100,
		"total_requests":      total,
		"cache_hits":          hits,
		"cache_misses":        misses,
		"cache_evictions":     evictions,
		"cache_coalesced":     coalesced, // waited for another request's lookup of the same token (#2104)
		"hit_rate_percent":    hitRate,
	}
}

// Close shuts down the auth manager.
//
// It waits for the last_used_at writer to drain before closing the database.
// Without that wait an in-flight UPDATE races db.Close() and fails with
// "sql: database is closed", logging a spurious error on every shutdown that
// happened to catch a cache miss in flight (#325).
func (am *AuthManager) Close() error {
	close(am.shutdown)
	am.lastUsedWG.Wait()
	return am.db.Close()
}

// GetDB returns the underlying database connection for use by RBACManager
func (am *AuthManager) GetDB() *sql.DB {
	return am.db
}

// SharesDBPath reports whether dbPath refers to the same file this manager has
// open, so a caller can borrow GetDB instead of opening a second connection.
//
// Features such as retention and continuous queries have their own *_db_path
// config keys that merely default to the auth database. An operator who points
// one at a different file expects a genuinely separate database, so borrowing
// must be conditional on the paths actually matching rather than assumed.
//
// Comparison is on the cleaned absolute path, with symlinks resolved when the
// file exists: "./data/arc.db" and an absolute path to the same file are the
// same database, and answering otherwise would silently open a redundant
// connection. Returns false for a nil receiver or an in-memory database, where
// there is nothing meaningful to share.
func (am *AuthManager) SharesDBPath(dbPath string) bool {
	if am == nil || dbPath == "" {
		return false
	}
	// In-memory databases are private to the connection that opened them, so
	// two handles naming ":memory:" are not the same database.
	if strings.HasPrefix(am.dbPath, ":memory:") || strings.HasPrefix(dbPath, ":memory:") ||
		strings.HasPrefix(am.dbPath, "file::memory:") || strings.HasPrefix(dbPath, "file::memory:") {
		return false
	}

	resolve := func(p string) string {
		abs, err := filepath.Abs(p)
		if err != nil {
			return filepath.Clean(p)
		}
		// EvalSymlinks fails when the file does not exist yet; the cleaned
		// absolute path is the best available answer in that case.
		if resolved, err := filepath.EvalSymlinks(abs); err == nil {
			return resolved
		}
		return abs
	}

	return resolve(am.dbPath) == resolve(dbPath)
}

// recoveryTokenName is the name auth.force_bootstrap gives its token. Names
// are unique, so a second forced start cannot add another while one exists,
// disabled (revoked) or not: it has to be deleted.
const recoveryTokenName = "arc-recovery"

// bootstrapState is what the auth database holds for a configured bootstrap
// value (#1915).
type bootstrapState int

const (
	bootstrapAbsent   bootstrapState = iota // no token has this value
	bootstrapEnabled                        // an enabled, unexpired token has it
	bootstrapDisabled                       // a disabled (revoked) token has it
	bootstrapExpired                        // an expired token has it
	bootstrapUnknown                        // the database could not be read
)

// bootstrapValueState reports what the database holds for value, and the
// name of the token that holds it, by prefix and hash, without the side
// effects of VerifyToken: no cache entry, no last_used_at write, no metrics.
// Rows with the legacy prefix (tokens from before prefixes, December 2025)
// are not checked: the bootstrap has always stored its value with a prefix,
// and verifying a legacy hash logs a rotation warning in the FIPS build. A
// value equal to such an old token is reported absent.
func (am *AuthManager) bootstrapValueState(value string) (bootstrapState, string) {
	rows, err := am.db.Query(`SELECT name, token_hash, enabled, expires_at FROM api_tokens WHERE token_prefix = ?`, tokenPrefix(value))
	if err != nil {
		return bootstrapUnknown, ""
	}
	defer rows.Close()
	state, holder := bootstrapAbsent, ""
	for rows.Next() {
		var (
			name      string
			hash      string
			enabled   bool
			expiresAt sql.NullTime
		)
		if err := rows.Scan(&name, &hash, &enabled, &expiresAt); err != nil {
			continue // as VerifyToken does: one bad row does not hide the others
		}
		if !am.verifyTokenHash(value, hash) {
			continue
		}
		switch {
		case !enabled:
			state, holder = bootstrapDisabled, name
		case expiresAt.Valid && time.Now().After(expiresAt.Time):
			state, holder = bootstrapExpired, name
		default:
			return bootstrapEnabled, name
		}
	}
	if rows.Err() != nil {
		return bootstrapUnknown, ""
	}
	return state, holder
}

// recoveryTokenExists reports whether a token named arc-recovery exists.
func (am *AuthManager) recoveryTokenExists() bool {
	var one int
	return am.db.QueryRow(`SELECT 1 FROM api_tokens WHERE name = ? LIMIT 1`, recoveryTokenName).Scan(&one) == nil
}

// deleteRecoveryAdvice is how to clear an arc-recovery token out of the way:
// revoking only disables it, and the name stays taken.
const deleteRecoveryAdvice = "delete it through the API (DELETE /api/v1/auth/tokens/<id>; revoking only disables it and the name stays taken), then start again with auth.force_bootstrap=true"

// explainSkippedBootstrap says why auth.bootstrap_token was not installed:
// the auth database already had tokens (#1915). Before, a debug line; an
// operator who set or fixed the value on a populated database got 401 with
// nothing saying why. The value is never logged.
//
// On a cluster the check is not exact: the database is this node's copy,
// and the first token is unique by name there, not by the table being
// empty, so it says what to do without claiming the value is absent.
func (am *AuthManager) explainSkippedBootstrap(value string) {
	if am.getProposer() != nil {
		am.logger.Info().Msg("auth.bootstrap_token (ARC_AUTH_BOOTSTRAP_TOKEN) is set and the cluster already has an admin token, so it was not installed. If that token is not the configured value, set auth.force_bootstrap=true for one start to add the value as a recovery token")
		return
	}
	state, holder := am.bootstrapValueState(value)
	switch state {
	case bootstrapEnabled:
		am.logger.Debug().Msg("auth.bootstrap_token is already a valid token here — nothing to install")
	case bootstrapDisabled, bootstrapExpired:
		why := "is disabled (revoked)"
		if state == bootstrapExpired {
			why = "has expired"
		}
		msg := "auth.bootstrap_token (ARC_AUTH_BOOTSTRAP_TOKEN) matches a token that " + why + ", so requests with it get 401. To use the value again, set auth.force_bootstrap=true for one start, which adds it as a new recovery token"
		if holder == recoveryTokenName {
			msg = "auth.bootstrap_token (ARC_AUTH_BOOTSTRAP_TOKEN) matches the arc-recovery token, which " + why + ", so requests with it get 401. To use the value again, " + deleteRecoveryAdvice
		}
		am.logger.Warn().Msg(msg)
	case bootstrapUnknown:
		am.logger.Warn().Msg("auth.bootstrap_token (ARC_AUTH_BOOTSTRAP_TOKEN) was not installed because the auth database already has tokens, and whether it holds this value could not be checked")
	default:
		msg := "auth.bootstrap_token (ARC_AUTH_BOOTSTRAP_TOKEN) was NOT installed: the auth database already has tokens, and the value is not one of them, so requests with it get 401. To add it as a recovery admin token, set auth.force_bootstrap=true for one start, then remove it"
		if am.recoveryTokenExists() {
			msg += ". A token named arc-recovery from an earlier recovery already exists, so first " + deleteRecoveryAdvice
		}
		am.logger.Warn().Msg(msg)
	}
}

// explainExistingRecoveryToken is what a forced start says when arc-recovery
// already exists (#1915). It used to say the caller "still holds the token
// value they provided", which is true only if the existing token has that
// value and is enabled; otherwise the forced start added nothing and the
// value got 401.
func (am *AuthManager) explainExistingRecoveryToken(value string) {
	if am.getProposer() != nil {
		am.logger.Warn().Msg("auth.force_bootstrap: a token named arc-recovery already exists, so nothing was added. If it does not hold this value, " + deleteRecoveryAdvice)
		return
	}
	state, holder := am.bootstrapValueState(value)
	switch {
	case state == bootstrapEnabled:
		am.logger.Warn().Msg("Recovery token already exists — no-op; use the API to revoke it after regaining access")
	case holder == recoveryTokenName:
		am.logger.Warn().Msg("auth.force_bootstrap: the arc-recovery token holds this value but is disabled or expired, so nothing was added and requests with it get 401. To use the value again, " + deleteRecoveryAdvice)
	default:
		am.logger.Warn().Msg("auth.force_bootstrap: a token named arc-recovery from an earlier recovery already exists with a different value, so this value was NOT added and requests with it get 401. To add it, " + deleteRecoveryAdvice)
	}
}
