package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/basekick-labs/arc/internal/auth"
	"github.com/basekick-labs/arc/internal/cluster"
	"github.com/basekick-labs/arc/internal/cluster/raft"
	"github.com/basekick-labs/arc/internal/compaction"
	"github.com/basekick-labs/arc/internal/config"
	"github.com/basekick-labs/arc/internal/fieldschema"
	"github.com/basekick-labs/arc/internal/storage"
	"github.com/basekick-labs/arc/internal/tiering"
	"github.com/gofiber/fiber/v2"
	"github.com/rs/zerolog"
	"golang.org/x/sync/errgroup"
)

// DatabasesHandler handles database management API endpoints
type DatabasesHandler struct {
	// rehomeBlock keeps a database delete and the re-home jobs on its files
	// apart (SetRehomeBlock).
	rehomeBlock func(prefix string) (release func(), ok bool)
	// onFilesRemoved invalidates the query caches (and the cluster's) after
	// a database's files were removed: see SetOnFilesRemoved.
	onFilesRemoved func()
	// onPathsChanged, when set, is told the storage prefixes a database delete
	// changed (SetOnPathsChanged).
	onPathsChanged func(keys []string)
	// onSpokeNamespaceRemoved marks an edge-sync spoke's receipts removed
	// before its namespace is deleted (#1186); nil unless this node is an
	// edge-sync hub. See SetOnSpokeNamespaceRemoved.
	onSpokeNamespaceRemoved func(ctx context.Context, name string) error
	storage                 storage.Backend
	requestTimeout          time.Duration
	deleteConfig            *config.DeleteConfig
	coordinator             DatabaseDeleteCoordinator
	tieringManager          databaseTieringManager
	authManager             *auth.AuthManager
	rbacManager             RBACChecker
	logger                  zerolog.Logger
	icebergDropper          IcebergCatalogDropper
	fieldSchema             *fieldschema.Registry // optional, #914: anchors die with their database
	// flusher and pending: a database deletion flushes the rows acknowledged
	// before it and withdraws its pending registrations (#1207 d1).
	flusher DeleteFlusher
	pending DatabasePendingRegistrations
	// router forwards the listings from a node that cannot serve queries (a
	// compactor) to one that can, a create from a node that does not ingest
	// to the writer and from a standby writer to the primary (#1985), and a
	// delete from any node but the primary writer to it (#1986); nil outside
	// a cluster.
	router *cluster.Router
	// createAdmission says whether a create may be made on this node's own
	// storage (#1985); nil outside a cluster.
	createAdmission DatabaseCreateAdmission
	// registry is the cluster database registry (#1988); nil outside a
	// cluster.
	registry DatabaseRegistry
	// warehouse names the Iceberg warehouse's directories in the storage root,
	// which are not databases (#1626); nil when Iceberg export is off.
	warehouse WarehouseDirs
}

// WarehouseDirs names the directories the Iceberg warehouse occupies in the
// storage root (iceberg.WarehouseLayout). Both methods must answer false on a
// nil receiver.
type WarehouseDirs interface {
	// IsWarehouseRootDir: a top-level directory that is the warehouse's, not a
	// database: a namespace directory, or a subdirectory warehouse.
	IsWarehouseRootDir(name string) bool
	// IsWarehouseMeasurement: the measurement directory a nested warehouse
	// ("<root>/db/m/…") occupies.
	IsWarehouseMeasurement(db, m string) bool
	// ContainsWarehouse: database db holds a nested warehouse; its path
	// relative to the storage root.
	ContainsWarehouse(db string) (string, bool)
}

// SetWarehouseLayout hides the Iceberg warehouse's directories from the
// database routes (#1626): not listed, 404 to GET, 403 to DELETE, 400 to a
// create. Wired only with Iceberg export on.
func (h *DatabasesHandler) SetWarehouseLayout(l WarehouseDirs) { h.warehouse = l }

func (h *DatabasesHandler) isWarehouseDir(name string) bool {
	return h.warehouse != nil && h.warehouse.IsWarehouseRootDir(name)
}

func (h *DatabasesHandler) isWarehouseMeasurement(db, m string) bool {
	return h.warehouse != nil && h.warehouse.IsWarehouseMeasurement(db, m)
}

// warehouseDatabaseError is the refusal every writer gives a database named
// after the Iceberg warehouse directory, whose files would land inside the
// warehouse (#1626). No apostrophe: see continuous_query.go's note on the
// log masking of quoted spans.
func warehouseDatabaseError(name string) string {
	return fmt.Sprintf("database name %q is reserved for the Iceberg warehouse", name)
}

// SetRouter installs the cluster router the listings, creates and deletes
// forward through.
func (h *DatabasesHandler) SetRouter(r *cluster.Router) { h.router = r }

// forwardListing forwards a listing from a node that cannot serve queries;
// handled is false when it is answered here.
func (h *DatabasesHandler) forwardListing(c *fiber.Ctx) (bool, error) {
	return forwardRead(c, h.router, forwardReadOpts{
		route:   h.router.RouteReadQuery,
		timeout: h.requestTimeout,
		logger:  h.logger,
	})
}

// DatabasePendingRegistrations withdraws every pending registration of a
// database, so none registers after it is gone.
type DatabasePendingRegistrations interface {
	// record is the deletion's DELETE record (0 without one): batches of
	// another writer process settle as deleted by it.
	WithdrawDatabase(ctx context.Context, database string, record uint64) error
}

// SetFlusher installs the ingest buffer (nil on nodes that do not ingest).
func (h *DatabasesHandler) SetFlusher(f DeleteFlusher) { h.flusher = f }

// SetPendingRegistrations installs this node's registration outbox.
func (h *DatabasesHandler) SetPendingRegistrations(p DatabasePendingRegistrations) { h.pending = p }

type databaseTieringManager interface {
	GetMetadata() *tiering.MetadataStore
	DatabaseHasTierRows(ctx context.Context, database string) (bool, error)
	BeginDatabaseDelete() (func(), error)
	MigrationGate() (bool, string)
	PrepareDatabaseDelete(ctx context.Context, database string, hotPaths []string) error
	CleanupDatabaseDelete(ctx context.Context, database string, hotListed, hotFailed []string) (int, []error)
}

// DatabaseDeleteCoordinator supplies the cluster-wide part of database
// deletion. A nil coordinator preserves standalone behavior.
type DatabaseDeleteCoordinator interface {
	IsPrimaryWriter() bool
	Role() string
	GetFileManifestByDatabase(database string) []*raft.FileEntry
	BatchFileOpsInManifestContext(ctx context.Context, ops []raft.BatchFileOp) error
	SyncManifest(ctx context.Context) error
}

// databaseDeleteManifestChunkSize bounds each Raft proposal of manifest
// deletes; the same 200 as the tiering manager's manifestChunk. A batch a
// non-leader primary forwards travels in a 1 MiB frame with its payload
// encoded several times over, so 500 near-limit paths could exceed it.
const databaseDeleteManifestChunkSize = 200

// databaseDeleteManifestReason is the DeleteFilePayload reason for a database
// drop. Same value as tiering's manifestReasonDatabaseDelete, so a peer treats
// the unlink identically whichever path proposed it.
const databaseDeleteManifestReason = "database:delete"

// SetCoordinator wires cluster manifest updates into database deletion, and
// the primary-writer admission check. Every cluster gets the check: even a
// local-storage cluster without replication shares the cold tier, and a
// database delete removes every cold object of the database and its manifest
// entries for every node, so it is one node's job, like a row DELETE or
// retention (#1599). It runs whether or not tiered storage is enabled. Call
// before RegisterRoutes, alongside the other handler wiring.
func (h *DatabasesHandler) SetCoordinator(c DatabaseDeleteCoordinator) {
	if c == nil {
		return
	}
	h.coordinator = c
}

// DatabaseCreateAdmission says whether this node may make a database create
// on its own storage (*cluster.Coordinator.MayCreateDatabase).
type DatabaseCreateAdmission interface {
	MayCreateDatabase() bool
}

// SetCreateAdmission wires the check a node that ingests makes before it
// creates a database itself (#1985): a standby writer of a local-storage
// cluster forwards the create to the primary or refuses it, never creates it
// on its own disk. A nil interface is ignored, as in SetCoordinator.
func (h *DatabasesHandler) SetCreateAdmission(a DatabaseCreateAdmission) {
	if a == nil {
		return
	}
	h.createAdmission = a
}

// registeredAfterSync reports whether name is registered once this node has
// caught up with the leader (#1988). A create answers once the node that
// took it applied the entry; a client reading right after through another
// node (a load balancer) would otherwise get 404 from one that has not yet.
// Only a would-be 404 pays the sync, bounded by registrySyncBudget, and a
// failed sync answers what this node has: without a reachable leader a 404
// must not wait out the barrier timeout.
func (h *DatabasesHandler) registeredAfterSync(ctx context.Context, name string) bool {
	if h.registry == nil || !h.registry.DatabaseRegistryActive() {
		return false
	}
	ctx, cancel := context.WithTimeout(ctx, registrySyncBudget)
	defer cancel()
	if err := h.registry.SyncDatabaseRegistry(ctx); err != nil {
		h.logger.Debug().Err(err).Str("database", name).Msg("Could not sync with the leader before answering 404")
		return false
	}
	return h.registry.DatabaseRegistered(name)
}

// registrySpellingError refuses, on a volume that folds letter case (#1509),
// a create whose name differs only in case from a registered database
// (#1988). databaseSpellingError asks the disk, and a database known only to
// the registry (made on an earlier primary) has no directory here to find.
func (h *DatabasesHandler) registrySpellingError(name string) error {
	if h.registry == nil {
		return nil
	}
	if f, ok := h.storage.(interface{ CaseFolds() bool }); !ok || !f.CaseFolds() {
		return nil
	}
	for _, other := range h.registry.RegisteredDatabases() {
		if other != name && strings.EqualFold(other, name) {
			return fmt.Errorf("database %q differs only in letter case from the existing database %q, which this storage cannot tell apart", name, other)
		}
	}
	return nil
}

// registrySyncBudget bounds the catch-up a would-be 404 makes (#1988).
const registrySyncBudget = 3 * time.Second

// DatabaseRegistry is the cluster database registry (#1988,
// *cluster.Coordinator): database existence kept in the cluster state, so a
// database with no files yet is found on every node, and after a failover.
type DatabaseRegistry interface {
	// DatabaseRegistryActive: the registry's flag is on (every node
	// supports it).
	DatabaseRegistryActive() bool
	// DatabaseRegistryDecides: the registry and the files alone say which
	// databases exist; a marker no longer does (storage per node, once
	// backfilled).
	DatabaseRegistryDecides() bool
	DatabaseRegistered(name string) bool
	RegisteredDatabases() []string
	// SyncDatabaseRegistry catches this node up with the leader within ctx.
	SyncDatabaseRegistry(ctx context.Context) error
	RegisterDatabase(ctx context.Context, name string) error
	UnregisterDatabase(ctx context.Context, name string) error
}

// SetDatabaseRegistry wires the cluster database registry. A nil interface is
// ignored, as in SetCoordinator.
func (h *DatabasesHandler) SetDatabaseRegistry(r DatabaseRegistry) {
	if r == nil {
		return
	}
	h.registry = r
}

// LocalMarkedDatabases returns the databases holding a marker on this node's
// storage, the Iceberg warehouse's directories and reserved names left out:
// what the primary writer backfills the registry from (#1988).
func (h *DatabasesHandler) LocalMarkedDatabases(ctx context.Context) ([]string, error) {
	dirs, err := h.listDatabases(ctx)
	if err != nil {
		if storage.IsStoreNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	candidates := make([]string, 0, len(dirs))
	for _, db := range dirs {
		if !storage.IsReservedRootDir(db) && !h.isWarehouseDir(db) && !reservedDatabaseNames[strings.ToLower(db)] {
			candidates = append(candidates, db)
		}
	}
	var failed atomic.Bool
	answers := checkDatabases(candidates, func(db string) (bool, error) {
		ok, err := h.storage.Exists(ctx, db+"/.arc-database")
		if err != nil && !storage.IsStoreNotFound(err) {
			failed.Store(true)
			return false, err
		}
		return ok, nil
	})
	if failed.Load() {
		// A partial listing would backfill without a database the next try
		// would find: the backfill is once per cluster.
		return nil, errors.New("listing database markers failed")
	}
	out := make([]string, 0, len(answers))
	for _, db := range candidates {
		if answers[db] {
			out = append(out, db)
		}
	}
	return out, nil
}

// SetFieldSchema installs the field schema registry so deleting a database
// also deletes its stored field schema anchors (#914).
func (h *DatabasesHandler) SetFieldSchema(r *fieldschema.Registry) { h.fieldSchema = r }

// SetRBACManager installs the RBAC checker for the listing endpoints.
//
// MUST be called before RegisterRoutes: the route middleware captures this
// value when the route is registered, so a checker installed afterwards would
// gate nothing. A plain assignment is enough because there is no concurrent
// reader at startup. main.go guards the call with `authManager != nil && rbacManager !=
// nil`, the same way it guards every other SetAuthAndRBAC: assigning a nil
// *auth.RBACManager into this interface field would make `h.rbacManager !=
// nil` true for a typed nil and defeat the guards below.
func (h *DatabasesHandler) SetRBACManager(rm RBACChecker) { h.rbacManager = rm }

// filterReadableMeasurements returns only the measurements the caller may
// read, preserving order.
//
// The listing gate asks the weak question ("may this caller enumerate inside
// this database"), so the gate alone would disclose the names of measurements
// the caller cannot read. Filtering is what makes a listing table-level: a
// caller granted db1.cpu sees ["cpu"], not ["cpu","secrets"]. One batch call,
// so it is a single RBAC data load regardless of how many names there are.
//
// Returns the input unchanged when RBAC is not wired or there is no token, for
// the same reason the gates do: the route middleware has already decided
// whether an unauthenticated request is allowed.
func (h *DatabasesHandler) filterReadableMeasurements(c *fiber.Ctx, database string, names []string) []string {
	if h.rbacManager == nil || len(names) == 0 {
		return names
	}
	tokenInfo := auth.GetTokenInfo(c)
	if tokenInfo == nil {
		return names
	}
	reqs := make([]*auth.PermissionCheckRequest, len(names))
	for i, n := range names {
		reqs[i] = &auth.PermissionCheckRequest{
			TokenInfo:   tokenInfo,
			Database:    database,
			Measurement: n,
			Permission:  "read",
		}
	}
	results := h.rbacManager.CheckPermissionsBatch(reqs)
	out := make([]string, 0, len(names))
	for i, n := range names {
		if i < len(results) && results[i] != nil && results[i].Allowed {
			out = append(out, n)
		}
	}
	return out
}

// checkDatabasePermissionScoped gates enumerating ONE named database on
// CanAccessAnythingIn — "may this caller enumerate inside this database" —
// rather than on a grant covering every measurement in it. Asking for "*"
// denies every token whose role carries measurement-level grants, which is
// the canonical tenant shape.
func (h *DatabasesHandler) checkDatabasePermissionScoped(c *fiber.Ctx, database, permission string) error {
	if h.rbacManager == nil {
		return nil
	}
	tokenInfo := auth.GetTokenInfo(c)
	if tokenInfo == nil {
		return nil
	}
	if h.rbacManager.CanAccessAnythingIn(tokenInfo, database, permission) {
		return nil
	}
	h.logger.Warn().
		Str("database", database).
		Str("permission", permission).
		Int64("token_id", tokenInfo.ID).
		Msg("RBAC denied listing")
	return fmt.Errorf("access denied: no %s permission for database '%s'", permission, database)
}

// CreateDatabaseRequest represents a request to create a new database
type CreateDatabaseRequest struct {
	Name string `json:"name"`
}

// DatabaseInfo represents information about a database
type DatabaseInfo struct {
	Name             string `json:"name"`
	MeasurementCount int    `json:"measurement_count"`
	CreatedAt        string `json:"created_at,omitempty"`
}

// DatabaseListResponse represents the response for listing databases
type DatabaseListResponse struct {
	Databases []DatabaseInfo `json:"databases"`
	Count     int            `json:"count"`
}

// DatabaseMeasurement represents a measurement within a database
type DatabaseMeasurement struct {
	Name      string `json:"name"`
	FileCount int    `json:"file_count,omitempty"`
}

// MeasurementListResponse represents the response for listing measurements
type MeasurementListResponse struct {
	Database     string                `json:"database"`
	Measurements []DatabaseMeasurement `json:"measurements"`
	Count        int                   `json:"count"`
}

// Reserved database names that cannot be created
var reservedDatabaseNames = map[string]bool{
	"system":    true,
	"internal":  true,
	"_internal": true,
}

// NewDatabasesHandler creates a new databases handler
// IcebergCatalogDropper removes a dropped database's Iceberg catalog
// artifacts (#639 item 3). Implemented by iceberg.Exporter; nil when Iceberg
// export is disabled.
type IcebergCatalogDropper interface {
	DropDatabase(ctx context.Context, database string) error
	// OwnsMetadataKey reports a key the database DELETE must leave for
	// DropDatabase: a colocated Iceberg table's metadata (#1676), which
	// DropDatabase removes after writing its drop markers (#1611).
	OwnsMetadataKey(key string) bool
}

// SetIcebergDropper wires catalog cleanup into database deletion.
func (h *DatabasesHandler) SetIcebergDropper(d IcebergCatalogDropper) {
	h.icebergDropper = d
}

func NewDatabasesHandler(storage storage.Backend, deleteConfig *config.DeleteConfig, authManager *auth.AuthManager, logger zerolog.Logger) *DatabasesHandler {
	return &DatabasesHandler{
		storage:        storage,
		requestTimeout: 30 * time.Second,
		deleteConfig:   deleteConfig,
		authManager:    authManager,
		logger:         logger.With().Str("component", "databases-handler").Logger(),
	}
}

func (h *DatabasesHandler) storageContext(c *fiber.Ctx, timeout time.Duration) (context.Context, context.CancelFunc) {
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	return context.WithTimeout(c.Context(), timeout)
}

// SetOnSpokeNamespaceRemoved wires the edge-sync hub's receipt marking into
// database delete (#1186). It runs before anything is removed, whether or not
// tiering is wired, so a confirmed delete of a spoke namespace sticks: the
// spoke's receipts say removed, reconcile keeps answering "present", and the
// spoke does not re-send what was deleted. For a name that is not a spoke
// the mark matches no receipt. A failure refuses the delete.
func (h *DatabasesHandler) SetOnSpokeNamespaceRemoved(fn func(ctx context.Context, name string) error) {
	h.onSpokeNamespaceRemoved = fn
}

// SetTieringManager sets the tiering manager for multi-tier database/measurement listing.
// This is called after initialization when tiering is enabled and licensed.
func (h *DatabasesHandler) SetTieringManager(tm databaseTieringManager) {
	h.tieringManager = tm
}

// RegisterRoutes registers the database management routes.
//
// Read-only routes (list, get, list measurements) pass through the
// global any-valid-token middleware mounted in cmd/arc/main.go —
// listing what exists is appropriate for any authenticated caller.
//
// Mutating routes (Create, Delete) require admin permission. The
// global middleware would accept any-valid-token; the route-level
// admin wrapper tightens that to admin only. Without it, a read-
// scoped token could provision/destroy databases — a privilege
// escalation by configuration.
//
// `withAdminAuth` returns auth.RequireAdmin(am) when am is non-nil
// and a passthrough when am is nil (OSS / auth-disabled). This
// matches the convention in import.go, lineprotocol.go, msgpack.go,
// and tle.go — single source of truth for the nil-am branching.
func (h *DatabasesHandler) RegisterRoutes(app *fiber.App) {
	adminAuth := withAdminAuth(h.authManager)
	// The listing endpoints enumerate database and measurement NAMES, which is
	// tenant-visible metadata. They carried no middleware and no RBAC at all,
	// so any valid token could enumerate every database and measurement in the
	// deployment — the query path's equivalents (`SHOW DATABASES`, `SHOW
	// TABLES FROM db`, GET /api/v1/measurements) have always gated both.
	//
	// withResourceReadAuth rather than withReadAuth: the latter requires the
	// coarse "read" bit, which would refuse a token whose read authority comes
	// from an RBAC grant instead — the one class for which the per-database
	// check below does any work. The two gates answer different questions:
	// the middleware asks "does this token have read authority at all, coarse
	// or granted", the handler asks "for THIS database, or for all of them".
	readAuth := withResourceReadAuth(h.authManager, h.rbacManager)
	// The list-everything route names no database, so the per-database door
	// above would ask about database "" and refuse every tenant token. It
	// asks "may this token read anything" instead, and handleList shows the
	// databases the token can read (#1562).
	listAuth := withAnyResourceReadAuth(h.authManager, h.rbacManager)

	app.Get("/api/v1/databases", listAuth, h.handleList)
	app.Get("/api/v1/databases/:name", readAuth, h.handleGet)
	app.Get("/api/v1/databases/:name/measurements", readAuth, h.handleListMeasurements)
	app.Post("/api/v1/databases", adminAuth, h.handleCreate)
	app.Delete("/api/v1/databases/:name", adminAuth, h.handleDelete)
}

// handleList handles GET /api/v1/databases
func (h *DatabasesHandler) handleList(c *fiber.Ctx) error {
	// A node that cannot serve queries forwards the listing: its own view of
	// the databases is not the readers'.
	if handled, err := h.forwardListing(c); handled {
		return err
	}
	// A caller with a grant covering every database sees them all; any
	// other sees the databases it can read something in, each counted by the
	// measurements it can read, as GET /api/v1/databases/:name counts them
	// (#1562). Same rule as SHOW DATABASES (databaseListingFilter).
	visible, unavailable := databaseListingFilter(c, h.rbacManager)
	if unavailable {
		return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{
			"error": "Permission store unavailable; retry later",
		})
	}
	var count func(db string, names []string) int
	if visible != nil {
		count = func(db string, names []string) int {
			return len(h.filterReadableMeasurements(c, db, names))
		}
	}

	ctx, cancel := h.storageContext(c, h.requestTimeout)
	defer cancel()

	// Optimized: Single storage call to get all databases with measurement counts
	databaseInfos, err := h.listDatabasesWithMeasurementCounts(ctx, visible, count)
	if err != nil {
		h.logger.Error().Err(err).Msg("Failed to list databases")
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"error": "Failed to list databases: " + clientErrText(h.logger, err),
		})
	}

	h.logger.Info().Int("count", len(databaseInfos)).Msg("Listed databases")

	return c.JSON(DatabaseListResponse{
		Databases: databaseInfos,
		Count:     len(databaseInfos),
	})
}

// handleCreate handles POST /api/v1/databases
func (h *DatabasesHandler) handleCreate(c *fiber.Ctx) error {
	// A node that does not ingest (a reader or compactor) sends the create to
	// the writer, where the database's writes land; a standby writer, to the
	// primary (#1985). Before the body is read, as every forwarded write: the
	// writer validates it.
	if handled, err := h.forwardCreate(c); handled {
		return err
	}

	var req CreateDatabaseRequest
	if err := c.BodyParser(&req); err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": "Invalid request body: " + err.Error(),
		})
	}

	// Validate database name
	if req.Name == "" {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": "Database name is required",
		})
	}

	if !isValidDatabaseName(req.Name) {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": "Invalid database name: must start with a letter and contain only alphanumeric characters, underscores, or hyphens (max 64 characters)",
		})
	}

	// The Iceberg warehouse directory is refused like a reserved name: the
	// marker would be written inside the warehouse (#1626).
	if reservedDatabaseNames[strings.ToLower(req.Name)] || h.isWarehouseDir(req.Name) {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": "Database name '" + req.Name + "' is reserved",
		})
	}

	ctx, cancel := h.storageContext(c, h.requestTimeout)
	defer cancel()

	if err := databaseSpellingError(h.storage, req.Name); err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"error": err.Error()})
	}
	if err := h.registrySpellingError(req.Name); err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"error": err.Error()})
	}

	// Check if database already exists
	exists, err := h.databaseExists(ctx, req.Name)
	if err != nil {
		h.logger.Error().Err(err).Str("database", req.Name).Msg("Failed to check if database exists")
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"error": "Failed to check if database exists",
		})
	}

	if exists {
		// Found by its marker but not in the cluster registry (#1988): before
		// the registry's one backfill, a marker still counts, and a create
		// whose registration failed or could not be confirmed leaves one. The
		// repeat records it, so the database does not depend on the backfill
		// listing it.
		if h.registry != nil && h.registry.DatabaseRegistryActive() && !h.registry.DatabaseRegistered(req.Name) {
			if err := h.registry.RegisterDatabase(ctx, req.Name); err != nil {
				h.logger.Warn().Err(err).Str("database", req.Name).Msg("Existing database could not be recorded in the cluster registry")
			}
		}
		return c.Status(fiber.StatusConflict).JSON(fiber.Map{
			"error": "Database '" + req.Name + "' already exists",
		})
	}

	// Create database by writing a marker file
	// This works for all storage backends (local, S3, Azure)
	markerPath := req.Name + "/.arc-database"
	markerContent := []byte(`{"created_at":"` + time.Now().UTC().Format(time.RFC3339) + `"}`)

	if err := h.storage.Write(ctx, markerPath, markerContent); err != nil {
		h.logger.Error().Err(err).Str("database", req.Name).Msg("Failed to create database")
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"error": "Failed to create database: " + err.Error(),
		})
	}

	// Recorded in the cluster (#1988), after the marker and only then reading
	// the flag: a create that finds it off left a marker the primary's
	// backfill lists. A failure keeps the marker, as the entry may still
	// commit: a retry either finds the database (409) or, where the registry
	// decides, creates it again and registers it.
	if h.registry != nil && h.registry.DatabaseRegistryActive() {
		if err := h.registry.RegisterDatabase(ctx, req.Name); err != nil {
			h.logger.Warn().Err(err).Str("database", req.Name).Msg("Database marker written but recording it in the cluster failed or could not be confirmed")
			c.Set(fiber.HeaderRetryAfter, "5")
			return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{
				"error": "Database create could not be confirmed in the cluster; retry (a retry answers 409 if it was created)",
			})
		}
	}

	h.logger.Info().Str("database", req.Name).Msg("Created database")

	return c.Status(fiber.StatusCreated).JSON(DatabaseInfo{
		Name:             req.Name,
		MeasurementCount: 0,
		CreatedAt:        time.Now().UTC().Format(time.RFC3339),
	})
}

// forwardCreate forwards a create to the writer when this node does not
// ingest, and to the primary when this node is a standby writer (#1985).
// handled=false: create locally — no cluster, a node that may create
// (forwardStandbyCreate), or, on a reader or compactor, a writer too old to
// accept it (cluster.ErrNoCapablePeer).
func (h *DatabasesHandler) forwardCreate(c *fiber.Ctx) (bool, error) {
	switch WriteForwardDecision(h.router, c) {
	case ForwardLocal:
		return h.forwardStandbyCreate(c)
	case ForwardAlreadyForwarded:
		return true, RespondAlreadyForwarded(c)
	case ForwardToPeer:
		// Built only here, once the create is forwarded (#1629), on the
		// router's lifetime: a write-class forward needs no cancel of its own.
		fctx := h.router.Lifetime()
		req, release, err := BuildHTTPRequest(c, fctx)
		if err != nil {
			h.logger.Error().Err(err).Msg("Failed to build database create request for forwarding")
			return true, c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
				"error": "Failed to prepare request for forwarding",
			})
		}
		defer release()
		resp, err := h.router.RouteDatabaseCreate(fctx, req)
		if errors.Is(err, cluster.ErrLocalNodeCanHandle) {
			return false, nil
		}
		if errors.Is(err, cluster.ErrNoCapablePeer) {
			warnCreateNoCapableWriter(h.logger)
			return false, nil
		}
		if err != nil {
			return true, h.respondCreateForwardError(c, err)
		}
		return true, CopyResponse(c, resp)
	}
	return false, nil
}

// forwardStandbyCreate runs on a node that ingests. A standby writer of a
// local-storage cluster forwards the create to the primary writer (#1985):
// made here, the database would exist only on this node's disk, invisible to
// the primary and the readers and deletable from nowhere. With no primary to
// forward to (a failover window, a primary too old to accept it, a create
// already forwarded here by a reader before this node lost the role), it is
// refused with 503, never made here. A node that may create
// (MayCreateDatabase: the primary, every writer in shared storage, a
// standalone node) creates it itself, as before. handled=false: create
// locally.
func (h *DatabasesHandler) forwardStandbyCreate(c *fiber.Ctx) (bool, error) {
	// One hop at most: a create a peer forwarded here is never sent on.
	if h.router != nil && c.Get(ForwardedByHeader) == "" {
		if node, ok := h.router.StandbyDatabaseCreateTarget(); ok {
			// The router's lifetime, as forwardCreate (#1629).
			fctx := h.router.Lifetime()
			req, release, err := BuildHTTPRequest(c, fctx)
			if err != nil {
				h.logger.Error().Err(err).Msg("Failed to build database create request for forwarding")
				return true, c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
					"error": "Failed to prepare request for forwarding",
				})
			}
			defer release()
			resp, err := h.router.ForwardWriteTo(fctx, node, req)
			if err != nil {
				return true, h.respondCreateForwardError(c, err)
			}
			return true, CopyResponse(c, resp)
		}
	}
	if h.createAdmission != nil && !h.createAdmission.MayCreateDatabase() {
		// At most once a minute: a client retrying through a failover window
		// would otherwise log a line per attempt.
		if logEvery(&lastCreateRefusedLog) {
			h.logger.Warn().Bool("forwarded", c.Get(ForwardedByHeader) != "").
				Msg("Database create refused: this node is not the primary writer and has no primary to forward it to (logged at most once a minute)")
		}
		c.Set(fiber.HeaderRetryAfter, "5")
		return true, c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{
			"error": "Database not created: this node is not the primary writer and cannot reach one to forward it to; nothing was created, retry",
		})
	}
	return false, nil
}

// forwardDelete sends a database delete that reached a node that is not the
// primary writer to the primary (#1986), sent once and never retried
// (Router.RouteDatabaseDelete). It is refused with 503, as before, when the
// delete was already forwarded here (one hop at most: a node that lost the
// role between the hops refuses rather than bouncing it), when no primary can
// be addressed, or when the primary is too old to accept it.
func (h *DatabasesHandler) forwardDelete(c *fiber.Ctx, name string) error {
	role := h.coordinator.Role()
	// retry: only for a delete already forwarded here, from a node whose view
	// of the primary was a moment old. With no primary known, or one on an
	// older build, the answer is the one older builds gave, without
	// Retry-After: on a cluster that can never name a primary from here it
	// would invite retrying for ever.
	refuse := func(retry bool) error {
		if logEvery(&lastDeleteRefusedLog) {
			h.logger.Warn().Str("database", name).Str("role", role).
				Msg("Database deletion rejected: this node is not the primary writer and did not forward it (logged at most once a minute)")
		}
		if retry {
			c.Set(fiber.HeaderRetryAfter, "5")
		}
		return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{
			"error": fmt.Sprintf("database delete rejected: node role %q is not primary writer; route to the primary writer", role),
			"role":  role,
		})
	}
	if c.Get(ForwardedByHeader) != "" {
		return refuse(true)
	}
	if h.router == nil {
		return refuse(false)
	}
	// The router's lifetime, as forwardCreate (#1629).
	fctx := h.router.Lifetime()
	req, release, err := BuildHTTPRequest(c, fctx)
	if err != nil {
		h.logger.Error().Err(err).Str("database", name).Msg("Failed to build database delete request for forwarding")
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"error": "Failed to prepare request for forwarding",
		})
	}
	defer release()
	resp, err := h.router.RouteDatabaseDelete(fctx, req)
	switch {
	case err == nil:
		return CopyResponse(c, resp)
	case errors.Is(err, cluster.ErrNoWriterAvailable), errors.Is(err, cluster.ErrNoCapablePeer):
		return refuse(false)
	case errors.Is(err, cluster.ErrWriteForwardUnavailable):
		h.logger.Warn().Err(err).Str("database", name).Msg("Database delete could not be forwarded to the primary writer")
		c.Set(fiber.HeaderRetryAfter, "5")
		return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{
			"error": "Database not deleted: the primary writer could not be reached; nothing was deleted, retry",
		})
	case errors.Is(err, cluster.ErrWriteForwardAmbiguous):
		h.logger.Warn().Err(err).Str("database", name).Msg("Database delete forwarded to the primary writer got no answer")
		return c.Status(fiber.StatusGatewayTimeout).JSON(fiber.Map{
			"error": "Database delete forwarded to the primary writer got no answer; it may have been deleted (a retry answers 404 if so)",
		})
	}
	h.logger.Error().Err(err).Str("database", name).Msg("Failed to route database delete request")
	return HandleRoutingError(c, err)
}

// respondCreateForwardError answers a forwarded create that failed. The
// statuses are a forwarded write's (respondWriteForwardError), the wording a
// create's, and without the ingest-fence header: this is not an ingest
// refusal.
func (h *DatabasesHandler) respondCreateForwardError(c *fiber.Ctx, err error) error {
	switch {
	case errors.Is(err, cluster.ErrWriteForwardUnavailable):
		h.logger.Warn().Err(err).Msg("Database create could not be forwarded to the writer")
		c.Set(fiber.HeaderRetryAfter, "5")
		return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{
			"error": "Database not created: the writer could not be reached; retry",
		})
	case errors.Is(err, cluster.ErrWriteForwardAmbiguous):
		h.logger.Warn().Err(err).Msg("Database create forwarded to the writer got no answer")
		return c.Status(fiber.StatusGatewayTimeout).JSON(fiber.Map{
			"error": "Database create forwarded to the writer got no answer; it may have been created (a retry answers 409 if so)",
		})
	case errors.Is(err, cluster.ErrNoWriterAvailable):
	default:
		h.logger.Error().Err(err).Msg("Failed to route database create request")
	}
	return HandleRoutingError(c, err)
}

var lastCreateNoCapableLog atomic.Int64

// Refusals of a create on a standby writer (#1985) and of a delete on a node
// that is not the primary writer (#1986), logged at most once a minute each.
var lastCreateRefusedLog, lastDeleteRefusedLog atomic.Int64

// logEvery reports whether a line rate-limited by last may be logged now, at
// most once every noCapablePeerLogEvery, and claims the slot if so.
func logEvery(last *atomic.Int64) bool {
	now := time.Now().UnixNano()
	prev := last.Load()
	return now-prev >= int64(noCapablePeerLogEvery) && last.CompareAndSwap(prev, now)
}

// warnCreateNoCapableWriter logs, at most once a minute, that creates are
// made locally because the writer does not accept them forwarded yet.
func warnCreateNoCapableWriter(logger zerolog.Logger) {
	now := time.Now().UnixNano()
	last := lastCreateNoCapableLog.Load()
	if now-last < int64(noCapablePeerLogEvery) || !lastCreateNoCapableLog.CompareAndSwap(last, now) {
		return
	}
	logger.Warn().Msg("The writer does not accept forwarded database creates yet (rolling upgrade); this node creates them itself (logged at most once a minute)")
}

// handleGet handles GET /api/v1/databases/:name
func (h *DatabasesHandler) handleGet(c *fiber.Ctx) error {
	// A node that cannot serve queries forwards the listing: its own view of
	// the databases is not the readers'.
	if handled, err := h.forwardListing(c); handled {
		return err
	}
	name := c.Params("name")
	if name == "" {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": "Database name is required",
		})
	}
	// The name becomes a storage path prefix below. Validating it here turns a
	// malformed one into a 400 at the boundary rather than a 500 from the
	// storage layer refusing the key it was built into (#741).
	if !isSafeStoragePathSegment(name) {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": fmt.Sprintf("invalid database name %q", name),
		})
	}
	// Arc's own state, not a database: the list hides it, so this does too
	// (#1012). The Iceberg warehouse's directories likewise (#1626).
	if storage.IsReservedRootDir(name) || h.isWarehouseDir(name) {
		return c.Status(fiber.StatusNotFound).JSON(fiber.Map{
			"error": "Database '" + name + "' not found",
		})
	}

	// Gate on the resolved database, the same bar `SHOW TABLES FROM db`
	// applies. Checked AFTER name validation so an invalid name is a 400
	// rather than leaking whether the caller would have been allowed.
	if err := h.checkDatabasePermissionScoped(c, name, "read"); err != nil {
		return c.Status(fiber.StatusForbidden).JSON(fiber.Map{"error": err.Error()})
	}

	ctx, cancel := h.storageContext(c, h.requestTimeout)
	defer cancel()

	if err := databaseSpellingError(h.storage, name); err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"error": err.Error()})
	}

	// Check if database exists
	exists, err := h.databaseExists(ctx, name)
	if err != nil {
		h.logger.Error().Err(err).Str("database", name).Msg("Failed to check if database exists")
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"error": "Failed to check database",
		})
	}
	if !exists {
		exists = h.registeredAfterSync(ctx, name)
	}

	if !exists {
		return c.Status(fiber.StatusNotFound).JSON(fiber.Map{
			"error": "Database '" + name + "' not found",
		})
	}

	// Count only the measurements the caller may read. Counting the raw list
	// would disclose how many measurements exist that this caller cannot see
	// — the same thing filtering the names is there to prevent, leaked as an
	// integer instead.
	measurements, err := h.listMeasurements(ctx, name)
	if err != nil {
		h.logger.Error().Err(err).Str("database", name).Msg("Failed to list measurements")
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"error": "Failed to list measurements: " + clientErrText(h.logger, err),
		})
	}
	measurementCount := len(h.filterReadableMeasurements(c, name, measurements))

	return c.JSON(DatabaseInfo{
		Name:             name,
		MeasurementCount: measurementCount,
	})
}

// handleListMeasurements handles GET /api/v1/databases/:name/measurements
func (h *DatabasesHandler) handleListMeasurements(c *fiber.Ctx) error {
	// A node that cannot serve queries forwards the listing: its own view of
	// the databases is not the readers'.
	if handled, err := h.forwardListing(c); handled {
		return err
	}
	name := c.Params("name")
	if name == "" {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": "Database name is required",
		})
	}
	// The name becomes a storage path prefix below. Validating it here turns a
	// malformed one into a 400 at the boundary rather than a 500 from the
	// storage layer refusing the key it was built into (#741).
	if !isSafeStoragePathSegment(name) {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": fmt.Sprintf("invalid database name %q", name),
		})
	}
	if storage.IsReservedRootDir(name) || h.isWarehouseDir(name) {
		return c.Status(fiber.StatusNotFound).JSON(fiber.Map{
			"error": "Database '" + name + "' not found",
		})
	}

	// Gate on the resolved database, the same bar `SHOW TABLES FROM db`
	// applies. Checked AFTER name validation so an invalid name is a 400
	// rather than leaking whether the caller would have been allowed.
	if err := h.checkDatabasePermissionScoped(c, name, "read"); err != nil {
		return c.Status(fiber.StatusForbidden).JSON(fiber.Map{"error": err.Error()})
	}

	ctx, cancel := h.storageContext(c, h.requestTimeout)
	defer cancel()

	// Optimized: Skip separate existence check. Instead, check marker file once
	// and list measurements in a single operation.
	markerPath := name + "/.arc-database"
	markerExists, err := h.storage.Exists(ctx, markerPath)
	if storage.IsStoreNotFound(err) {
		// A bucket created on first write holds no marker yet, as
		// listMeasurements below treats it (#945, #1242).
		markerExists, err = false, nil
	}
	if err != nil {
		h.logger.Error().Err(err).Str("database", name).Msg("Failed to check database marker")
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"error": "Failed to check database",
		})
	}

	// List measurements (this also tells us if database has content)
	measurements, err := h.listMeasurements(ctx, name)
	if err != nil {
		h.logger.Error().Err(err).Str("database", name).Msg("Failed to list measurements")
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"error": "Failed to list measurements: " + clientErrText(h.logger, err),
		})
	}

	// Database exists if it has a marker file OR has measurements
	if !markerExists && len(measurements) == 0 {
		return c.Status(fiber.StatusNotFound).JSON(fiber.Map{
			"error": "Database '" + name + "' not found",
		})
	}
	// Measurements found as directories are not content: a store that keeps
	// empty prefixes keeps a deleted database's, which GET answers 404 for
	// (#1425). A measurement left that way inside a live database is still
	// listed; only a database with nothing in it is refused here.
	if !markerExists {
		hasContent, err := h.databaseHasContent(ctx, name)
		if err != nil {
			h.logger.Error().Err(err).Str("database", name).Msg("Failed to check database content")
			return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
				"error": "Failed to check database",
			})
		}
		if !hasContent {
			return c.Status(fiber.StatusNotFound).JSON(fiber.Map{
				"error": "Database '" + name + "' not found",
			})
		}
	}

	// Existence was decided above on the UNFILTERED list, so filtering cannot
	// turn an existing database into a 404 — a caller that may enumerate here
	// but holds no readable measurement gets an empty list, not "not found".
	measurements = h.filterReadableMeasurements(c, name, measurements)

	// Build response
	measurementInfos := make([]DatabaseMeasurement, 0, len(measurements))
	for _, m := range measurements {
		measurementInfos = append(measurementInfos, DatabaseMeasurement{
			Name: m,
		})
	}

	h.logger.Info().
		Str("database", name).
		Int("count", len(measurementInfos)).
		Msg("Listed measurements")

	return c.JSON(MeasurementListResponse{
		Database:     name,
		Measurements: measurementInfos,
		Count:        len(measurementInfos),
	})
}

// handleDelete handles DELETE /api/v1/databases/:name
// SetRehomeBlock gives the handler the block a database delete takes over the
// database's files against re-home jobs (#1825). nil: no such jobs.
func (h *DatabasesHandler) SetRehomeBlock(fn func(prefix string) (release func(), ok bool)) {
	h.rehomeBlock = fn
}

func (h *DatabasesHandler) handleDelete(c *fiber.Ctx) error {
	// Check if delete is enabled
	if h.deleteConfig == nil || !h.deleteConfig.Enabled {
		return c.Status(fiber.StatusForbidden).JSON(fiber.Map{
			"error": "Delete operations are disabled. Set delete.enabled=true in arc.toml to enable.",
		})
	}

	name := c.Params("name")
	if name == "" {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": "Database name is required",
		})
	}
	// The name becomes a storage path prefix below. Validating it here turns a
	// malformed one into a 400 at the boundary rather than a 500 from the
	// storage layer refusing the key it was built into (#741).
	if !isSafeStoragePathSegment(name) {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": fmt.Sprintf("invalid database name %q", name),
		})
	}

	// Require confirmation
	confirm := c.Query("confirm")
	if confirm != "true" {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": "Confirmation required. Add ?confirm=true to delete the database.",
		})
	}

	// Prevent deletion of reserved names. Two checks, because they answer
	// different questions: reservedDatabaseNames is the API's list of names a
	// caller may not name, while storage.IsReservedRootDir is what the storage
	// layer itself treats as not-a-database (any "_" or "." prefix, so
	// _schema and _compaction_state included). The second matters more now
	// than it did: this handler no longer only unlinks local hot files, it
	// also deletes cold objects and proposes cluster-wide manifest removals.
	// The Iceberg warehouse's directories are a third: deleting one would
	// remove the exported tables' metadata (#1626).
	if reservedDatabaseNames[strings.ToLower(name)] || storage.IsReservedRootDir(name) || h.isWarehouseDir(name) {
		return c.Status(fiber.StatusForbidden).JSON(fiber.Map{
			"error": "Cannot delete reserved database '" + name + "'",
		})
	}
	// Only the primary writer deletes, as the row delete API and retention
	// (#1094); any other node forwards the delete to it (#1986). Checked
	// before the tier reservation, and whether or not tiering runs here: in a
	// local-storage cluster without replication a writer's tiering is
	// ungated, so BeginDatabaseDelete alone would admit a standby writer
	// (#1599). And before the re-home block and the nested-warehouse check:
	// a node that forwards holds no re-home block of its own, and the primary
	// makes both checks itself. The checks above (delete.enabled, the name,
	// confirm, reserved names and warehouse directories) run here first, from
	// this node's configuration, and again on the primary.
	if h.coordinator != nil && !h.coordinator.IsPrimaryWriter() {
		return h.forwardDelete(c, name)
	}
	// Kept apart from a re-home job on a file of this database (#1825): the
	// delete would remove the file the job is moving, or the files it writes,
	// under it. Held for the whole delete, so no job begins meanwhile.
	if h.rehomeBlock != nil {
		release, ok := h.rehomeBlock(name + "/")
		if !ok {
			return c.Status(fiber.StatusConflict).JSON(fiber.Map{
				"error": "A re-home job, or a compaction being finished on the cluster, is in flight on a file of database '" + name + "' (GET /api/v1/rehome, GET /api/v1/cluster); retry once it has ended",
			})
		}
		defer release()
	}
	// A database holding a nested Iceberg warehouse ("<root>/db/m/…") is
	// refused whole: its delete lists and removes every file under it, the
	// warehouse's metadata for every exported table included. Filtering the
	// warehouse out instead is not safe: user files can land under it too.
	if h.warehouse != nil {
		if rel, ok := h.warehouse.ContainsWarehouse(name); ok {
			return c.Status(fiber.StatusForbidden).JSON(fiber.Map{
				"error": "Cannot delete database '" + name + "': it contains the Iceberg warehouse '" + rel + "' (iceberg.warehouse); move the warehouse first",
			})
		}
	}
	if h.tieringManager != nil {
		release, err := h.tieringManager.BeginDatabaseDelete()
		if err != nil {
			// Three distinct causes, three distinct remedies: route the
			// request elsewhere, or wait out a scan, or wait out a cycle.
			// One message for all three left the operator with nowhere to
			// look -- a tier scan can hold its flag for tiered_storage
			// .scan_timeout, two hours by default.
			if errors.Is(err, tiering.ErrMigrationRoleGated) {
				gated, role := h.tieringManager.MigrationGate()
				h.logger.Warn().Bool("gated", gated).Str("role", role).Str("database", name).
					Msg("Database deletion rejected: this node may not mutate the tiered store")
				return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{
					"error": "database deletion rejected: node role " + strconv.Quote(role) +
						" is not primary writer; route the request to the primary writer",
					"role": role,
				})
			}
			if errors.Is(err, tiering.ErrScanRunning) {
				return c.Status(fiber.StatusConflict).JSON(fiber.Map{
					"error": "database deletion rejected: a tier scan is running and holds the tier lifecycle; retry after it finishes (bounded by tiered_storage.scan_timeout)",
				})
			}
			return c.Status(fiber.StatusConflict).JSON(fiber.Map{
				"error": "database deletion rejected: a tier migration cycle is running; retry when it finishes",
			})
		}
		defer release()
	}

	ctx, cancel := h.storageContext(c, h.requestTimeout)
	defer func() { cancel() }()

	if err := databaseSpellingError(h.storage, name); err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"error": err.Error()})
	}

	// Check if database exists
	exists, err := h.databaseExists(ctx, name)
	if err != nil {
		h.logger.Error().Err(err).Str("database", name).Msg("Failed to check if database exists")
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"error": "Failed to check database",
		})
	}

	if !exists {
		// Converge re-runs (#639 item 3): a previous DELETE may have removed
		// the files then crashed before catalog cleanup. Best-effort here so
		// repeating the DELETE clears the residue; the 404 contract stands.
		// That residue includes the empty directories an earlier version's
		// delete left on local storage, which keep the database listed (#1425).
		icebergErr := h.dropIcebergCatalog(ctx, name)
		h.noticeIcebergDatabaseDropped(ctx, name)
		removeEmptyDirectories(ctx, h.storage, name, h.logger)
		removeDatabaseStateDirectories(ctx, h.storage, name, h.logger)
		notFound := fiber.Map{
			"error": "Database '" + name + "' not found",
		}
		if icebergErr != nil {
			// A repeat after a drop that could not run (#1789), refused
			// again: still a 404, since there is no such database, with what
			// is left of it.
			notFound["iceberg_cleanup"] = "pending: the database's Iceberg tables were not dropped (" + icebergErr.Error() +
				"); repeat the DELETE to drop them"
		}
		return c.Status(fiber.StatusNotFound).JSON(notFound)
	}

	// Rows acknowledged before the deletion and not in a file yet are flushed
	// first, so they go with it. With stream takeover on, it is recorded in
	// the cluster: rows of the database acknowledged before it that reach a
	// file later are dropped (#1207 d1).
	marks, err := flushBeforeDelete(ctx, h.flusher, name, "")
	if err != nil {
		c.Set(fiber.HeaderRetryAfter, "30")
		return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{
			"error": "database deletion rejected: " + err.Error() + "; retry shortly",
		})
	}
	// In shared storage the other nodes flush their buffered rows of the
	// database first (#1265), under a deadline of their own: the request's
	// storage deadline is spent by the local flush.
	fctx, fcancel := h.storageContext(c, deletePeerFlushBudget)
	unflushed, err := flushPeersBeforeDelete(fctx, h.coordinator, name, "", c.QueryBool("allow_unreachable"))
	fcancel()
	if err != nil {
		c.Set(fiber.HeaderRetryAfter, "30")
		body := fiber.Map{"error": "database deletion rejected: " + err.Error()}
		if len(unflushed) > 0 {
			body["unflushed_nodes"] = unflushed
		}
		return c.Status(fiber.StatusServiceUnavailable).JSON(body)
	}
	// The local flush may have spent the storage deadline: a new one from here.
	cancel()
	ctx, cancel = h.storageContext(c, h.requestTimeout)
	// Before anything changes: another writer's flush still on its way to the
	// manifest, deleted now, would be registered after it is gone (#1265). A
	// retry finds it registered.
	preListed, fresh, err := h.peerFlushesInFlight(ctx, name)
	if err != nil {
		h.logger.Error().Err(err).Str("database", name).Msg("Failed to list database files")
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"error": "Failed to list database files",
		})
	}
	if len(fresh) > 0 {
		c.Set(fiber.HeaderRetryAfter, "5")
		return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{
			"error": fmt.Sprintf("database deletion not run: %d file(s) another writer flushed are not registered in the cluster manifest yet (first: %s); retry shortly", len(fresh), fresh[0]),
		})
	}
	var recordID uint64
	if rec := recorderOf(h.coordinator); rec != nil {
		if recordID, err = rec.RecordDelete(ctx, name, "", "", marks); err != nil {
			c.Set(fiber.HeaderRetryAfter, "30")
			return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{
				"error": "database deletion not run: recording it in the cluster failed or could not be confirmed (" + err.Error() + "); it may already apply to rows replayed later; retry to run it",
			})
		}
	}
	if h.pending != nil {
		// Before any file is removed: an entry left pending would settle as
		// lost once its file is gone, and stay claimable.
		if err := h.pending.WithdrawDatabase(ctx, name, recordID); err != nil {
			c.Set(fiber.HeaderRetryAfter, "30")
			return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{
				"error": "database deletion not run: pending file registrations could not be withdrawn (" + err.Error() + "); retry shortly",
			})
		}
	}

	// List all files in the database
	files, err := h.storage.List(ctx, name+"/")
	if err != nil {
		h.logger.Error().Err(err).Str("database", name).Msg("Failed to list database files")
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"error": "Failed to list database files",
		})
	}
	files = h.withoutLateFlushes(ctx, name, files, preListed)
	if h.icebergDropper != nil {
		// A colocated Iceberg table's metadata sits in the measurement's own
		// directory (#1676). DropDatabase removes it after writing its drop
		// markers; deleting it here first would leave another node's catalog
		// row pointing at metadata that is gone with no marker to say why
		// (#1611). It is never in the cluster manifest, so leaving it out of
		// the manifest deletes changes nothing there either.
		kept := files[:0]
		for _, f := range files {
			if !h.icebergDropper.OwnsMetadataKey(f) {
				kept = append(kept, f)
			}
		}
		files = kept
	}
	var manifestEntries []*raft.FileEntry
	if h.coordinator != nil && h.tieringManager == nil {
		// The snapshot below is this node's FSM, which can trail the leader;
		// catch up first so registrations other writers just committed are
		// included. A failure is logged, not fatal: the manifest batches
		// below go through the leader and fail on their own if it is gone.
		if err := h.coordinator.SyncManifest(ctx); err != nil {
			h.logger.Warn().Err(err).Str("database", name).Msg("Could not sync the manifest before deleting the database; using this node's view")
		}
		manifestEntries = h.coordinator.GetFileManifestByDatabase(name)
	}
	// Deletion can make many independent storage and Raft calls. Scale the
	// overall deadline with the local and manifest file counts so a large
	// database is not abandoned after the same fixed timeout as a small one.
	cancel()
	ctx, cancel = h.storageContext(c, h.requestTimeout*time.Duration(len(files)+len(manifestEntries)+2))
	if h.onSpokeNamespaceRemoved != nil {
		// Before the manifest and storage removals (#687 ordering): a delete
		// that fails after this leaves receipts saying removed over files
		// that still exist, which reconcile answers "present" either way.
		if err := h.onSpokeNamespaceRemoved(ctx, name); err != nil {
			h.logger.Error().Err(err).Str("database", name).Msg("Failed to mark edge-sync receipts removed; database not deleted")
			return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
				"error": "Failed to prepare database deletion",
			})
		}
	}
	if h.tieringManager != nil {
		// #1091: the tiering manager removes the manifest entries itself
		// (hot listing plus manifest snapshot, chunked, edge-sync spoke paths
		// skipped) before any hot file is deleted.
		if err := h.tieringManager.PrepareDatabaseDelete(ctx, name, files); err != nil {
			h.logger.Error().Err(err).Str("database", name).Msg("Failed to remove database files from the cluster manifest")
			return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
				"error": "Failed to prepare database deletion",
			})
		}
	} else if err := h.deleteDatabaseManifestEntries(ctx, name, files, manifestEntries); err != nil {
		// #1094: a cluster without tiering has no tiering manager, so the
		// manifest entries are removed here, with the same rules.
		h.logger.Error().Err(err).Str("database", name).Msg("Failed to remove database files from the cluster manifest")
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"error": "Failed to prepare database deletion",
		})
	}

	// Delete all files
	deletedCount := 0
	var deleteErrors []string
	var hotDeleted []string
	var hotFailed []string
	coldDeletedCount := 0

	// Try batch delete if available, fall back to individual deletes
	deleteIndividually := true
	if batchDeleter, ok := h.storage.(storage.BatchDeleter); ok && len(files) > 0 {
		if err := batchDeleter.DeleteBatch(ctx, files); err != nil {
			h.logger.Warn().Err(err).Str("database", name).Msg("Batch delete failed, falling back to individual deletes")
		} else {
			deletedCount = len(files)
			hotDeleted = append(hotDeleted, files...)
			deleteIndividually = false
		}
	}
	if deleteIndividually {
		for _, file := range files {
			if err := h.storage.Delete(ctx, file); err != nil {
				h.logger.Warn().Err(err).Str("file", file).Msg("Failed to delete file")
				deleteErrors = append(deleteErrors, file+": "+err.Error())
				hotFailed = append(hotFailed, file)
			} else {
				deletedCount++
				hotDeleted = append(hotDeleted, file)
			}
		}
	}
	if h.tieringManager != nil {
		coldDeleted, errs := h.tieringManager.CleanupDatabaseDelete(ctx, name, hotDeleted, hotFailed)
		coldDeletedCount = coldDeleted
		deletedCount += coldDeleted
		for _, err := range errs {
			deleteErrors = append(deleteErrors, err.Error())
		}
	}

	// Reclaim staged partials under this prefix. They are invisible to List by
	// design (#744), so nothing else would find them, and a leftover one also
	// keeps the directory non-empty so RemoveDirectory below fails. The
	// common source is an upload that failed after staging bytes, whose final
	// key never existed, so the loop above never saw it.
	deletedCount += reclaimStagedPartials(ctx, h.storage, name+"/", h.logger)
	if h.fieldSchema != nil && len(deleteErrors) == 0 {
		// Best effort: a leftover anchor is inert (its measurement has no
		// files) and is overwritten by the next ingest into a database of
		// the same name.
		if err := h.fieldSchema.DeleteDatabase(ctx, name); err != nil {
			h.logger.Warn().Err(err).Str("database", name).Msg("Failed to delete field schema anchors with the database")
		}
	}
	if f, ok := h.flusher.(interface{ ForgetDatabase(string) }); ok && len(deleteErrors) == 0 {
		// Column types remembered for the deleted database's measurements
		// (#2013) must not apply to a new database of the same name.
		f.ForgetDatabase(name)
	}

	// Out of the cluster registry (#1988) before the marker goes, as the
	// manifest before storage: an entry that fails to go keeps the marker,
	// and a retry finds the database and finishes. In the registry the
	// database is gone from every node, a marker an earlier primary keeps
	// included.
	if len(deleteErrors) == 0 && h.registry != nil && h.registry.DatabaseRegistryActive() {
		if err := h.registry.UnregisterDatabase(ctx, name); err != nil {
			h.logger.Warn().Err(err).Str("database", name).Msg("Failed to remove the database from the cluster registry; its marker is kept, retry the delete")
			deleteErrors = append(deleteErrors, "cluster database registry: "+err.Error())
		}
	}

	// Also delete the .arc-database marker file (not included in List due to hidden file filter)
	markerPath := name + "/.arc-database"
	if len(deleteErrors) == 0 {
		if err := h.storage.Delete(ctx, markerPath); err != nil {
			h.logger.Warn().Err(err).Str("path", markerPath).Msg("Failed to delete database marker file")
			deleteErrors = append(deleteErrors, markerPath+": "+err.Error())
		} else {
			deletedCount++
			h.logger.Debug().Str("path", markerPath).Msg("Deleted database marker file")
		}
	}

	// Everything List, ListStaged and the marker cover is gone now, so a file
	// still under the prefix is one no listing addresses: a partial whose key
	// the contract refuses (#772), or OS debris. It keeps the database visible
	// and nothing else will ever name it, so name it here, once, at a level an
	// operator sees. Not deleted: a committed object can share this shape.
	if ul, ok := h.storage.(storage.UnusableLister); ok {
		if left, err := ul.ListUnusable(ctx, name+"/"); err != nil {
			h.logger.Warn().Err(err).Str("database", name).Msg("Could not check for unaddressable files left by the dropped database")
		} else if len(left) > 0 {
			n := min(len(left), 10)
			paths := make([]string, 0, n)
			for _, u := range left[:n] {
				paths = append(paths, u.Path)
			}
			h.logger.Warn().Str("database", name).Int("files", len(left)).Strs("paths", paths).
				Msg("Dropped database left files no listing addresses; they keep its directories and must be removed by hand")
		}
	}

	// Remove the directory tree the deleted files leave behind on local
	// storage (#1425). An object store's prefixes cannot be removed through
	// the backend; the listings leave out a database with nothing in it.
	removeEmptyDirectories(ctx, h.storage, name, h.logger)
	// And the empty directories its anchors and compaction manifests leave
	// under the reserved roots. After a partial failure the anchors are kept
	// (above), so their directory is not empty and stays.
	removeDatabaseStateDirectories(ctx, h.storage, name, h.logger)

	// Cached pruned path lists may name the removed files, partial or not.
	if h.onFilesRemoved != nil {
		h.onFilesRemoved()
	}
	// A delete that stops part-way returns below without dropping the
	// catalog, leaving the export's tables naming what it removed; the
	// scheduler maps the database's directory onto them (#1727). A delete
	// that completes drops the tables below: no request then, since there is
	// nothing left to reconcile.
	if len(deleteErrors) > 0 && h.onPathsChanged != nil {
		h.onPathsChanged([]string{name + "/"})
	}

	if len(deleteErrors) > 0 {
		h.logger.Error().
			Str("database", name).
			Int("deleted", deletedCount).
			Int("errors", len(deleteErrors)).
			Msg("Partial database deletion")

		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"error":         "Partial deletion - some files could not be deleted",
			"deleted_count": deletedCount,
			"errors":        deleteErrors,
		})
	}

	// Iceberg catalog cleanup AFTER file deletion (#639 item 3): an export
	// that starts after the drop then lists a database with no files. The
	// drop waits for the exports of the database's tables that are running
	// and none starts until it is done (#1789). A failure does not fail the
	// request, since the files are already deleted, but the response says the
	// tables are still there and that repeating the DELETE drops them.
	//
	// Now reached only on a fully successful deletion. A partial failure keeps
	// the database -- marker, anchors and catalog -- so the retry finds it and
	// finishes the job, rather than stranding a catalog entry for a database
	// whose files are half gone.
	icebergErr := h.dropIcebergCatalog(ctx, name)
	h.noticeIcebergDatabaseDropped(ctx, name)
	// The colocated Iceberg metadata DropDatabase just removed kept its
	// measurement directories, and so the database, listed (#1676, #1425).
	if h.icebergDropper != nil {
		removeEmptyDirectories(ctx, h.storage, name, h.logger)
	}

	h.logger.Info().
		Str("database", name).
		Int("files_deleted", deletedCount).
		Msg("Deleted database")

	resp := fiber.Map{
		"message":       "Database '" + name + "' deleted successfully",
		"files_deleted": deletedCount,
		// Broken out because a single total cannot distinguish a hot sweep
		// from a cold one, and the cold half is the expensive, irreversible
		// part an operator wants to see (#1091).
		"hot_files_deleted":  len(hotDeleted),
		"cold_files_deleted": coldDeletedCount,
	}
	if len(unflushed) > 0 {
		// allow_unreachable: the rows these nodes hold were left.
		resp["unflushed_nodes"] = unflushed
	}
	if icebergErr != nil {
		// The data is deleted; the database's Iceberg tables are not.
		resp["iceberg_cleanup"] = "pending: the database's Iceberg tables were not dropped (" + icebergErr.Error() +
			"); repeat the DELETE to drop them"
	}
	return c.JSON(resp)
}

// deletePeerFlushBudget bounds the flush a database deletion asks of the
// other nodes in shared storage (#1265): their flush, then the registration
// of what they flushed.
var deletePeerFlushBudget = 90 * time.Second

// databaseFileHolder is the registration outbox's view of a file it holds.
type databaseFileHolder interface {
	HoldsRegistration(path string) bool
}

// unregisteredFlush reports a Parquet file of a shared object store no
// manifest entry covers, no compaction owns, and younger than
// unregisteredFreshAge: a writer's flush its outbox may register without
// looking at it again (#1265).
func (h *DatabasesHandler) unregisteredFlush(ctx context.Context, path string) bool {
	if !strings.HasSuffix(strings.ToLower(path), ".parquet") {
		return false
	}
	if reg, ok := h.coordinator.(interface {
		GetFileEntry(path string) (*raft.FileEntry, bool)
	}); ok {
		if _, listed := reg.GetFileEntry(path); listed {
			return false
		}
	}
	if so, ok := h.coordinator.(interface{ CompactionOwns(path string) bool }); ok && so.CompactionOwns(path) {
		return false
	}
	age, known := objectAge(ctx, h.storage, path)
	return known && age < unregisteredFreshAge
}

// peerFlushesInFlight lists the database in shared storage (nil elsewhere)
// and returns, of what it lists, the files another writer flushed that are
// not registered yet. This node's own pending files are not among them: the
// deletion withdraws those.
func (h *DatabasesHandler) peerFlushesInFlight(ctx context.Context, name string) (listed map[string]bool, fresh []string, err error) {
	if !peerFlushOn(h.coordinator) || !sharedManifest(h.coordinator) {
		return nil, nil, nil
	}
	if err := h.coordinator.SyncManifest(ctx); err != nil {
		h.logger.Warn().Err(err).Str("database", name).Msg("Could not sync the manifest before checking for unregistered files; using this node's view")
	}
	files, err := h.storage.List(ctx, name+"/")
	if err != nil {
		return nil, nil, err
	}
	holder, _ := h.pending.(databaseFileHolder)
	listed = make(map[string]bool, len(files))
	for _, f := range files {
		listed[f] = true
		if holder != nil && holder.HoldsRegistration(f) {
			continue
		}
		if h.unregisteredFlush(ctx, f) {
			fresh = append(fresh, f)
		}
	}
	return listed, fresh, nil
}

// withoutLateFlushes leaves out of the deletion the unregistered flushes
// that appeared since peerFlushesInFlight listed the database: rows written
// while it ran, whose writer would register the file after it is gone.
func (h *DatabasesHandler) withoutLateFlushes(ctx context.Context, name string, files []string, listed map[string]bool) []string {
	if listed == nil {
		return files
	}
	kept := files[:0:0]
	var late []string
	for _, f := range files {
		if !listed[f] && h.unregisteredFlush(ctx, f) {
			late = append(late, f)
			continue
		}
		kept = append(kept, f)
	}
	if len(late) > 0 {
		h.logger.Warn().Str("database", name).Int("files", len(late)).Strs("sample", late[:min(len(late), 5)]).
			Msg("Database deletion left files flushed while it ran and not registered yet; they hold rows written during the deletion")
	}
	return kept
}

// Helper functions

// isSafeStoragePathSegment reports whether name can be used as one segment of a
// storage key by an API caller.
//
// The storage half is storage.ValidateKeySegment, the contract every Backend
// enforces, rather than a private re-spelling of it (#746). Only the
// leading-dot rule is local, and it stays local deliberately: it is an API
// visibility rule, not a property of the key contract. Arc's own storage root
// holds dot-prefixed entries (`.arc-database` markers, and the query layer's
// `.arc-invalid-quoted-identifier` sentinel), so the storage layer must keep
// accepting them while the API declines to name them.
//
// Deliberately looser than isValidDatabaseName, which governs what a NEW
// database may be called. Directories already in the storage root were not all
// created through that route: an edge-sync hub writes each spoke's namespace
// there, and validateSpokeID permits a leading digit, interior dots and up to
// 128 bytes. Those directories are listed by GET /api/v1/databases, so gating
// the per-name routes on the create-time rule would return 400 for something
// the list endpoint just reported.
//
// Note this carries no glob rule. A caller whose name reaches a DuckDB path
// needs storage.ValidateGlobSafe as well; see handleDelete.
func isSafeStoragePathSegment(name string) bool {
	if strings.HasPrefix(name, ".") {
		return false
	}
	return storage.ValidateKeySegment(name) == nil
}

func isValidDatabaseName(name string) bool {
	n := len(name)
	if n == 0 || n > 64 {
		return false
	}
	// First char must be a letter
	c := name[0]
	if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')) {
		return false
	}
	// Remaining chars: alphanumeric, underscore, hyphen
	for i := 1; i < n; i++ {
		c = name[i]
		if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '-') {
			return false
		}
	}
	return true
}

func (h *DatabasesHandler) listDatabases(ctx context.Context) ([]string, error) {
	var databases []string

	// A store that does not exist yet reads as "no databases", not as a 500.
	// Most S3-compatible stores create the bucket on the first authenticated
	// write, so a fresh deployment queried before its first write is in a
	// state that heals itself (#945). This is one of the four read paths that
	// opt into that leniency; every other consumer of these listings still
	// sees the error, because a missing store must not read as "verified
	// empty" to anything that decides from it. See storage.ErrStoreNotFound.
	if lister, ok := h.storage.(storage.DirectoryLister); ok {
		dirs, err := lister.ListDirectories(ctx, "")
		if err != nil && !storage.IsStoreNotFound(err) {
			return nil, err
		}
		databases = dirs
	} else {
		// Fall back to List and extract unique top-level directories
		files, err := h.storage.List(ctx, "")
		if err != nil && !storage.IsStoreNotFound(err) {
			return nil, err
		}
		databases = extractTopLevelDirs(files)
	}

	// Filter out hidden directories and sort
	filtered := make([]string, 0, len(databases))
	for _, db := range databases {
		if !strings.HasPrefix(db, ".") && !strings.HasPrefix(db, "_") && !h.isWarehouseDir(db) {
			filtered = append(filtered, db)
		}
	}
	sort.Strings(filtered)

	return filtered, nil
}

// listDatabasesWithMeasurementCounts returns all databases with their measurement counts
// using minimal storage calls instead of N+1 calls.
// Strategy: Get list of databases first (1 call), then get all files (1 call) to count measurements.
// Also checks tiering metadata for databases that may only have data in cold storage.
//
// visible, when non-nil, drops the databases the caller may not see before
// anything else is asked of storage about them (#1562); count, when non-nil,
// replaces len(measurements) for each database shown.
func (h *DatabasesHandler) listDatabasesWithMeasurementCounts(ctx context.Context, visible func(string) bool, count func(db string, names []string) int) ([]DatabaseInfo, error) {
	// First, get list of all databases from hot tier (includes empty databases with just .arc-database marker)
	databases, err := h.listDatabases(ctx)
	if err != nil {
		return nil, err
	}

	// Build a map of database -> set of measurements from files
	dbMeasurements := make(map[string]map[string]bool)
	// hasContent marks the databases known to hold something: a hot file or
	// a cold-tier row. The rest were found only as directories, which a
	// deleted database leaves behind on a store that keeps empty prefixes
	// (#1425), and are listed only if databaseExists says so.
	hasContent := make(map[string]bool)

	// Initialize all known databases from hot tier (some may be empty)
	for _, db := range databases {
		dbMeasurements[db] = make(map[string]bool)
	}

	// Also check tiering metadata for cold-only databases
	if h.tieringManager != nil {
		metadata := h.tieringManager.GetMetadata()
		if metadata != nil {
			coldDatabases, err := metadata.GetAllDatabases(ctx)
			if err != nil {
				h.logger.Warn().Err(err).Msg("Failed to get databases from tiering metadata")
			} else {
				// Add any databases that only exist in cold tier
				for _, db := range coldDatabases {
					if h.isWarehouseDir(db) {
						continue // not a database, as listDatabases (#1626)
					}
					if dbMeasurements[db] == nil {
						dbMeasurements[db] = make(map[string]bool)
					}
					hasContent[db] = true
				}
			}
		}
	}

	// Databases in the cluster registry (#1988): created on another node,
	// or with no files yet. Before the visible filter, like every name.
	if h.registry != nil {
		for _, db := range h.registry.RegisteredDatabases() {
			if storage.IsReservedRootDir(db) || h.isWarehouseDir(db) {
				continue
			}
			if dbMeasurements[db] == nil {
				dbMeasurements[db] = make(map[string]bool)
			}
			hasContent[db] = true
		}
	}

	if visible != nil {
		for db := range dbMeasurements {
			if !visible(db) {
				delete(dbMeasurements, db)
			}
		}
	}

	// If no databases at all, return empty
	if len(dbMeasurements) == 0 {
		return []DatabaseInfo{}, nil
	}

	// Single storage call to get all files for measurement counting (hot tier)
	files, err := h.storage.List(ctx, "")
	if err != nil {
		return nil, err
	}

	// Count measurements from hot tier files
	for _, file := range files {
		parts := strings.SplitN(file, "/", 3)
		if len(parts) < 2 {
			continue
		}

		db := parts[0]
		measurement := parts[1]

		// Skip if not a known database (shouldn't happen, but be safe)
		if dbMeasurements[db] == nil {
			continue
		}
		hasContent[db] = true

		// Skip hidden measurements (like .arc-database marker), and the
		// directory a nested Iceberg warehouse occupies (#1626).
		if strings.HasPrefix(measurement, ".") || strings.HasPrefix(measurement, "_") || h.isWarehouseMeasurement(db, measurement) {
			continue
		}

		dbMeasurements[db][measurement] = true
	}

	// A database found only as a directory is listed if it exists by the
	// rule GET answers with: its marker, a cold-tier row, or (in a cluster) a
	// manifest entry. Otherwise it is what a delete left behind, which GET
	// answers 404 for and the list must not show (#1425). Only these
	// databases cost a check; one with a file or a cold row costs nothing.
	// On a store that keeps empty prefixes every deleted database stays one
	// of these, so they are checked concurrently, as SHOW DATABASES does.
	unchecked := make([]string, 0)
	for db := range dbMeasurements {
		if !hasContent[db] {
			unchecked = append(unchecked, db)
		}
	}
	for db, exists := range checkDatabases(unchecked, func(db string) (bool, error) {
		exists, err := h.databaseExists(ctx, db)
		if err != nil {
			// Listed, as before this check: a failed check is not an absence.
			h.logger.Warn().Err(err).Str("database", db).Msg("Failed to check whether a database with no files exists; listing it")
			return true, nil
		}
		return exists, nil
	}) {
		if !exists {
			delete(dbMeasurements, db)
		}
	}

	// Also get measurements from tiering metadata (for cold-only measurements)
	if h.tieringManager != nil {
		metadata := h.tieringManager.GetMetadata()
		if metadata != nil {
			for db := range dbMeasurements {
				coldMeasurements, err := metadata.GetMeasurementsByDatabase(ctx, db)
				if err != nil {
					h.logger.Warn().Err(err).Str("database", db).Msg("Failed to get measurements from tiering metadata")
					continue
				}
				for _, m := range coldMeasurements {
					if !strings.HasPrefix(m, ".") && !strings.HasPrefix(m, "_") && !h.isWarehouseMeasurement(db, m) {
						dbMeasurements[db][m] = true
					}
				}
			}
		}
	}

	// Convert to sorted list of DatabaseInfo
	sortedDatabases := make([]string, 0, len(dbMeasurements))
	for db := range dbMeasurements {
		sortedDatabases = append(sortedDatabases, db)
	}
	sort.Strings(sortedDatabases)

	result := make([]DatabaseInfo, 0, len(sortedDatabases))
	for _, db := range sortedDatabases {
		n := len(dbMeasurements[db])
		if count != nil {
			names := make([]string, 0, n)
			for m := range dbMeasurements[db] {
				names = append(names, m)
			}
			n = count(db, names)
		}
		result = append(result, DatabaseInfo{
			Name:             db,
			MeasurementCount: n,
		})
	}

	return result, nil
}

func (h *DatabasesHandler) listMeasurements(ctx context.Context, database string) ([]string, error) {
	// Use a set to deduplicate measurements from hot and cold tiers
	measurementSet := make(map[string]bool)

	// Get measurements from hot tier. A store that does not exist yet
	// contributes nothing rather than failing the request, as listDatabases
	// does and for the same reason (#945, storage.ErrStoreNotFound); the
	// tiering metadata below still gets its say, so a cold-only measurement
	// is still listed.
	if lister, ok := h.storage.(storage.DirectoryLister); ok {
		dirs, err := lister.ListDirectories(ctx, database+"/")
		if err != nil && !storage.IsStoreNotFound(err) {
			return nil, err
		}
		for _, m := range dirs {
			measurementSet[m] = true
		}
	} else {
		// Fall back to List and extract unique subdirectories
		files, err := h.storage.List(ctx, database+"/")
		if err != nil && !storage.IsStoreNotFound(err) {
			return nil, err
		}
		for _, m := range extractSubdirectories(files, database) {
			measurementSet[m] = true
		}
	}

	// Also get measurements from tiering metadata (for cold-only measurements)
	if h.tieringManager != nil {
		metadata := h.tieringManager.GetMetadata()
		if metadata != nil {
			coldMeasurements, err := metadata.GetMeasurementsByDatabase(ctx, database)
			if err != nil {
				h.logger.Warn().Err(err).Str("database", database).Msg("Failed to get measurements from tiering metadata")
			} else {
				for _, m := range coldMeasurements {
					measurementSet[m] = true
				}
			}
		}
	}

	// Filter out hidden directories and sort
	filtered := make([]string, 0, len(measurementSet))
	for m := range measurementSet {
		if !strings.HasPrefix(m, ".") && !strings.HasPrefix(m, "_") && !h.isWarehouseMeasurement(database, m) {
			filtered = append(filtered, m)
		}
	}
	sort.Strings(filtered)

	return filtered, nil
}

// databaseSpellingError refuses a database name that exists in storage under
// another spelling on a volume that folds names (#1509). Checked before
// databaseExists, whose marker lookup would follow the fold: a delete would
// otherwise flush, record and withdraw under the requested spelling before
// its listing refused it.
func databaseSpellingError(backend storage.Backend, name string) error {
	g, ok := backend.(storage.NameSpellingGuard)
	if !ok {
		return nil
	}
	if err := g.CheckNameSpelling(name); storage.IsNameSpellingError(err) {
		return err
	}
	return nil
}

func (h *DatabasesHandler) databaseExists(ctx context.Context, name string) (bool, error) {
	// In a cluster the database registry answers first, from memory (#1988):
	// a database registered with no files yet, on any node.
	if h.registry != nil && h.registry.DatabaseRegistered(name) {
		return true, nil
	}
	// Once the registry decides (storage per node, backfilled), a marker is
	// not a database: an earlier primary's marker, left on its own disk by a
	// delete that ran elsewhere, must not bring one back. The files still
	// are: a database written by ingest has no marker and no entry.
	if h.registry != nil && h.registry.DatabaseRegistryDecides() {
		return h.databaseHasContent(ctx, name)
	}
	// Optimized: Check for database marker file directly instead of listing all databases.
	// A database exists if it has a .arc-database marker file OR has any content.
	//
	// A bucket that does not exist yet (most S3-compatible stores create it
	// on the first write) holds neither a marker nor content, so a missing
	// store reads as "no such database" rather than failing the request: the
	// first write after a create is what makes the bucket (#945, #1242).
	markerPath := name + "/.arc-database"
	exists, err := h.storage.Exists(ctx, markerPath)
	if err != nil && !storage.IsStoreNotFound(err) {
		return false, err
	}
	if exists {
		return true, nil
	}

	return h.databaseHasContent(ctx, name)
}

// ErrDatabaseNotFound and ErrInvalidDatabaseName are CheckDatabase's
// answers, so a caller keeps the database routes' statuses: 404 and 400.
var (
	ErrDatabaseNotFound    = errors.New("database not found")
	ErrInvalidDatabaseName = errors.New("invalid database name")
)

// CheckDatabase reports whether a database exists by the rule GET
// /api/v1/databases/:name answers with, in its order (#1626):
//   - ErrInvalidDatabaseName: not a safe storage segment (GET: 400);
//   - the storage name-spelling error, as is (GET: 400 with its text, #1509);
//   - ErrDatabaseNotFound: a reserved root directory, an Iceberg warehouse
//     directory, or no marker, file, cold-tier row or manifest entry (404);
//   - any other error: the check itself failed (500).
//
// On a cluster with the database registry (#1988) a database created on
// another node is found too; without it (a node on an older build in the
// cluster), a database with no files is a marker on the writer's disk,
// which a reader or compactor does not see.
func (h *DatabasesHandler) CheckDatabase(ctx context.Context, name string) error {
	if !isSafeStoragePathSegment(name) {
		return ErrInvalidDatabaseName
	}
	if storage.IsReservedRootDir(name) || h.isWarehouseDir(name) {
		return ErrDatabaseNotFound
	}
	if err := databaseSpellingError(h.storage, name); err != nil {
		return err
	}
	exists, err := h.databaseExists(ctx, name)
	if err != nil {
		return fmt.Errorf("check database %q: %w", name, err)
	}
	if !exists {
		return ErrDatabaseNotFound
	}
	return nil
}

// databaseHasHotFiles reports whether the backend holds a listable file under
// the database, stopping at the first (storage.PrefixProber) where the backend
// can. A store that does not exist yet holds none (#945).
func databaseHasHotFiles(ctx context.Context, backend storage.Backend, name string) (bool, error) {
	if pp, ok := backend.(storage.PrefixProber); ok {
		hit, err := pp.HasObjectsUnderPrefix(ctx, name+"/")
		if err != nil && !storage.IsStoreNotFound(err) {
			return false, err
		}
		return hit, nil
	}
	files, err := backend.List(ctx, name+"/")
	if err != nil && !storage.IsStoreNotFound(err) {
		return false, err
	}
	return len(files) > 0, nil
}

// databaseHasContent reports whether the database holds anything: a hot file,
// a cold-tier row, or (in a cluster) a manifest entry. Its directories do not
// count: a store that keeps empty prefixes (SeaweedFS) keeps a deleted
// database's (#1425). A database written by ingest has no marker, so this is
// how most databases are found.
func (h *DatabasesHandler) databaseHasContent(ctx context.Context, name string) (bool, error) {
	// The first file answers: a database can hold millions, and listing them
	// all to ask whether there is one was the cost of every GET of a
	// database without a marker.
	found, err := databaseHasHotFiles(ctx, h.storage, name)
	if err != nil {
		return false, err
	}
	if found {
		return true, nil
	}
	if h.tieringManager != nil {
		hasRows, err := h.tieringManager.DatabaseHasTierRows(ctx, name)
		if err != nil || hasRows {
			return hasRows, err
		}
	}
	// A cluster node may hold none of the database's files locally while the
	// manifest still lists them on peers (#1094).
	return h.coordinator != nil && manifestHasDatabasePath(name, h.coordinator.GetFileManifestByDatabase(name)), nil
}

// manifestHasDatabasePath reports whether any manifest entry's path is under
// the database, by the rule databaseManifestPaths applies, stopping at the
// first: a database can have millions of entries.
func manifestHasDatabasePath(database string, entries []*raft.FileEntry) bool {
	prefix := database + "/"
	for _, entry := range entries {
		if entry != nil && strings.HasPrefix(entry.Path, prefix) {
			return true
		}
	}
	return false
}

// databaseCheckParallelism bounds the per-database storage checks of the
// database listings (GET /api/v1/databases, SHOW DATABASES).
const databaseCheckParallelism = 16

// checkDatabases runs check for each database, databaseCheckParallelism at a
// time, and returns its answers. check reports a failure its own way and
// answers what the caller should do with the database.
func checkDatabases(dbs []string, check func(string) (bool, error)) map[string]bool {
	answers := make([]bool, len(dbs))
	var g errgroup.Group
	g.SetLimit(databaseCheckParallelism)
	for i, db := range dbs {
		g.Go(func() error {
			ok, err := check(db)
			answers[i] = ok
			return err
		})
	}
	_ = g.Wait()
	out := make(map[string]bool, len(dbs))
	for i, db := range dbs {
		out[db] = answers[i]
	}
	return out
}

// databaseManifestPaths returns the manifest paths that belong to the database
// by path, sorted and de-duplicated. The manifest indexes entries by their
// Database FIELD, which for an edge-sync hub is the spoke's own database name
// while the path is namespaced {spoke}/{db}/... (internal/edgesync/receive.go).
// Those entries belong to the spoke and are skipped, as the tiering manager's
// PrepareDatabaseDelete skips them: proposing them would unlink a spoke's
// files on every node.
func (h *DatabasesHandler) databaseManifestPaths(database string, entries []*raft.FileEntry) []string {
	prefix := database + "/"
	paths := make([]string, 0, len(entries))
	seen := make(map[string]struct{}, len(entries))
	for _, entry := range entries {
		if entry == nil || !strings.HasPrefix(entry.Path, prefix) {
			continue
		}
		if _, ok := seen[entry.Path]; ok {
			continue
		}
		seen[entry.Path] = struct{}{}
		paths = append(paths, entry.Path)
	}
	sort.Strings(paths)
	return paths
}

// deleteDatabaseManifestEntries removes the Raft manifest entries in bounded
// batches before any local file is deleted. Raft records each successful
// batch; on failure the caller stops so a retry can continue from the
// remaining entries while the local copies are still available.
func (h *DatabasesHandler) deleteDatabaseManifestEntries(ctx context.Context, database string, localFiles []string, entries []*raft.FileEntry) error {
	if h.coordinator == nil {
		return nil
	}
	// The local listing joins the manifest snapshot, as in the tiering
	// manager's PrepareDatabaseDelete: a file this node holds may be
	// registered under another Database field (an edge-sync hub indexes a
	// spoke's files by the spoke's own database name), or not yet registered.
	paths := h.databaseManifestPaths(database, entries)
	seen := make(map[string]struct{}, len(paths))
	for _, p := range paths {
		seen[p] = struct{}{}
	}
	for _, p := range localFiles {
		if _, ok := seen[p]; !ok && strings.HasPrefix(p, database+"/") {
			seen[p] = struct{}{}
			paths = append(paths, p)
		}
	}
	sort.Strings(paths)

	for start := 0; start < len(paths); start += databaseDeleteManifestChunkSize {
		end := min(start+databaseDeleteManifestChunkSize, len(paths))
		ops := make([]raft.BatchFileOp, 0, end-start)
		for _, path := range paths[start:end] {
			payload, err := json.Marshal(raft.DeleteFilePayload{Path: path, Reason: databaseDeleteManifestReason})
			if err != nil {
				return fmt.Errorf("marshal manifest delete for %q: %w", path, err)
			}
			ops = append(ops, raft.BatchFileOp{Type: raft.CommandDeleteFile, Payload: payload})
		}
		err := tiering.RetryTransient(ctx, 4, time.Second, func() error {
			return h.coordinator.BatchFileOpsInManifestContext(ctx, ops)
		}, cluster.IsTransientLeaderError)
		if err != nil {
			return fmt.Errorf("delete manifest batch %d-%d: %w", start, end, err)
		}
	}
	return nil
}

func extractTopLevelDirs(files []string) []string {
	dirSet := make(map[string]bool)
	for _, file := range files {
		parts := strings.SplitN(file, "/", 2)
		if len(parts) > 0 && parts[0] != "" {
			dirSet[parts[0]] = true
		}
	}

	dirs := make([]string, 0, len(dirSet))
	for dir := range dirSet {
		dirs = append(dirs, dir)
	}
	return dirs
}

func extractSubdirectories(files []string, prefix string) []string {
	dirSet := make(map[string]bool)
	prefixWithSlash := prefix + "/"

	for _, file := range files {
		if strings.HasPrefix(file, prefixWithSlash) {
			remainder := strings.TrimPrefix(file, prefixWithSlash)
			parts := strings.SplitN(remainder, "/", 2)
			if len(parts) > 0 && parts[0] != "" {
				dirSet[parts[0]] = true
			}
		}
	}

	dirs := make([]string, 0, len(dirSet))
	for dir := range dirSet {
		dirs = append(dirs, dir)
	}
	return dirs
}

// dropIcebergCatalog is the nil-safe, logged wrapper around the wired
// catalog dropper. It returns the dropper's error for the caller to report:
// the files are deleted either way, and the database's Iceberg tables are
// not, or not all of them (the drop waits for an export of them in progress
// and gives up when that does not end in time, #1789; or it failed part way;
// or, on a shared bucket, it ran past its deadline, #1792).
func (h *DatabasesHandler) dropIcebergCatalog(ctx context.Context, name string) error {
	if h.icebergDropper == nil {
		return nil
	}
	err := h.icebergDropper.DropDatabase(ctx, name)
	if err != nil {
		h.logger.Warn().Err(err).Str("database", name).
			Msg("Iceberg catalog cleanup after database drop failed; re-running the DELETE retries it")
	} else {
		h.logger.Info().Str("database", name).Msg("Iceberg catalog artifacts removed for dropped database")
	}
	return err
}

// icebergDropNotifier is the coordinator's database-drop notice (#1731).
type icebergDropNotifier interface {
	ProposeIcebergDatabaseDropped(ctx context.Context, database string) error
}

// noticeIcebergDatabaseDropped tells every node that the database DELETE
// completed, so a node with a node-local Iceberg warehouse drops its own
// tables of it (#1731): this node's drop above covers only its own. Sent
// whether or not this node exports to Iceberg, and on the 404 re-run too,
// so repeating a DELETE re-sends it. A failure is logged, never returned:
// the database is deleted.
func (h *DatabasesHandler) noticeIcebergDatabaseDropped(ctx context.Context, name string) {
	n, ok := h.coordinator.(icebergDropNotifier)
	if !ok || n == nil {
		return
	}
	if err := n.ProposeIcebergDatabaseDropped(ctx, name); err != nil {
		h.logger.Warn().Err(err).Str("database", name).
			Msg("Could not tell the cluster's nodes to drop their Iceberg tables of the deleted database; repeating the DELETE (it answers 404) sends it again")
	}
}

// removeEmptyDirectories removes dir and every directory under it that holds
// nothing, deepest first, on a backend with real directories (local storage).
// Deleting a database's files leaves its measurement/YYYY/MM/DD/HH tree behind,
// and the database listing reads directories, so an empty tree kept a deleted
// database listed while GET answered 404 for it (#1425). A directory that
// still holds a file stays, and so does every directory above it. Best
// effort: a failure is logged at Debug, as removing the top directory always
// was.
func removeEmptyDirectories(ctx context.Context, backend storage.Backend, dir string, logger zerolog.Logger) {
	lister, ok := backend.(storage.DirectoryLister)
	if !ok {
		return
	}
	remover, ok := backend.(storage.DirectoryRemover)
	if !ok {
		return
	}
	removeEmptyDirectoryTree(ctx, lister, remover, dir, logger)
}

func removeEmptyDirectoryTree(ctx context.Context, lister storage.DirectoryLister, remover storage.DirectoryRemover, dir string, logger zerolog.Logger) {
	subdirs, err := lister.ListDirectories(ctx, dir+"/")
	if err != nil {
		logger.Debug().Err(err).Str("dir", dir).Msg("Could not list directory to remove it")
		return
	}
	for _, sub := range subdirs {
		removeEmptyDirectoryTree(ctx, lister, remover, dir+"/"+sub, logger)
	}
	if err := remover.RemoveDirectory(ctx, dir); err != nil {
		logger.Debug().Err(err).Str("dir", dir).Msg("Could not remove directory (may not be empty)")
	}
}

// removeDatabaseStateDirectories removes the directories a deleted database
// leaves under the roots holding Arc's own state, when they hold nothing:
// _schema/<db>/ (its field-schema anchors, deleted by
// fieldschema.Registry.DeleteDatabase) and _compaction_state/<tier>/<db>/ (its
// compaction manifests, deleted as each job commits). Each path is the
// database's own segment joined under the root, never a prefix match, so a
// database "db" never touches "db2". The tiers are listed one level deep; a
// database's directory under a tier can hold nested ones (an edge-sync
// spoke's databases), removed bottom-up when empty. Like
// removeEmptyDirectories: local storage only, a directory that holds anything
// stays (any manifest left in it, in flight or parked .quarantined, or an
// anchor a concurrent ingest just wrote). LocalBackend.Write recreates a
// directory removed under it and retries (on macOS the removal can surface
// as EINVAL rather than ENOENT, handled the same way, #1767); recreating the
// chain is retried once per level, so one removal walking bottom-up past the
// levels it recreates cannot fail it (#1804). Two removers at once (two
// concurrent DELETEs of the same database) still can, and the next anchor
// flush or compaction cycle repeats the write. The tier directories and the
// roots, which other databases share, stay.
func removeDatabaseStateDirectories(ctx context.Context, backend storage.Backend, name string, logger zerolog.Logger) {
	// Checked first so an object store, which has no directories to remove,
	// is not sent a listing request on every delete.
	if _, ok := backend.(storage.DirectoryRemover); !ok {
		return
	}
	lister, ok := backend.(storage.DirectoryLister)
	if !ok {
		return
	}
	removeEmptyDirectories(ctx, backend, strings.TrimSuffix(fieldschema.AnchorPrefixForDatabase(name), "/"), logger)
	tiers, err := lister.ListDirectories(ctx, compaction.ManifestBasePath+"/")
	if err != nil {
		logger.Debug().Err(err).Str("database", name).Msg("Could not list compaction state tiers to remove the database's directories")
		return
	}
	for _, tier := range tiers {
		removeEmptyDirectories(ctx, backend, compaction.ManifestBasePath+"/"+tier+"/"+name, logger)
	}
}

// reclaimStagedPartials deletes write-staging partials under prefix and returns
// how many were removed.
//
// Staged partials do not appear in List: a listing must never return a key the
// backend would refuse (#743), and the staging suffix is reserved (#744). That
// makes them unreachable through the ordinary delete loop, so a prefix-wide
// delete has to ask for them explicitly or they survive the database that owned
// them. Backends that do not stage have none, which is why a failed type
// assertion is simply zero.
func reclaimStagedPartials(ctx context.Context, backend storage.Backend, prefix string, logger zerolog.Logger) int {
	si, ok := backend.(storage.StagingInspector)
	if !ok {
		return 0
	}
	staged, err := si.ListStaged(ctx, prefix)
	if err != nil {
		logger.Warn().Err(err).Str("prefix", prefix).Msg("Could not list staged partials to reclaim")
		return 0
	}
	var removed int
	for _, obj := range staged {
		if err := si.DeleteStaged(ctx, obj.Path); err != nil {
			logger.Warn().Err(err).Str("key", obj.Path).Msg("Failed to reclaim staged partial")
			continue
		}
		removed++
	}
	return removed
}

// SetOnFilesRemoved sets the function called after a database delete removed
// files: the query caches hold pruned partition lists naming them.
func (h *DatabasesHandler) SetOnFilesRemoved(fn func()) {
	h.onFilesRemoved = fn
}

// SetOnPathsChanged sets the function told which storage prefixes a database
// delete changed (main.go: the Iceberg scheduler's RequestReconcilePaths,
// #1727).
func (h *DatabasesHandler) SetOnPathsChanged(fn func(keys []string)) {
	h.onPathsChanged = fn
}
