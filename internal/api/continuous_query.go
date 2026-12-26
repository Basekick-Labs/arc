package api

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	duckdb "github.com/duckdb/duckdb-go/v2"

	"github.com/basekick-labs/arc/internal/auth"
	"github.com/basekick-labs/arc/internal/config"
	"github.com/basekick-labs/arc/internal/database"
	"github.com/basekick-labs/arc/internal/fieldschema"
	"github.com/basekick-labs/arc/internal/ingest"
	"github.com/basekick-labs/arc/internal/readgate"
	sqlutil "github.com/basekick-labs/arc/internal/sql"
	"github.com/basekick-labs/arc/internal/storage"
	"github.com/basekick-labs/arc/pkg/models"
	"github.com/gofiber/fiber/v2"
	"github.com/google/uuid"
	_ "github.com/mattn/go-sqlite3"
	"github.com/rs/zerolog"
)

// CQSchedulerReloader is an interface for reloading CQ schedules after updates.
// This avoids a circular import between api and scheduler packages.
type CQSchedulerReloader interface {
	ReloadCQ(cqID int64) error
	// StartJobDirect schedules a job using data already in hand, avoiding a
	// redundant SQLite read that could race with the just-committed INSERT.
	StartJobDirect(cqID int64, name, interval string, isActive bool) error
	// StopJob stops the job of a CQ that was deleted, and keeps any later
	// start for that ID from scheduling it again. A no-op when the CQ has no
	// job or the scheduler is not running.
	StopJob(cqID int64)
}

// CQCoordinator is the minimal cluster interface the CQ handler needs to gate
// manual execute requests to the primary writer. nil = standalone mode (no gate).
type CQCoordinator interface {
	IsPrimaryWriter() bool
	Role() string
}

// ContinuousQueryHandler handles continuous query operations
type ContinuousQueryHandler struct {
	db          *database.DuckDB
	storage     storage.Backend
	arrowBuffer *ingest.ArrowBuffer
	// lastSkipLogNano samples logSkippedRun (#676).
	lastSkipLogNano atomic.Int64
	// lastReadSkipLogNano samples logSkippedRead.
	lastReadSkipLogNano atomic.Int64
	fieldSchema         *fieldschema.Registry // optional, #914
	// openCompactions: compaction jobs whose output and inputs can both be in
	// storage (optional; see wrapOpenCompactions).
	openCompactions OpenCompactions
	// reads is the query handler's count of reads in flight (SetReads); nil
	// counts nothing.
	reads    *readgate.Gate
	config   *config.ContinuousQueryConfig
	sqliteDB *sql.DB
	// ownsDB records whether this handler opened sqliteDB itself. When CQ
	// shares the auth database (the default), the handle is borrowed and Close
	// must leave it to its owner.
	ownsDB      bool
	authManager *auth.AuthManager
	scheduler   CQSchedulerReloader
	coordinator CQCoordinator
	logger      zerolog.Logger
	// cl is the cluster-wide state (#1324), see cq_cluster.go.
	cl cqCluster
	// outputFlusher flushes a run's output before its watermark is proposed
	// in a cluster (the ingest buffer; nil without one).
	outputFlusher cqOutputFlusher
	// aggregateHook replaces executeAggregation in tests; nil in production.
	aggregateHook func(ctx context.Context, cq *ContinuousQuery, query string, start time.Time) (int64, error)
}

// aggregate runs a CQ's aggregation (executeAggregation, or the test hook).
func (h *ContinuousQueryHandler) aggregate(ctx context.Context, cq *ContinuousQuery, query string, start, end time.Time) (int64, error) {
	// On a cluster whose nodes share one object store, not while this
	// node's cluster state may be behind the leader's: it would leave the
	// wrong files out, and the run writes what it read back for good
	// (cluster/read_lease.go). The run is skipped and its window kept.
	if rr, ok := h.coordinator.(readLeaseReadiness); ok {
		if ready, why := rr.ReadReady(); !ready {
			return 0, fmt.Errorf("%w: %s", ErrNoReadLease, why)
		}
	}
	if h.aggregateHook != nil {
		return h.aggregateHook(ctx, cq, query, start)
	}
	return h.executeAggregation(ctx, cq, query, start, end)
}

// SetScheduler sets the CQ scheduler for reloading after updates.
// Called after scheduler creation since it depends on the handler.
func (h *ContinuousQueryHandler) SetScheduler(s CQSchedulerReloader) {
	h.cl.mu.Lock()
	h.scheduler = s
	h.cl.scheduler = s
	h.cl.mu.Unlock()
	// Already adopted (a restart): hand it the cluster's CQs now, not at the
	// mirror's next pass.
	if src := h.adoptedSource(); src != nil {
		h.syncJobs(src)
	}
}

// SetCoordinator sets the cluster coordinator for writer-gate checks.
// Called after coordinator creation since it depends on the handler.
func (h *ContinuousQueryHandler) SetCoordinator(c CQCoordinator) {
	h.coordinator = c
}

// ContinuousQuery represents a continuous query definition
type ContinuousQuery struct {
	ID                     int64   `json:"id"`
	Name                   string  `json:"name"`
	Description            *string `json:"description"`
	Database               string  `json:"database"`
	SourceMeasurement      string  `json:"source_measurement"`
	DestinationMeasurement string  `json:"destination_measurement"`
	Query                  string  `json:"query"`
	Interval               string  `json:"interval"`
	// TagColumns are the output columns that are grouping dimensions (not
	// aggregates). They are written as Parquet `arc:tags` metadata and narrow
	// where compaction compares rows (#521). Compaction removes only rows
	// identical in every column (#1232): an identical copy of a window
	// collapses, and a re-emitted window whose values changed is kept beside
	// the original, with or without tag columns.
	TagColumns            []string `json:"tag_columns"`
	RetentionDays         *int     `json:"retention_days"`
	DeleteSourceAfterDays *int     `json:"delete_source_after_days"`
	IsActive              bool     `json:"is_active"`
	LastExecutionTime     *string  `json:"last_execution_time"`
	LastExecutionStatus   *string  `json:"last_execution_status"`
	LastProcessedTime     *string  `json:"last_processed_time"`
	LastRecordsWritten    *int64   `json:"last_records_written"`
	CreatedAt             string   `json:"created_at"`
	UpdatedAt             string   `json:"updated_at"`
}

// ContinuousQueryRequest represents a request to create/update a CQ.
//
// Every field distinguishes an absent key from a null one (#1023). Create
// requires name, database, both measurements, query and interval. Update is a
// partial update: an absent key keeps the stored value, a present one is
// validated with the create rules and written, and null clears the four
// fields that can be empty (description, tag_columns, retention_days,
// delete_source_after_days); null on any other field is refused. Before #1023
// every field was written unconditionally, so a PUT that left out is_active
// stored false and stopped the continuous query with a 200.
type ContinuousQueryRequest struct {
	Name                   optionalField[string]   `json:"name"`
	Description            optionalField[string]   `json:"description"`
	Database               optionalField[string]   `json:"database"`
	SourceMeasurement      optionalField[string]   `json:"source_measurement"`
	DestinationMeasurement optionalField[string]   `json:"destination_measurement"`
	Query                  optionalField[string]   `json:"query"`
	Interval               optionalField[string]   `json:"interval"`
	TagColumns             optionalField[[]string] `json:"tag_columns"`
	RetentionDays          optionalField[int]      `json:"retention_days"`
	DeleteSourceAfterDays  optionalField[int]      `json:"delete_source_after_days"`
	IsActive               optionalField[bool]     `json:"is_active"`
}

// ExecuteCQRequest represents a request to execute a CQ
type ExecuteCQRequest struct {
	StartTime *string `json:"start_time"`
	EndTime   *string `json:"end_time"`
	DryRun    bool    `json:"dry_run"`
}

// ExecuteCQResponse represents the result of executing a CQ
type ExecuteCQResponse struct {
	QueryID                int64   `json:"query_id"`
	QueryName              string  `json:"query_name"`
	ExecutionID            string  `json:"execution_id"`
	Status                 string  `json:"status"`
	StartTime              string  `json:"start_time"`
	EndTime                string  `json:"end_time"`
	RecordsRead            *int64  `json:"records_read"`
	RecordsWritten         int64   `json:"records_written"`
	ExecutionTimeSeconds   float64 `json:"execution_time_seconds"`
	DestinationMeasurement string  `json:"destination_measurement"`
	DryRun                 bool    `json:"dry_run"`
	ExecutedAt             string  `json:"executed_at"`
	ExecutedQuery          string  `json:"executed_query,omitempty"`
	// WatermarkStatus: in a cluster that adopted continuous queries, what a
	// manual run did to last_processed_time: "set", "moved" (another run or
	// primary moved it meanwhile; theirs is kept) or "pending" (the cluster
	// has not taken it yet; the next run settles it).
	WatermarkStatus string `json:"watermark_status,omitempty"`
	// Skipped: the run had no new window (see quietEmptyWindow) and did
	// nothing. Not serialized; the scheduler reads it to log at Debug.
	Skipped bool `json:"-"`
}

// CQExecution represents an execution history record
type CQExecution struct {
	ID                       int64   `json:"id"`
	QueryID                  int64   `json:"query_id"`
	ExecutionID              string  `json:"execution_id"`
	ExecutionTime            string  `json:"execution_time"`
	Status                   string  `json:"status"`
	StartTime                string  `json:"start_time"`
	EndTime                  string  `json:"end_time"`
	RecordsRead              *int64  `json:"records_read"`
	RecordsWritten           int64   `json:"records_written"`
	ExecutionDurationSeconds float64 `json:"execution_duration_seconds"`
	ErrorMessage             *string `json:"error_message"`
}

// NewContinuousQueryHandler creates a new continuous query handler
// sourceRead is the read_parquet expression a continuous query reads its
// source measurement through.
func (h *ContinuousQueryHandler) sourceRead(ctx context.Context, cq *ContinuousQuery, measurementPath string) string {
	// Escape single quotes: DuckDB read_parquet() paths cannot be
	// parameterized, so the path is interpolated into a SQL string literal.
	expr := sqlutil.ReadParquet(sqlutil.QuoteStringLiteral(measurementPath), "union_by_name=true")
	// A continuous query reads a narrow, recent window: exactly the range in
	// which a field absent from the newest files fails to bind. List the
	// measurement's schema anchor first (#914).
	if h.fieldSchema != nil {
		if anchor, ok := h.fieldSchema.Resolve(ctx, cq.Database, cq.SourceMeasurement); ok {
			expr = sqlutil.ReadParquetList([]string{sqlutil.QuoteStringLiteral(anchor), sqlutil.QuoteStringLiteral(measurementPath)}, "union_by_name=true")
		}
	}
	// A run during a compaction's output-then-delete window would write the
	// doubled aggregate back for good: read each job's rows once.
	return wrapOpenCompactions(ctx, h.openCompactions, h.storage, expr, cq.Database, cq.SourceMeasurement)
}

// SetOpenCompactions wires the compaction jobs a source read must account for.
func (h *ContinuousQueryHandler) SetOpenCompactions(oc OpenCompactions) { h.openCompactions = oc }

// SetReads shares the query handler's count of reads in flight, so a job that
// swaps files waits for a running continuous query too.
func (h *ContinuousQueryHandler) SetReads(g *readgate.Gate) { h.reads = g }

func NewContinuousQueryHandler(db *database.DuckDB, storage storage.Backend, arrowBuffer *ingest.ArrowBuffer, cfg *config.ContinuousQueryConfig, authManager *auth.AuthManager, logger zerolog.Logger) (*ContinuousQueryHandler, error) {
	// continuous_query.db_path defaults to the auth database. When it resolves
	// to the same file, borrow the auth manager's handle rather than opening a
	// second connection pool against it — SQLite has a single writer, so
	// independent pools on one file only contend for the same lock. An operator
	// who points continuous_query.db_path elsewhere still gets a genuinely
	// separate database.
	var (
		sqliteDB *sql.DB
		ownsDB   bool
	)
	if authManager.SharesDBPath(cfg.DBPath) {
		sqliteDB = authManager.GetDB()
	} else {
		// Ensure directory exists
		dir := filepath.Dir(cfg.DBPath)
		if err := os.MkdirAll(dir, 0700); err != nil {
			return nil, fmt.Errorf("failed to create directory for CQ DB: %w", err)
		}

		// Open SQLite database
		// The auth database's settings (#1324): the execution history's
		// foreign key is enforced, a writer waits for the lock, and a
		// transaction takes the write lock when it begins (the cluster
		// mirror writes this database in the background).
		opened, err := sql.Open("sqlite3", cfg.DBPath+dsnSep(cfg.DBPath)+"_journal_mode=WAL&_busy_timeout=5000&_foreign_keys=ON&_txlock=immediate")
		if err != nil {
			return nil, fmt.Errorf("failed to open CQ database: %w", err)
		}
		sqliteDB, ownsDB = opened, true
	}

	h := &ContinuousQueryHandler{
		db:          db,
		storage:     storage,
		arrowBuffer: arrowBuffer,
		config:      cfg,
		sqliteDB:    sqliteDB,
		ownsDB:      ownsDB,
		authManager: authManager,
		logger:      logger.With().Str("component", "cq-handler").Logger(),
	}

	// Initialize tables
	if err := h.initTables(); err != nil {
		if ownsDB {
			sqliteDB.Close()
		}
		return nil, fmt.Errorf("failed to initialize CQ tables: %w", err)
	}
	if arrowBuffer != nil {
		h.outputFlusher = arrowBuffer
	}
	if err := h.initClusterTables(); err != nil {
		if ownsDB {
			sqliteDB.Close()
		}
		return nil, err
	}

	return h, nil
}

// initTables creates the continuous query tables
func (h *ContinuousQueryHandler) initTables() error {
	// Continuous queries table
	_, err := h.sqliteDB.Exec(`
		CREATE TABLE IF NOT EXISTS continuous_queries (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			name TEXT UNIQUE NOT NULL,
			description TEXT,
			database TEXT NOT NULL,
			source_measurement TEXT NOT NULL,
			destination_measurement TEXT NOT NULL,
			query TEXT NOT NULL,
			interval TEXT NOT NULL,
			tag_columns TEXT,
			retention_days INTEGER,
			delete_source_after_days INTEGER,
			is_active BOOLEAN DEFAULT TRUE,
			last_processed_time TIMESTAMP,
			created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
			updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
		)
	`)
	if err != nil {
		return fmt.Errorf("failed to create continuous_queries table: %w", err)
	}

	// Migration: add tag_columns to pre-existing databases (#521). The column
	// holds a JSON-encoded []string of grouping-dimension output columns, used
	// as the Parquet arc:tags dedup key. A duplicate-column error means an
	// already-migrated DB — ignore it; any other error is fatal.
	if _, err = h.sqliteDB.Exec(`ALTER TABLE continuous_queries ADD COLUMN tag_columns TEXT`); err != nil &&
		!strings.Contains(err.Error(), "duplicate column name") {
		return fmt.Errorf("failed to add tag_columns column: %w", err)
	}

	// Execution history table
	_, err = h.sqliteDB.Exec(`
		CREATE TABLE IF NOT EXISTS continuous_query_executions (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			query_id INTEGER NOT NULL,
			execution_id TEXT NOT NULL,
			execution_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
			status TEXT NOT NULL,
			start_time TIMESTAMP NOT NULL,
			end_time TIMESTAMP NOT NULL,
			records_read INTEGER,
			records_written INTEGER DEFAULT 0,
			execution_duration_seconds FLOAT,
			error_message TEXT,
			FOREIGN KEY (query_id) REFERENCES continuous_queries (id)
		)
	`)
	if err != nil {
		return fmt.Errorf("failed to create continuous_query_executions table: %w", err)
	}

	h.logger.Info().Msg("Continuous query tables initialized")
	return nil
}

// Close closes the database connection
func (h *ContinuousQueryHandler) Close() error {
	if !h.ownsDB {
		return nil
	}
	return h.sqliteDB.Close()
}

// RegisterRoutes registers continuous query endpoints
func (h *ContinuousQueryHandler) RegisterRoutes(app *fiber.App) {
	group := app.Group("/api/v1/continuous_queries")
	if h.authManager != nil {
		group.Use(auth.RequireAdmin(h.authManager))
	}
	group.Post("/", h.handleCreate)
	group.Get("/", h.handleList)
	group.Get("/:id", h.handleGet)
	group.Put("/:id", h.handleUpdate)
	group.Delete("/:id", h.handleDelete)
	group.Post("/:id/execute", h.handleExecute)
	group.Get("/:id/executions", h.handleGetExecutions)
}

// validateCQDefinition applies the field rules a stored continuous-query
// definition must satisfy. Both create and update call it: create requires
// every one of these fields, update checks the ones the body carries and
// leaves the rest as stored (#1023).
//
// Shared because the two handlers had drifted far apart while PUT still wrote
// every column (before #1023), so any field update did not validate was a
// field a partial body silently blanked. Update checked
// database (#995) and destination_measurement-only-if-present, and nothing
// else, so a PUT carrying just a database blanked the name, both measurements,
// the query and the interval. validateCQQuery documents its empty case as
// "reported by the caller's own required-field check"; that became true of both
// callers only here.
//
// Order and wording are carried over from handleCreate verbatim, because the
// handler tests assert which message a body with more than one problem gets.
//
// The two measurements deliberately get DIFFERENT rules, and that is the
// substantive decision in #1011:
//
//   - destination_measurement names a measurement Arc is about to CREATE, so it
//     gets isValidMeasurementName, the create-time rule every client-facing
//     ingest endpoint applies. handleCreate already did; update applies it
//     whenever the body carries the field.
//   - source_measurement names one that ALREADY EXISTS, so it gets the
//     read-path rule instead: isSafeStoragePathSegment plus the glob rule, the
//     same pair handleDelete and the retention handler apply to a stored
//     policy's measurement. The create-time rule would be wrong here.
//     Measurement names predate it (it shipped in v26.02.1), and edge-sync
//     receive, backup restore and WAL replay each admit names it refuses, so
//     real storage roots hold measurement directories it would reject — and
//     Arc has no rename endpoint, so refusing them would orphan readable data
//     with no remedy. isSafeStoragePathSegment makes the same argument for
//     database names in its own doc comment.
func validateCQDefinition(req *ContinuousQueryRequest, create bool) error {
	// required reports whether the field must be checked, and refuses it when
	// it is missing on create, or present but null or empty on either.
	required := func(name string, f optionalField[string]) (bool, error) {
		switch {
		case !f.Set:
			if create {
				return false, fmt.Errorf("%s is required", name)
			}
			return false, nil
		case f.Null:
			return false, fmt.Errorf("%s may not be null", name)
		case f.Value == "":
			return false, fmt.Errorf("%s is required", name)
		}
		return true, nil
	}

	if _, err := required("name", req.Name); err != nil {
		return err
	}
	if ok, err := required("database", req.Database); err != nil {
		return err
	} else if ok && !isValidDatabaseName(req.Database.Value) {
		return errors.New("invalid database name: must start with a letter and contain only alphanumeric characters, underscores, or hyphens (max 64 characters)")
	} else if ok && storage.IsWarehouseRootName(req.Database.Value) {
		return errors.New(warehouseDatabaseError(req.Database.Value))
	}
	if ok, err := required("source_measurement", req.SourceMeasurement); err != nil {
		return err
	} else if ok {
		if err := validateCQSourceMeasurement(req.SourceMeasurement.Value); err != nil {
			return fmt.Errorf("invalid source_measurement: %w", err)
		}
	}
	if ok, err := required("destination_measurement", req.DestinationMeasurement); err != nil {
		return err
	} else if ok && !isValidMeasurementName(req.DestinationMeasurement.Value) {
		return errors.New("invalid destination_measurement: must start with a letter and contain only alphanumeric characters, underscores, or hyphens")
	}
	queryOK, err := required("query", req.Query)
	if err != nil {
		return err
	}
	if _, err := required("interval", req.Interval); err != nil {
		return err
	}
	// Validate query has required placeholders
	if queryOK && (!strings.Contains(req.Query.Value, "{start_time}") || !strings.Contains(req.Query.Value, "{end_time}")) {
		return errors.New("query must contain {start_time} and {end_time} placeholders")
	}
	if req.IsActive.Null {
		return errors.New("is_active may not be null")
	}
	return nil
}

// validateCQSourceMeasurement is the rule for a measurement a continuous query
// READS, applied identically at the boundary and before each run so the two
// cannot drift.
//
// Both halves are needed and neither is redundant. isSafeStoragePathSegment is
// the storage segment contract plus the API visibility rule, so it refuses a
// separator ("a/b" names two components and would read a different directory),
// "." and "..", an empty value, a NUL or backslash, an over-long segment, and a
// leading dot. ValidateGlobSafe is the read-path rule on top: the source
// becomes a read_parquet path, where "cpu*" is a PATTERN matching every
// measurement starting with cpu rather than a name.
// Returns the reason only; each caller supplies its own wording, since one is
// answering a request about a field and the other is reporting a stored row.
//
// isSafeStoragePathSegment is the rule; ValidateKeySegment is consulted only to
// explain a failure, since the rule is a bool and a caller that is told its
// measurement is unusable should be told which part of it is. The leading dot
// is the one thing isSafeStoragePathSegment refuses that the storage contract
// accepts, so it is the only reason left to name locally.
func validateCQSourceMeasurement(name string) error {
	if !isSafeStoragePathSegment(name) {
		if err := storage.ValidateKeySegment(name); err != nil {
			return err
		}
		return errors.New("may not start with a dot, since the API declines to name dot-prefixed directories")
	}
	return storage.ValidateGlobSafe(name)
}

// handleCreate creates a new continuous query
func (h *ContinuousQueryHandler) handleCreate(c *fiber.Ctx) error {
	if !h.config.Enabled {
		return c.Status(fiber.StatusForbidden).JSON(fiber.Map{
			"error": "Continuous queries are disabled",
		})
	}

	var req ContinuousQueryRequest
	if err := c.BodyParser(&req); err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": "Invalid request body: " + err.Error(),
		})
	}

	// Validate
	if err := validateCQDefinition(&req, true); err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"error": err.Error()})
	}

	// Run the shared SQL validator over the definition before storing it.
	if err := validateCQQuery(req.Query.Value); err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"error": err.Error()})
	}

	// Validate tag columns before storing — they end up in Parquet arc:tags
	// metadata and compaction's dedup query, so unsafe names must be rejected
	// at the boundary (#521).
	if err := validateTagColumns(req.TagColumns.Value); err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"error": err.Error()})
	}
	tagColumnsJSON, err := encodeTagColumns(req.TagColumns.Value)
	if err != nil {
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{"error": "failed to encode tag_columns"})
	}

	// An absent is_active means active, which is what the column's DEFAULT
	// TRUE always said; the handler used to insert the zero value instead, so a
	// body without the key created a continuous query that never ran (#1023).
	isActive := true
	if req.IsActive.Set {
		isActive = req.IsActive.Value
	}

	// Insert query
	var result sql.Result
	adopted, err := h.localWrite(func() (err error) {
		result, err = h.sqliteDB.Exec(`
		INSERT INTO continuous_queries
		(name, description, database, source_measurement, destination_measurement, query, interval, tag_columns, retention_days, delete_source_after_days, is_active)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, req.Name.Value, req.Description.ptr(), req.Database.Value, req.SourceMeasurement.Value, req.DestinationMeasurement.Value, req.Query.Value, req.Interval.Value, tagColumnsJSON, req.RetentionDays.ptr(), req.DeleteSourceAfterDays.ptr(), isActive)
		return err
	})
	if adopted != nil {
		// Every node's scheduler picks the new CQ up from the cluster state.
		return h.clusterCreate(c, adopted, &req, isActive)
	}
	if isCQWait(err) {
		return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{"error": err.Error()})
	}

	if err != nil {
		if strings.Contains(err.Error(), "UNIQUE constraint") {
			return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
				"error": fmt.Sprintf("Continuous query with name '%s' already exists", req.Name.Value),
			})
		}
		h.logger.Error().Err(err).Msg("Failed to create continuous query")
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"error": "Failed to create continuous query",
		})
	}

	queryID, _ := result.LastInsertId()
	h.logger.Info().Int64("query_id", queryID).Str("name", req.Name.Value).Msg("Created continuous query")

	// Kick the scheduler using the data we already have — avoids a redundant
	// SQLite read that could race with the just-committed INSERT on a
	// multi-connection pool.
	if h.scheduler != nil {
		if err := h.scheduler.StartJobDirect(queryID, req.Name.Value, req.Interval.Value, isActive); err != nil {
			h.logger.Warn().Err(err).Int64("query_id", queryID).Msg("Failed to start CQ job after create")
		}
	}

	// Return created query
	cq, err := h.getQuery(queryID)
	if err != nil {
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"error": "Failed to retrieve created query",
		})
	}

	return c.Status(fiber.StatusCreated).JSON(cq)
}

// handleList returns all continuous queries
func (h *ContinuousQueryHandler) handleList(c *fiber.Ctx) error {
	database := c.Query("database")
	isActiveStr := c.Query("is_active")

	queries, err := h.getQueries(database, isActiveStr)
	if isCQWait(err) {
		return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{"error": err.Error()})
	}
	if err != nil {
		h.logger.Error().Err(err).Msg("Failed to list continuous queries")
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"error": "Failed to list continuous queries",
		})
	}

	return c.JSON(queries)
}

// handleGet returns a single continuous query
func (h *ContinuousQueryHandler) handleGet(c *fiber.Ctx) error {
	queryID, err := c.ParamsInt("id")
	if err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"error": "Invalid query ID"})
	}

	cq, err := h.getQuery(int64(queryID))
	if isCQWait(err) {
		return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{"error": err.Error()})
	}
	if err != nil {
		return c.Status(fiber.StatusNotFound).JSON(fiber.Map{"error": "Continuous query not found"})
	}

	return c.JSON(cq)
}

// handleUpdate updates an existing continuous query
func (h *ContinuousQueryHandler) handleUpdate(c *fiber.Ctx) error {
	queryID, err := c.ParamsInt("id")
	if err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"error": "Invalid query ID"})
	}

	var req ContinuousQueryRequest
	if err := c.BodyParser(&req); err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": "Invalid request body: " + err.Error(),
		})
	}

	// A partial update (#1023): each field the body carries gets the rule
	// create applies to it; an absent one keeps its stored value, which was
	// validated when it was stored and is re-validated before each run
	// (#1010, #1011). No rule here spans two fields, so a field can be checked
	// without reading the others.
	if err := validateCQDefinition(&req, false); err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"error": err.Error()})
	}

	if err := validateTagColumns(req.TagColumns.Value); err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"error": err.Error()})
	}

	// A new query needs the same validation handleCreate applies — otherwise a
	// create-time check is trivially bypassed by creating a benign CQ and
	// immediately updating it.
	if req.Query.hasValue() {
		if err := validateCQQuery(req.Query.Value); err != nil {
			return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"error": err.Error()})
		}
	}

	tagColumnsJSON, err := encodeTagColumns(req.TagColumns.Value)
	if err != nil {
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{"error": "failed to encode tag_columns"})
	}

	// A column is written only when the body carries its key, so a PUT that
	// leaves one out keeps the stored value (#1023). One statement, not a
	// read-modify-write, so a concurrent PUT cannot be lost in between.
	set := []updateColumn{
		{"name", req.Name.Set, req.Name.Value},
		{"description", req.Description.Set, req.Description.ptr()},
		{"database", req.Database.Set, req.Database.Value},
		{"source_measurement", req.SourceMeasurement.Set, req.SourceMeasurement.Value},
		{"destination_measurement", req.DestinationMeasurement.Set, req.DestinationMeasurement.Value},
		{"query", req.Query.Set, req.Query.Value},
		{"interval", req.Interval.Set, req.Interval.Value},
		{"tag_columns", req.TagColumns.Set, tagColumnsJSON},
		{"retention_days", req.RetentionDays.Set, req.RetentionDays.ptr()},
		{"delete_source_after_days", req.DeleteSourceAfterDays.Set, req.DeleteSourceAfterDays.ptr()},
		{"is_active", req.IsActive.Set, req.IsActive.Value},
	}
	assignments, args := buildUpdateSet(set)
	if len(args) == 0 {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"error": "no fields to update"})
	}
	var result sql.Result
	adopted, err := h.localWrite(func() (err error) {
		result, err = h.sqliteDB.Exec(
			"UPDATE continuous_queries SET "+assignments+", updated_at = CURRENT_TIMESTAMP WHERE id = ?",
			append(args, queryID)...)
		return err
	})
	if adopted != nil {
		return h.clusterUpdate(c, adopted, int64(queryID), &req)
	}
	if isCQWait(err) {
		return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{"error": err.Error()})
	}

	if err != nil {
		// Mapped the way handleCreate maps it: name is UNIQUE, so a body
		// carrying another definition's name is an ordinary mistake rather
		// than an internal failure.
		if strings.Contains(err.Error(), "UNIQUE constraint") {
			return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
				"error": fmt.Sprintf("Continuous query with name %q already exists", req.Name.Value),
			})
		}
		h.logger.Error().Err(err).Msg("Failed to update continuous query")
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"error": "Failed to update continuous query",
		})
	}

	rows, _ := result.RowsAffected()
	if rows == 0 {
		return c.Status(fiber.StatusNotFound).JSON(fiber.Map{"error": "Continuous query not found"})
	}

	h.logger.Info().Int("query_id", queryID).Msg("Updated continuous query")

	// Reload the scheduler so it picks up the new definition
	if h.scheduler != nil {
		if err := h.scheduler.ReloadCQ(int64(queryID)); err != nil {
			h.logger.Warn().Err(err).Int("query_id", queryID).Msg("Failed to reload CQ schedule after update")
		}
	}

	cq, _ := h.getQuery(int64(queryID))
	return c.JSON(cq)
}

// handleDelete deletes a continuous query
func (h *ContinuousQueryHandler) handleDelete(c *fiber.Ctx) error {
	queryID, err := c.ParamsInt("id")
	if err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"error": "Invalid query ID"})
	}

	var result sql.Result
	adopted, err := h.localWrite(func() (err error) {
		// Delete execution history first
		_, _ = h.sqliteDB.Exec("DELETE FROM continuous_query_executions WHERE query_id = ?", queryID)
		// Delete query
		result, err = h.sqliteDB.Exec("DELETE FROM continuous_queries WHERE id = ?", queryID)
		return err
	})
	if adopted != nil {
		return h.clusterDelete(c, adopted, int64(queryID))
	}
	if isCQWait(err) {
		return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{"error": err.Error()})
	}
	if err != nil {
		h.logger.Error().Err(err).Msg("Failed to delete continuous query")
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"error": "Failed to delete continuous query",
		})
	}

	rows, _ := result.RowsAffected()
	if rows == 0 {
		return c.Status(fiber.StatusNotFound).JSON(fiber.Map{"error": "Continuous query not found"})
	}

	// Stop its job. Left running, it would fire at the CQ's interval until a
	// restart or reload, every run failing on the missing row and logged at
	// Error. In a cluster, SyncJobs stops it when the delete is mirrored.
	if h.scheduler != nil {
		h.scheduler.StopJob(int64(queryID))
	}

	h.logger.Info().Int("query_id", queryID).Msg("Deleted continuous query")

	return c.JSON(fiber.Map{"message": "Continuous query deleted successfully"})
}

// cqNow is the clock a run derives its window from (a test seam).
var cqNow = time.Now

// quietEmptyWindow reports whether a run's empty window is simply nothing new
// to process, answered with 0 records rather than an error (#1628): both
// bounds were derived (the start from the watermark, the end from now), and
// the watermark is at most cqEndTimeSkew ahead of now. That is a second run
// within the same second, or a watermark an earlier manual end_time set up to
// the minute ahead it may. A watermark further ahead (clock skew, a failover)
// stays an error, so a CQ stuck behind it is not silent; so does an empty
// window the caller asked for.
func quietEmptyWindow(start, end, now time.Time, startFromWatermark, endGiven bool) bool {
	return startFromWatermark && !endGiven &&
		!start.Before(end) &&
		!start.After(now.Add(cqEndTimeSkew))
}

// emptyCQWindowResponse is the answer to a run quietEmptyWindow skipped: the
// window it reports is empty (start and end at the watermark) and nothing was
// written. No run happened, so there is no execution to name: execution_id is
// "" (present, as clients require the key) and no history row has it. Every
// other field the clients require is set.
func emptyCQWindowResponse(queryID int64, cq *ContinuousQuery, watermark time.Time, began time.Time, dryRun bool, executedQuery string) ExecuteCQResponse {
	status := "completed"
	if dryRun {
		status = "dry_run"
	}
	return ExecuteCQResponse{
		QueryID:                queryID,
		QueryName:              cq.Name,
		ExecutionID:            "",
		Status:                 status,
		StartTime:              watermark.Format(time.RFC3339),
		EndTime:                watermark.Format(time.RFC3339),
		RecordsRead:            nil,
		RecordsWritten:         0,
		ExecutionTimeSeconds:   time.Since(began).Seconds(),
		DestinationMeasurement: cq.DestinationMeasurement,
		DryRun:                 dryRun,
		ExecutedAt:             time.Now().UTC().Format(time.RFC3339),
		ExecutedQuery:          executedQuery,
		Skipped:                true,
	}
}

// ExecuteCQ executes a continuous query by ID programmatically (used by scheduler)
// Returns the execution response and any error
func (h *ContinuousQueryHandler) ExecuteCQ(ctx context.Context, queryID int64) (*ExecuteCQResponse, error) {
	start := time.Now()

	// One run of a CQ at a time, scheduled or manual: each reads the
	// watermark the previous one set.
	release, err := h.acquireRun(ctx, queryID)
	if err != nil {
		return nil, fmt.Errorf("execution skipped: %w", err)
	}
	defer release()

	// In a cluster (#1324): skipped while the cluster collects the nodes'
	// CQs; once adopted, the definition and the watermark are the cluster's,
	// read after catching up with the leader and settling an unsettled one.
	src, err := h.prepareClusterRun(ctx, queryID)
	if err != nil {
		return nil, fmt.Errorf("execution skipped: %w", err)
	}

	// Get query definition
	cq, err := h.getQuery(queryID)
	if err != nil {
		return nil, fmt.Errorf("continuous query not found: %w", err)
	}

	if !cq.IsActive {
		return nil, fmt.Errorf("continuous query is not active")
	}

	// Determine time range - use last processed time or default to 1 hour ago
	var startTime, endTime time.Time

	readWatermark := lastProcessedOf(cq)
	if cq.LastProcessedTime != nil {
		startTime, _ = time.Parse(time.RFC3339, *cq.LastProcessedTime)
		startTime = startTime.UTC()
	} else {
		startTime = cqNow().UTC().Add(-1 * time.Hour)
	}
	// Whole seconds: the window bounds go into the query as RFC3339, and the
	// watermark is stored at that precision.
	now := cqNow()
	endTime = now.UTC().Truncate(time.Second)

	if !startTime.Before(endTime) {
		if quietEmptyWindow(startTime, endTime, now, cq.LastProcessedTime != nil, false) {
			// Nothing new since the last run (#1628): no aggregation, no
			// execution row, the watermark left as it is. The scheduler logs
			// it (Debug), from Skipped.
			resp := emptyCQWindowResponse(queryID, cq, startTime, start, false, "")
			return &resp, nil
		}
		return nil, fmt.Errorf("start_time must be before end_time")
	}

	// Replace placeholders in query
	executedQuery := strings.ReplaceAll(cq.Query, "{start_time}", fmt.Sprintf("'%s'", startTime.Format(time.RFC3339)))
	executedQuery = strings.ReplaceAll(executedQuery, "{end_time}", fmt.Sprintf("'%s'", endTime.Format(time.RFC3339)))

	executionID := fmt.Sprintf("cq-sched-%s", uuid.New().String()[:8])

	h.logger.Info().
		Str("query_name", cq.Name).
		Str("execution_id", executionID).
		Time("start_time", startTime).
		Time("end_time", endTime).
		Msg("Executing scheduled continuous query")

	// Execute the aggregation query using DuckDB
	recordsWritten, err := h.aggregate(ctx, cq, executedQuery, startTime, endTime)
	if err != nil && errors.Is(err, ErrNoReadLease) {
		// This node may not read now (read_lease.go): skipped, not failed,
		// as for refused writes. No execution row, the window stays, and
		// the log line is sampled: it holds for every run of every query
		// until the node has synced again.
		h.logSkippedRead(cq.Name, err)
		return nil, fmt.Errorf("execution skipped: %w", err)
	}
	if err != nil && ingest.IsWriteRefusal(err) {
		// Writes are refused (fenced, or WAL volume disk pressure, #676): the
		// run is skipped, not failed. No execution row, which would be one
		// more write to the volume under pressure; last_processed_time stays,
		// so the next run covers this window. Logged at most once a minute.
		h.logSkippedRun(cq.Name, err)
		return nil, fmt.Errorf("execution skipped: %w", err)
	}
	if err != nil {
		executionDuration := time.Since(start).Seconds()

		// Record failed execution
		if src != nil {
			h.ensureCQMirrored(ctx, queryID)
		}
		h.recordExecution(queryID, executionID, "failed", startTime, endTime, nil, 0, executionDuration, clientErrText(h.logger, err))

		h.logger.Error().Err(err).Str("query_name", cq.Name).Msg("Scheduled continuous query execution failed")
		return nil, fmt.Errorf("execution failed: %w", err)
	}

	executionDuration := time.Since(start).Seconds()

	if src != nil {
		// The history is this node's; the watermark is the cluster's.
		h.ensureCQMirrored(ctx, queryID)
		h.recordExecution(queryID, executionID, "completed", startTime, endTime, nil, recordsWritten, executionDuration, "")
		h.commitWatermark(ctx, src, queryID, readWatermark, endTime, cq.Database, cq.DestinationMeasurement)
	} else if err := h.recordExecutionAndUpdateTime(queryID, executionID, startTime, endTime, recordsWritten, executionDuration); err != nil {
		// Record successful execution and update last processed time atomically
		h.logger.Error().Err(err).Str("query_name", cq.Name).Msg("Failed to record execution (data was written)")
	}

	h.logger.Info().
		Str("query_name", cq.Name).
		Int64("records_written", recordsWritten).
		Float64("duration_seconds", executionDuration).
		Msg("Scheduled continuous query completed")

	return &ExecuteCQResponse{
		QueryID:                queryID,
		QueryName:              cq.Name,
		ExecutionID:            executionID,
		Status:                 "completed",
		StartTime:              startTime.Format(time.RFC3339),
		EndTime:                endTime.Format(time.RFC3339),
		RecordsRead:            nil,
		RecordsWritten:         recordsWritten,
		ExecutionTimeSeconds:   executionDuration,
		DestinationMeasurement: cq.DestinationMeasurement,
		DryRun:                 false,
		ExecutedAt:             time.Now().UTC().Format(time.RFC3339),
	}, nil
}

// GetActiveCQs returns all active continuous queries (used by scheduler)
func (h *ContinuousQueryHandler) GetActiveCQs() ([]ContinuousQuery, error) {
	return h.getQueries("", "true")
}

// GetCQ returns a continuous query by ID (used by scheduler)
func (h *ContinuousQueryHandler) GetCQ(queryID int64) (*ContinuousQuery, error) {
	return h.getQuery(queryID)
}

// cqEndTimeSkew is how far in the future a manual end_time may be.
const cqEndTimeSkew = time.Minute

// handleExecute executes a continuous query
func (h *ContinuousQueryHandler) handleExecute(c *fiber.Ctx) error {
	start := time.Now()

	// Cluster gate: only the primary writer may execute CQs.
	if h.coordinator != nil && !h.coordinator.IsPrimaryWriter() {
		return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{
			"error": fmt.Sprintf("CQ execution rejected: node role %q is not primary writer", h.coordinator.Role()),
		})
	}

	queryID, err := c.ParamsInt("id")
	if err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"error": "Invalid query ID"})
	}

	var req ExecuteCQRequest
	if err := c.BodyParser(&req); err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": "Invalid request body: " + err.Error(),
		})
	}

	// The CQ must exist before it gets a run slot.
	if _, err := h.getQuery(int64(queryID)); isCQWait(err) {
		return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{"error": err.Error()})
	} else if err != nil {
		return c.Status(fiber.StatusNotFound).JSON(fiber.Map{"error": "Continuous query not found"})
	}
	// A real run holds the CQ's run slot, like a scheduled one: the two read
	// and move the same watermark.
	var src CQClusterSource
	if !req.DryRun {
		release, err := h.acquireRun(c.Context(), int64(queryID))
		if err != nil {
			return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{"error": err.Error()})
		}
		defer release()
		if src, err = h.prepareClusterRun(c.Context(), int64(queryID)); err != nil {
			return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{"error": err.Error()})
		}
	} else if s, err := h.readSource(); err != nil {
		return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{"error": err.Error()})
	} else {
		src = s
	}

	// Get query definition
	cq, err := h.getQuery(int64(queryID))
	if isCQWait(err) {
		return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{"error": err.Error()})
	}
	if err != nil {
		return c.Status(fiber.StatusNotFound).JSON(fiber.Map{"error": "Continuous query not found"})
	}

	if !cq.IsActive {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"error": "Continuous query is not active"})
	}
	readWatermark := lastProcessedOf(cq)

	// Determine time range
	var startTime, endTime time.Time
	startFromWatermark := false

	if req.StartTime != nil && *req.StartTime != "" {
		startTime, err = time.Parse(time.RFC3339, *req.StartTime)
		if err != nil {
			return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"error": "Invalid start_time format"})
		}
		startTime = startTime.UTC()
	} else if cq.LastProcessedTime != nil {
		startTime, _ = time.Parse(time.RFC3339, *cq.LastProcessedTime)
		startTime = startTime.UTC()
		startFromWatermark = true
	} else {
		startTime = cqNow().UTC().Add(-1 * time.Hour)
	}

	endGiven := req.EndTime != nil && *req.EndTime != ""
	now := cqNow()
	if endGiven {
		endTime, err = time.Parse(time.RFC3339, *req.EndTime)
		if err != nil {
			return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"error": "Invalid end_time format"})
		}
		endTime = endTime.UTC()
		// The run's end becomes the watermark: one in the future would make
		// every later run fail until the clock caught up (#1324).
		if !req.DryRun && endTime.After(now.Add(cqEndTimeSkew)) {
			return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"error": "end_time may not be more than a minute in the future"})
		}
	} else {
		endTime = now.UTC()
	}
	endTime = endTime.Truncate(time.Second)

	if !startTime.Before(endTime) {
		if !quietEmptyWindow(startTime, endTime, now, startFromWatermark, endGiven) {
			return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"error": "start_time must be before end_time"})
		}
		// Nothing new since the last run (#1628): 200 with 0 records, no
		// aggregation, no execution row, the watermark left as it is.
		executedQuery := ""
		if req.DryRun {
			executedQuery = strings.ReplaceAll(cq.Query, "{start_time}", fmt.Sprintf("'%s'", startTime.Format(time.RFC3339)))
			executedQuery = strings.ReplaceAll(executedQuery, "{end_time}", fmt.Sprintf("'%s'", startTime.Format(time.RFC3339)))
		}
		h.logger.Debug().Str("query_name", cq.Name).Time("watermark", startTime).Bool("dry_run", req.DryRun).
			Msg("No new window for continuous query")
		return c.JSON(emptyCQWindowResponse(int64(queryID), cq, startTime, start, req.DryRun, executedQuery))
	}

	// Replace placeholders in query
	executedQuery := strings.ReplaceAll(cq.Query, "{start_time}", fmt.Sprintf("'%s'", startTime.Format(time.RFC3339)))
	executedQuery = strings.ReplaceAll(executedQuery, "{end_time}", fmt.Sprintf("'%s'", endTime.Format(time.RFC3339)))

	executionID := fmt.Sprintf("cq-exec-%s", uuid.New().String()[:8])

	h.logger.Info().
		Str("query_name", cq.Name).
		Str("execution_id", executionID).
		Time("start_time", startTime).
		Time("end_time", endTime).
		Bool("dry_run", req.DryRun).
		Msg("Executing continuous query")

	// Dry run - just return the query
	if req.DryRun {
		executionDuration := time.Since(start).Seconds()

		return c.JSON(ExecuteCQResponse{
			QueryID:                int64(queryID),
			QueryName:              cq.Name,
			ExecutionID:            executionID,
			Status:                 "dry_run",
			StartTime:              startTime.Format(time.RFC3339),
			EndTime:                endTime.Format(time.RFC3339),
			RecordsRead:            nil,
			RecordsWritten:         0,
			ExecutionTimeSeconds:   executionDuration,
			DestinationMeasurement: cq.DestinationMeasurement,
			DryRun:                 true,
			ExecutedAt:             time.Now().UTC().Format(time.RFC3339),
			ExecutedQuery:          executedQuery,
		})
	}

	// Execute the aggregation query using DuckDB. Derive from the request context
	// (so a client disconnect cancels downstream context-aware work) and cap the
	// runtime with the same 10-minute deadline the scheduler path uses, so a
	// manual execute over a very wide range can't run unbounded.
	ctx, cancel := context.WithTimeout(c.Context(), 10*time.Minute)
	defer cancel()
	recordsWritten, err := h.aggregate(ctx, cq, executedQuery, startTime, endTime)
	if err != nil && errors.Is(err, ErrNoReadLease) {
		// Nothing was read or written: refused, 503 and retryable.
		h.logSkippedRead(cq.Name, err)
		c.Set("Retry-After", "1")
		return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{
			"error": "cluster_state_not_synced",
			"message": "This node cannot run a query now: " + strings.TrimPrefix(err.Error(), ErrNoReadLease.Error()+": ") +
				". Retry shortly.",
		})
	}
	if err != nil {
		executionDuration := time.Since(start).Seconds()

		// Record failed execution
		if src != nil {
			h.ensureCQMirrored(c.Context(), int64(queryID))
		}
		errText := clientErrText(h.logger, err)
		h.recordExecution(int64(queryID), executionID, "failed", startTime, endTime, nil, 0, executionDuration, errText)

		if ingest.IsWriteRefusal(err) {
			// Refused, not failed: 503 and retryable, logged by reason (#676).
			return respondWriteRefused(c, err)
		}
		h.logger.Error().Err(err).Str("query_name", cq.Name).Msg("Continuous query execution failed")
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"error": "Execution failed: " + errText,
		})
	}

	executionDuration := time.Since(start).Seconds()

	watermarkStatus := ""
	if src != nil {
		// The watermark moves to this run's end, as it always has: forward,
		// or back for an explicit end_time. A compare-and-set from the value
		// read above, so it cannot undo a run that moved it meanwhile; the
		// response says whether it took.
		h.ensureCQMirrored(c.Context(), int64(queryID))
		h.recordExecution(int64(queryID), executionID, "completed", startTime, endTime, nil, recordsWritten, executionDuration, "")
		watermarkStatus = h.commitWatermark(c.Context(), src, int64(queryID), readWatermark, endTime, cq.Database, cq.DestinationMeasurement)
	} else if err := h.recordExecutionAndUpdateTime(int64(queryID), executionID, startTime, endTime, recordsWritten, executionDuration); err != nil {
		// Record successful execution and update last processed time atomically
		h.logger.Error().Err(err).Int("query_id", queryID).Msg("Failed to record execution")
	}

	h.logger.Info().
		Str("query_name", cq.Name).
		Int64("records_written", recordsWritten).
		Float64("duration_seconds", executionDuration).
		Msg("Continuous query completed")

	return c.JSON(ExecuteCQResponse{
		QueryID:                int64(queryID),
		QueryName:              cq.Name,
		ExecutionID:            executionID,
		Status:                 "completed",
		StartTime:              startTime.Format(time.RFC3339),
		EndTime:                endTime.Format(time.RFC3339),
		RecordsRead:            nil,
		RecordsWritten:         recordsWritten,
		ExecutionTimeSeconds:   executionDuration,
		DestinationMeasurement: cq.DestinationMeasurement,
		DryRun:                 false,
		ExecutedAt:             time.Now().UTC().Format(time.RFC3339),
		WatermarkStatus:        watermarkStatus,
	})
}

// wrapSourceMeasurement rewrites `FROM <database>.<measurement>` in a
// continuous-query body into the given read_parquet(...) expression.
//
// Scope is deliberately narrow — only the `FROM db.measurement` form is matched
// (not JOIN, comma-joins, or quoted identifiers). A regex cannot safely
// distinguish a genuine table position from a same-named column qualifier
// (`db.m.field`) or a projection/GROUP BY column (`SELECT a, db.m`) without a
// real SQL tokenizer; widening the pattern to those forms silently corrupts
// valid queries (rewriting a table-valued function into
// a scalar position). Anything not matched here is left unchanged and fails
// loudly at query time rather than being mis-rewritten. Broader, parser-based
// source matching is tracked as a follow-up. See
// [[feedback_regex_sql_gating_is_leaky]].
//
// The expression is inserted verbatim, so '$' characters in the storage path
// are never read as regexp submatch references ($1, $name).
//
// A body that qualifies a column by the measurement's name (`cpu.usage`) gets
// the read named after the measurement, as /api/v1/query does (#1447, #1450):
// DuckDB names an unaliased read_parquet() relation "read_parquet", so
// `cpu.usage` failed to bind. The rule is aliasTableRef's, applied to the
// finished expression so the open-compaction exclusion still sees its closing
// parenthesis.
//
// The pattern runs on cqStructureView, a copy of the body with the inside of
// every literal, quoted identifier and comment blanked, so `FROM db.m` written
// inside one is not rewritten (#1487). Which spans are literals is
// MaskStringLiterals' reading of the body, the same one the validator uses.
// The copy has the body's length, so the splice goes into the body as
// written: nothing is unmasked, and comments outside the reference stay. A
// comment between FROM and the name is part of the replaced reference.
//
// A match is skipped when the byte on either side would continue an
// identifier in DuckDB, which Go's ASCII-only \b does not know: `$` and every
// byte of a multi-byte UTF-8 character. `FROM prod.cpué` names a different
// table, and rewriting its prefix would leave `é` as an alias of this one.
func wrapSourceMeasurement(query, database, measurement, readParquetExpr string) string {
	pattern := regexp.MustCompile(`(?i)\bFROM\s+` + regexp.QuoteMeta(database) + `\.` + regexp.QuoteMeta(measurement) + `\b`)
	view := cqStructureView(query)
	matches := pattern.FindAllStringIndex(view, -1)
	if matches == nil {
		return query
	}
	// The qualifier scan needs literals masked and comments gone; it only
	// yields names, so its offsets need not line up with query's.
	masked, masks := sqlutil.MaskStringLiterals(query, true)
	// As on the query path: a FROM inside EXTRACT/TRIM/SUBSTRING does not
	// start a table reference (`EXTRACT(epoch FROM cpu.time)` qualifies).
	masked, _ = sqlutil.MaskFromKeywordsInFunctionBodies(masked)
	masked = stripSQLComments(masked, true)
	qualified := qualifierNames(masked, makeIdentResolver(sqlutil.IdentifierNames(masks)))

	var b strings.Builder
	last := 0
	for _, m := range matches {
		if m[0] > 0 && continuesIdentifier(view[m[0]-1]) || m[1] < len(view) && continuesIdentifier(view[m[1]]) {
			continue
		}
		b.WriteString(query[last:m[0]])
		expr := readParquetExpr
		if !cqSourceKeepsOwnName(view, m[1]) {
			expr = aliasTableRef(expr, view, m[1], measurement, true, qualified)
		}
		b.WriteString("FROM ")
		b.WriteString(expr)
		last = m[1]
	}
	b.WriteString(query[last:])
	return b.String()
}

// continuesIdentifier reports whether c, next to a word, would extend it into
// one identifier in DuckDB though Go's \b sees a boundary there.
func continuesIdentifier(c byte) bool {
	return c == '$' || c >= 0x80
}

// cqStructureView returns query with the inside of every string literal,
// quoted identifier, dollar-quoted string and comment replaced by spaces. Quote
// bytes are kept, so they still end a word for the FROM pattern, and the result
// has query's length, so an offset in it is an offset in query.
//
// The literals are the ones MaskStringLiterals finds, read off its output
// alongside the query: a placeholder is consumed only where the query holds
// that mask's original text, so a word in the query shaped like a placeholder
// is never taken for one. If the two ever disagree, the whole query is blanked
// and nothing is rewritten; the body then fails in DuckDB rather than running
// a rewrite Arc could not place.
func cqStructureView(query string) string {
	masked, masks := sqlutil.MaskStringLiterals(query, true)
	originals := make(map[string]string, len(masks))
	for _, m := range masks {
		originals[m.Placeholder] = m.Original
	}
	view := []byte(query)
	blank := func(from, to int) {
		for k := from; k < to; k++ {
			view[k] = ' '
		}
	}
	r := 0
	for m := 0; m < len(masked); {
		if ph := placeholderAt(masked, m); ph != "" {
			if orig, ok := originals[ph]; ok && strings.HasPrefix(query[r:], orig) {
				blank(r+1, r+len(orig)-1)
				r += len(orig)
				m += len(ph)
				continue
			}
		}
		if r >= len(query) || query[r] != masked[m] {
			return strings.Repeat(" ", len(query))
		}
		r++
		m++
	}
	if r != len(query) {
		return strings.Repeat(" ", len(query))
	}
	// Comments, on the copy: a quote or comment marker inside a literal is
	// already blank. Block comments nest in DuckDB.
	for i := 0; i < len(view); {
		switch {
		case i+1 < len(view) && view[i] == '-' && view[i+1] == '-':
			j := i
			for j < len(view) && view[j] != '\n' && view[j] != '\r' {
				j++
			}
			blank(i, j)
			i = j
		case i+1 < len(view) && view[i] == '/' && view[i+1] == '*':
			j, depth := i+2, 1
			for j < len(view) && depth > 0 {
				switch {
				case j+1 < len(view) && view[j] == '/' && view[j+1] == '*':
					depth++
					j += 2
				case j+1 < len(view) && view[j] == '*' && view[j+1] == '/':
					depth--
					j += 2
				default:
					j++
				}
			}
			blank(i, j)
			i = j
		default:
			i++
		}
	}
	return string(view)
}

// placeholderAt returns the __STR_n__ or __IDENT_n__ placeholder starting at
// i in s, or "".
func placeholderAt(s string, i int) string {
	rest := s[i:]
	var n int
	switch {
	case strings.HasPrefix(rest, "__STR_"):
		n = len("__STR_")
	case strings.HasPrefix(rest, "__IDENT_"):
		n = len("__IDENT_")
	default:
		return ""
	}
	d := n
	for d < len(rest) && rest[d] >= '0' && rest[d] <= '9' {
		d++
	}
	if d == n || !strings.HasPrefix(rest[d:], "__") {
		return ""
	}
	return rest[:d+2]
}

// cqSourceKeepsOwnName is keepsOwnName for the raw text a continuous-query
// body is rewritten in: keepsOwnName expects masked, comment-free SQL. It
// looks past comments, and treats a quoted word as the reference's own alias.
// A match the name continues past (`FROM db.m.field`) is not a whole table
// reference, so it is left as it was.
func cqSourceKeepsOwnName(query string, end int) bool {
	if end < len(query) && query[end] == '.' {
		return true
	}
	i := skipSQLSpaceAndComments(query, end)
	if i < len(query) && query[i] == '"' {
		return true
	}
	return keepsOwnName(query, i)
}

// skipSQLSpaceAndComments returns the offset of the first byte at or after i
// that is neither whitespace nor inside a -- or /* */ comment.
func skipSQLSpaceAndComments(sql string, i int) int {
	for {
		i = skipSQLSpace(sql, i)
		switch {
		case strings.HasPrefix(sql[i:], "--"):
			for i < len(sql) && sql[i] != '\n' && sql[i] != '\r' {
				i++
			}
		case strings.HasPrefix(sql[i:], "/*"):
			if j := strings.Index(sql[i+2:], "*/"); j >= 0 {
				i += 2 + j + 2
			} else {
				return len(sql)
			}
		default:
			return i
		}
	}
}

// executeAggregation runs the aggregation query and writes results.
// startTime is the window's inclusive left boundary — it stamps output rows
// when the aggregation query does not select a time column, so re-runs of the
// same window land on the same (tags, time), and an identical one collapses at
// compaction (#521, #1232).
// The window's end time is intentionally unused here: output rows are labelled by
// the window START (bucket-start convention), so only startTime is needed.
// SetFieldSchema installs the field schema registry (#914).
func (h *ContinuousQueryHandler) SetFieldSchema(r *fieldschema.Registry) { h.fieldSchema = r }

func (h *ContinuousQueryHandler) executeAggregation(ctx context.Context, cq *ContinuousQuery, query string, startTime, _ time.Time) (int64, error) {
	// SECURITY: re-validate the stored definition before running it.
	//
	// validateCQQuery gates create and update, but a definition is a row that
	// outlives the request that wrote it: it re-executes on a schedule, and
	// nothing re-checked it in between. Three ways a body reaches this point
	// unvalidated by the CURRENT rules — a row stored before validateCQQuery
	// existed at all (which, per its own doc comment, reached DuckDB with no
	// validation whatsoever), a row stored by an older build whose validator
	// knew fewer cases, and a row written directly to the shared auth SQLite.
	//
	// Validating here rather than in the callers covers all of them at once:
	// the scheduler (ExecuteCQ), the admin execute endpoint, and any future
	// caller. It is also why this is worth more now than when it was first
	// raised — ValidateSQLRequest has since learned the relation-introducing
	// keywords, so re-validating retroactively protects legacy bodies against
	// a class their original validator could not see.
	//
	// The query arrives with {start_time}/{end_time} already substituted by
	// both callers, so this validates the exact statement rather than
	// validateCQQuery's representative probe.
	//
	// A body that fails is surfaced, not swallowed: both callers record a
	// "failed" execution carrying this error, readable via
	// GET /api/v1/continuous_queries/:id/executions.
	canonicalSQL, err := ValidateSQLRequest(query)
	if err != nil {
		return 0, fmt.Errorf("stored continuous-query definition %q is not valid SQL to execute: %w", cq.Name, err)
	}
	query = canonicalSQL

	// A run whose output would be refused (fenced, or WAL volume disk
	// pressure, #676) fails before it queries: the aggregation can spill to
	// the same volume. Both callers record a failed execution and leave
	// last_processed_time alone, so the next scheduled run covers the window.
	if h.arrowBuffer != nil {
		if err := h.arrowBuffer.CheckIngestGate(); err != nil {
			return 0, fmt.Errorf("failed to write records: %w", err)
		}
	}

	// SECURITY: the stored database name is re-checked for the same reason the
	// query above is. It becomes a storage path segment on both sides of the
	// run — the source glob built below, and the destination write at the end
	// of this function — and the create/update boundary began applying Arc's
	// name rule to it only in #995. So a row stored by any build before that,
	// or by an older build, or written straight into the shared metadata
	// SQLite, can carry anything. handleUpdate was a fourth route until the
	// same change: it wrote database unconditionally, so a partial PUT stored
	// an empty one.
	//
	// GetStoragePath below already refuses the glob metacharacters, but that
	// is deliberately a weaker rule: ValidateKeySegment accepts leading dots
	// and underscores because it is the storage contract, not a name format
	// (see its doc comment). So "_schema" passes it, and a run writes real
	// rows into Arc's reserved root — where the database listing hides them
	// while table resolution still reads them, every storage-root walker
	// (retention, compaction, tiering, Iceberg, backup) skips them via
	// IsReservedRootDir, and the field-schema registry nests its own anchor
	// tree inside itself at _schema/_schema/.
	//
	// Checked here rather than in the callers so the scheduler, the admin
	// execute endpoint and any future caller are covered at once, and ahead of
	// GetStoragePath so the failure names the real cause rather than arriving
	// as an unusable-source error.
	//
	// No apostrophe in the message: the global log hook masks quoted spans
	// (internal/sql/forlog.go#MaskErrText), so a lone ' opens a span that never
	// closes and swallows the rest of the line. The %q values still mask in
	// logs, which is the project's posture; the full text reaches the operator
	// through the recorded execution, which is not sanitized.
	if !isValidDatabaseName(cq.Database) {
		return 0, fmt.Errorf("stored continuous-query definition %q has an invalid database name: %q", cq.Name, cq.Database)
	}
	if storage.IsWarehouseRootName(cq.Database) {
		return 0, fmt.Errorf("stored continuous-query definition %q targets database %q, which is reserved for the Iceberg warehouse", cq.Name, cq.Database)
	}

	// SECURITY: and the stored measurement names, for the same reason and in
	// the same place. Both are storage path segments of the run — the source
	// glob built immediately below, and the destination write at the end of
	// this function — and until #1011 the create/update boundary applied no
	// rule at all to source_measurement and let a partial PUT blank
	// destination_measurement, so a stored row can carry anything.
	//
	// Each is checked against the rule its own boundary now applies, which is
	// not the same rule for both: see validateCQDefinition for why a read
	// measurement gets the storage-segment rule and a written one gets the
	// create-time name rule.
	//
	// The source check is mostly about the error. GetStoragePath below already
	// refuses a separator, a glob, "..", an empty value and an over-long
	// segment, so what this adds is the leading-dot rule and a failure that
	// names the field instead of arriving as "has an unusable source" — plus
	// the property that the boundary and the run apply one predicate, which is
	// what stops the next drift.
	//
	// The destination check is where the consequences are, and both only show
	// up after the run: an empty destination made the write succeed into a key
	// with an empty segment, which every caller recorded as a SUCCESSFUL
	// execution while the rows died at flush; and a destination of "a/b" wrote
	// db/a/b/{y}/{m}/{d}/{h}/a/b_*.parquet, which ValidateKey accepts because
	// each segment is legal on its own. Those rows are not orphaned, they are
	// worse: the measurement glob is recursive, so they read back as part of
	// measurement "a", retention deletes them under that name, and Iceberg
	// exports them into that table. Checked before the query runs rather than
	// before the write, so an aggregation whose output can never land does not
	// execute at all.
	if err := validateCQSourceMeasurement(cq.SourceMeasurement); err != nil {
		return 0, fmt.Errorf("stored continuous-query definition %q has an invalid source measurement name: %q: %w", cq.Name, cq.SourceMeasurement, err)
	}
	if !isValidMeasurementName(cq.DestinationMeasurement) {
		return 0, fmt.Errorf("stored continuous-query definition %q has an invalid destination measurement name: %q", cq.Name, cq.DestinationMeasurement)
	}

	// Build storage path for source measurement (supports local, S3, Azure)
	measurementPath, err := storage.GetStoragePath(h.storage, cq.Database, cq.SourceMeasurement)
	if err != nil {
		return 0, fmt.Errorf("continuous query %q has an unusable source: %w", cq.Name, err)
	}

	// Replace the `FROM database.measurement` reference with the read of its
	// files (e.g. FROM production.cpu). Only the qualified form is matched, and
	// a CTE is never referenced qualified, so a CTE named after the source
	// measurement (`WITH cpu AS (SELECT … FROM prod.cpu) … FROM cpu`) needs no
	// exception: skipping the rewrite for it, as this once did, left the CTE's
	// own `FROM prod.cpu` unrewritten and the query failed (#1487).
	//
	// This runs after the definition was re-validated above, which refuses
	// nested block comments. cqStructureView finds literals with
	// MaskStringLiterals, which ends a comment at its first `*/`, so it reads a
	// nested comment as DuckDB does only because the validator never lets one
	// through.
	// A read in flight, from before its exclusions are read until its rows
	// are in memory (internal/readgate). A job that swaps files waits for
	// it: a run that bound after the swap with the exclusions from before it
	// would aggregate without the swapped rows and write that back for good.
	entered, leaveRead := h.reads.EnterAt()
	defer leaveRead()
	// Stopped if this node loses its cluster read lease (readgate.Bind).
	ctx, cancelRead := context.WithCancel(ctx)
	defer h.reads.Bind(entered, ctx, cancelRead)()
	wrappedQuery := wrapSourceMeasurement(query, cq.Database, cq.SourceMeasurement, h.sourceRead(ctx, cq, measurementPath))

	h.logger.Debug().Str("query", sqlutil.ForLog(wrappedQuery)).Msg("Executing wrapped query")

	// Execute query using DuckDB
	// With the run's context: without it the statement waited for a pooled
	// connection, and ran, with no bound at all, past the run's own timeout.
	// The same context ends when the scheduler stops this query's job (the
	// query was updated or deleted, or the scheduler reloaded): the run then
	// fails, its window is not marked done, and the next run covers it.
	rows, err := h.db.QueryContext(ctx, wrappedQuery)
	if err != nil {
		return 0, fmt.Errorf("query execution failed: %w", err)
	}
	defer rows.Close()

	h.warnDuplicateResultColumns(cq, rows)
	records, err := scanCQRecords(rows)
	if err != nil {
		return 0, err
	}
	leaveRead() // the rows are read; what follows writes them

	h.logger.Info().Int("record_count", len(records)).Msg("Aggregation query returned records")

	if len(records) == 0 {
		return 0, nil
	}

	// Write aggregated results to destination measurement using arrow buffer
	if h.arrowBuffer == nil {
		return 0, fmt.Errorf("arrow buffer not initialized")
	}

	// Convert row-based records to columnar format for WriteColumnarDirect
	// First, collect all column names
	columnSet := make(map[string]bool)
	for _, record := range records {
		for col := range record {
			columnSet[col] = true
		}
	}

	// Initialize columnar data structure
	columnarData := make(map[string][]interface{})
	for col := range columnSet {
		columnarData[col] = make([]interface{}, 0, len(records))
	}

	// Fill columnar data from records
	for _, record := range records {
		for col := range columnSet {
			val, ok := record[col]
			if !ok {
				val = nil
			}

			// Handle time field - convert to int64 microseconds (required by ArrowBuffer)
			if col == "time" && val != nil {
				switch t := val.(type) {
				case int64:
					// Already microseconds, keep as int64
					val = t
				case float64:
					val = int64(t)
				case time.Time:
					val = t.UnixMicro()
				case string:
					if parsed, err := time.Parse(time.RFC3339, t); err == nil {
						val = parsed.UTC().UnixMicro()
					}
				}
			}

			columnarData[col] = append(columnarData[col], val)
		}
	}

	// Ensure time column exists (as int64 microseconds).
	// When the aggregation query does not select a time column, stamp every row
	// with the WINDOW START time — not time.Now() (#521). time.Now() gave rows a
	// wall-clock ingestion timestamp (wrong for a time-series) and made a re-run
	// of the same window produce rows with a DIFFERENT timestamp, so they could
	// never be deduped. The window start is stable across re-runs, so an
	// identical re-emission collapses at compaction; one whose values differ is
	// kept beside it (#1232).
	if _, hasTime := columnarData["time"]; !hasTime {
		windowMicro := startTime.UTC().UnixMicro()
		times := make([]interface{}, len(records))
		for i := range times {
			times[i] = windowMicro
		}
		columnarData["time"] = times
	}

	// Determine which declared tag columns are actually present in the output.
	// A tag name that isn't an output column must NOT reach the Parquet arc:tags
	// metadata: compaction's dedup groups by `"<tag>", "time"` from that
	// metadata, and a name with no matching column fails to bind and wedges the
	// whole partition (it can never compact). Intersecting here makes a stale or
	// mistaken tag_columns entry harmless rather than a compaction wedge (#521).
	var tagColumns []string
	for _, name := range cq.TagColumns {
		if _, ok := columnarData[name]; ok {
			tagColumns = append(tagColumns, name)
		} else {
			h.logger.Warn().
				Str("query_name", cq.Name).
				Str("tag_column", name).
				Msg("Declared tag_column is not an output column of the CQ; skipping (would otherwise wedge compaction)")
		}
	}

	// Output without tag columns is marked arc:dedup_exact (#521, #1232), which opts it
	// into exact-row dedup at compaction, keyed by time: an identical copy of a
	// window (a WAL replay) collapses, and a re-run whose values differ is kept
	// beside the original (#1232). Every such output is marked — exact-row dedup
	// cannot delete a row that differs, so no shape of output makes the marker
	// unsafe. Output with tag columns is deduped the same way through arc:tags.
	dedupTime := len(tagColumns) == 0

	// Write using WriteColumnarRecord so TagColumns (and the dedup-time marker)
	// are preserved as Parquet metadata, enabling compaction to dedup CQ output.
	// This goes through the identical buffer/flush/WAL path as WriteColumnarDirect.
	record := &models.ColumnarRecord{
		Measurement: cq.DestinationMeasurement,
		Columnar:    true,
		Columns:     columnarData,
		TagColumns:  tagColumns,
		DedupTime:   dedupTime,
	}
	// An output column Arc could not read back fails the run, naming the
	// alias, rather than breaking the destination measurement (#1342).
	if _, drops, _ := ingest.FilterRecordNames(record, h.arrowBuffer.KnownColumns(cq.Database)); len(drops) > 0 {
		return 0, fmt.Errorf("output column %q of measurement %q cannot be stored: %s; rename it in the query (AS ...)",
			ingest.TruncateColumnName(drops[0].Column), cq.DestinationMeasurement, drops[0].Reason)
	}
	if err := h.arrowBuffer.WriteColumnarRecord(ctx, cq.Database, record); err != nil {
		return 0, fmt.Errorf("failed to write records: %w", err)
	}

	return int64(len(records)), nil
}

// cqSkipLogEvery samples the log of runs skipped because writes are refused.
const cqSkipLogEvery = time.Minute

// logSkippedRun logs a run skipped because writes are refused, at most once
// every cqSkipLogEvery across all continuous queries.
// ErrNoReadLease is a run refused because this node may not read now: on a
// cluster whose nodes share one object store, its cluster state may be behind
// the leader's (cluster/read_lease.go). Retryable; the window is kept.
var ErrNoReadLease = errors.New("this node cannot read now")

// logSkippedRead logs runs skipped for want of a read lease, at most once a
// minute.
func (h *ContinuousQueryHandler) logSkippedRead(name string, err error) {
	now := time.Now().UnixNano()
	last := h.lastReadSkipLogNano.Load()
	if now-last < int64(cqSkipLogEvery) || !h.lastReadSkipLogNano.CompareAndSwap(last, now) {
		return
	}
	h.logger.Warn().Err(err).Str("query_name", name).
		Msg("Continuous query runs skipped: this node's cluster state may be behind the leader's (retryable); the next run covers the window (sampled: at most one line a minute)")
}

func (h *ContinuousQueryHandler) logSkippedRun(name string, err error) {
	now := time.Now().UnixNano()
	last := h.lastSkipLogNano.Load()
	if now-last < int64(cqSkipLogEvery) || !h.lastSkipLogNano.CompareAndSwap(last, now) {
		return
	}
	h.logger.Warn().Err(err).Str("query_name", name).
		Msg("Continuous query runs skipped: writes are refused on this node (retryable); the next run covers the window (sampled: at most one line a minute)")
}

// handleGetExecutions returns execution history for a query
func (h *ContinuousQueryHandler) handleGetExecutions(c *fiber.Ctx) error {
	queryID, err := c.ParamsInt("id")
	if err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"error": "Invalid query ID"})
	}

	// An ID with no continuous query has no history to list: 404, as GET
	// /:id answers, rather than a 200 with an empty one.
	if _, err := h.getQuery(int64(queryID)); isCQWait(err) {
		return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{"error": err.Error()})
	} else if err != nil {
		return c.Status(fiber.StatusNotFound).JSON(fiber.Map{"error": "Continuous query not found"})
	}

	limit := c.QueryInt("limit", 50)

	rows, err := h.sqliteDB.Query(`
		SELECT id, query_id, execution_id, execution_time, status, start_time, end_time, records_read, records_written, execution_duration_seconds, error_message
		FROM continuous_query_executions
		WHERE query_id = ?
		ORDER BY execution_time DESC
		LIMIT ?
	`, queryID, limit)
	if err != nil {
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"error": "Failed to get executions",
		})
	}
	defer rows.Close()

	// Non-nil, so a continuous query that has not run yet lists [], not null.
	executions := []CQExecution{}
	for rows.Next() {
		var ex CQExecution
		if err := rows.Scan(&ex.ID, &ex.QueryID, &ex.ExecutionID, &ex.ExecutionTime, &ex.Status, &ex.StartTime, &ex.EndTime, &ex.RecordsRead, &ex.RecordsWritten, &ex.ExecutionDurationSeconds, &ex.ErrorMessage); err != nil {
			continue
		}
		executions = append(executions, ex)
	}

	return c.JSON(fiber.Map{
		"query_id":   queryID,
		"executions": executions,
	})
}

// getQuery retrieves a single query by ID
//
// Once the cluster holds continuous queries (#1324) the CQ and its watermark
// are the cluster's, never a row of this node's own.
func (h *ContinuousQueryHandler) getQuery(queryID int64) (*ContinuousQuery, error) {
	if src, err := h.readSource(); err != nil {
		return nil, err
	} else if src != nil {
		return h.clusterQuery(src, queryID)
	}
	row := h.sqliteDB.QueryRow(`
		SELECT
			cq.id, cq.name, cq.description, cq.database, cq.source_measurement, cq.destination_measurement,
			cq.query, cq.interval, cq.tag_columns, cq.retention_days, cq.delete_source_after_days, cq.is_active,
			cq.last_processed_time, cq.created_at, cq.updated_at,
			cqe.execution_time, cqe.status, cqe.records_written
		FROM continuous_queries cq
		LEFT JOIN (
			SELECT query_id, execution_time, status, records_written
			FROM continuous_query_executions
			WHERE id IN (SELECT MAX(id) FROM continuous_query_executions GROUP BY query_id)
		) cqe ON cq.id = cqe.query_id
		WHERE cq.id = ?
	`, queryID)

	var q ContinuousQuery
	var tagColumnsRaw *string
	err := row.Scan(
		&q.ID, &q.Name, &q.Description, &q.Database, &q.SourceMeasurement, &q.DestinationMeasurement,
		&q.Query, &q.Interval, &tagColumnsRaw, &q.RetentionDays, &q.DeleteSourceAfterDays, &q.IsActive,
		&q.LastProcessedTime, &q.CreatedAt, &q.UpdatedAt,
		&q.LastExecutionTime, &q.LastExecutionStatus, &q.LastRecordsWritten,
	)
	if err != nil {
		return nil, err
	}
	tags, decErr := decodeTagColumns(tagColumnsRaw)
	if decErr != nil {
		h.logger.Warn().Err(decErr).Str("query_name", q.Name).
			Msg("Ignoring corrupt tag_columns; CQ output is written without tags until it is re-saved (#521)")
	}
	q.TagColumns = tags

	return &q, nil
}

// getQueries retrieves all queries with optional filters
func (h *ContinuousQueryHandler) getQueries(database, isActiveStr string) ([]ContinuousQuery, error) {
	if src, err := h.readSource(); err != nil {
		return nil, err
	} else if src != nil {
		return h.clusterQueries(src, database, isActiveStr), nil
	}
	query := `
		SELECT
			cq.id, cq.name, cq.description, cq.database, cq.source_measurement, cq.destination_measurement,
			cq.query, cq.interval, cq.tag_columns, cq.retention_days, cq.delete_source_after_days, cq.is_active,
			cq.last_processed_time, cq.created_at, cq.updated_at,
			cqe.execution_time, cqe.status, cqe.records_written
		FROM continuous_queries cq
		LEFT JOIN (
			SELECT query_id, execution_time, status, records_written
			FROM continuous_query_executions
			WHERE id IN (SELECT MAX(id) FROM continuous_query_executions GROUP BY query_id)
		) cqe ON cq.id = cqe.query_id
	`

	var whereClauses []string
	var args []interface{}

	if database != "" {
		whereClauses = append(whereClauses, "cq.database = ?")
		args = append(args, database)
	}

	if isActiveStr != "" {
		isActive := isActiveStr == "true"
		whereClauses = append(whereClauses, "cq.is_active = ?")
		args = append(args, isActive)
	}

	if len(whereClauses) > 0 {
		query += " WHERE " + strings.Join(whereClauses, " AND ")
	}

	query += " ORDER BY cq.created_at DESC"

	rows, err := h.sqliteDB.Query(query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var queries []ContinuousQuery
	for rows.Next() {
		var q ContinuousQuery
		var tagColumnsRaw *string
		if err := rows.Scan(
			&q.ID, &q.Name, &q.Description, &q.Database, &q.SourceMeasurement, &q.DestinationMeasurement,
			&q.Query, &q.Interval, &tagColumnsRaw, &q.RetentionDays, &q.DeleteSourceAfterDays, &q.IsActive,
			&q.LastProcessedTime, &q.CreatedAt, &q.UpdatedAt,
			&q.LastExecutionTime, &q.LastExecutionStatus, &q.LastRecordsWritten,
		); err != nil {
			continue
		}
		tags, decErr := decodeTagColumns(tagColumnsRaw)
		if decErr != nil {
			h.logger.Warn().Err(decErr).Str("query_name", q.Name).
				Msg("Ignoring corrupt tag_columns; CQ output is written without tags until it is re-saved (#521)")
		}
		q.TagColumns = tags
		queries = append(queries, q)
	}

	return queries, nil
}

// recordExecutionAndUpdateTime atomically records a successful execution and updates
// the last processed time in a single SQLite transaction. This prevents partial state
// where execution is recorded but last_processed_time is stale (causing time window overlap).
func (h *ContinuousQueryHandler) recordExecutionAndUpdateTime(queryID int64, executionID string, startTime, endTime time.Time, recordsWritten int64, duration float64) error {
	tx, err := h.sqliteDB.Begin()
	if err != nil {
		return fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer tx.Rollback()

	_, err = tx.Exec(`
		INSERT INTO continuous_query_executions
		(query_id, execution_id, status, start_time, end_time, records_read, records_written, execution_duration_seconds, error_message)
		VALUES (?, ?, 'completed', ?, ?, NULL, ?, ?, NULL)
	`, queryID, executionID, startTime.Format(time.RFC3339), endTime.Format(time.RFC3339), recordsWritten, duration)
	if err != nil {
		return fmt.Errorf("failed to record execution: %w", err)
	}

	_, err = tx.Exec(`
		UPDATE continuous_queries SET last_processed_time = ? WHERE id = ?
	`, endTime.Format(time.RFC3339), queryID)
	if err != nil {
		return fmt.Errorf("failed to update last processed time: %w", err)
	}

	return tx.Commit()
}

// recordExecution records an execution in the database
func (h *ContinuousQueryHandler) recordExecution(queryID int64, executionID, status string, startTime, endTime time.Time, recordsRead *int64, recordsWritten int64, duration float64, errorMessage string) {
	var errMsg *string
	if errorMessage != "" {
		errMsg = &errorMessage
	}

	_, err := h.sqliteDB.Exec(`
		INSERT INTO continuous_query_executions
		(query_id, execution_id, status, start_time, end_time, records_read, records_written, execution_duration_seconds, error_message)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, queryID, executionID, status, startTime.Format(time.RFC3339), endTime.Format(time.RFC3339), recordsRead, recordsWritten, duration, errMsg)

	if err != nil {
		h.logger.Error().Err(err).Msg("Failed to record execution")
	}
}

// encodeTagColumns serializes the tag column list for storage as a SQLite TEXT
// column. An empty/nil list encodes to NULL (stored as a nil *string) so the
// column round-trips cleanly and pre-migration rows read back as no tags.
func encodeTagColumns(tags []string) (*string, error) {
	if len(tags) == 0 {
		return nil, nil
	}
	b, err := json.Marshal(tags)
	if err != nil {
		return nil, err
	}
	s := string(b)
	return &s, nil
}

// decodeTagColumns parses the JSON tag column list read from SQLite. A NULL or
// empty value (pre-migration rows, or CQs created without tags) decodes to nil
// with no error. A non-empty value that fails to parse (corruption, a bad manual
// edit) returns an error so the caller can warn — silently returning nil would
// drop the CQ's tag columns from its output metadata with no signal.
func decodeTagColumns(raw *string) ([]string, error) {
	if raw == nil || *raw == "" {
		return nil, nil
	}
	var tags []string
	if err := json.Unmarshal([]byte(*raw), &tags); err != nil {
		return nil, fmt.Errorf("corrupt tag_columns value %q: %w", *raw, err)
	}
	return tags, nil
}

// validateTagColumns rejects tag column names that aren't safe SQL identifiers.
// The names are emitted verbatim into the Parquet arc:tags metadata and later
// interpolated into compaction's dedup query as `"<name>"`, so an
// unsafe name must never reach storage — validate at the API boundary. Rules
// match internal/compaction/dedup.go#isValidIdentifier (alphanumeric, '_', '-').
func validateTagColumns(tags []string) error {
	for _, name := range tags {
		if name == "" {
			return fmt.Errorf("tag column name must not be empty")
		}
		// "time" is never a valid tag: compaction always appends "time" to the
		// dedup key, so declaring it would group by "time", "time".
		if strings.EqualFold(name, "time") {
			return fmt.Errorf("tag column %q is reserved: time is always part of the dedup key and must not be listed", name)
		}
		// Arc does not store a column whose name starts with '_', so such a tag
		// would name nothing in the output files (#1258).
		if strings.HasPrefix(name, "_") {
			return fmt.Errorf("invalid tag column %q: names starting with an underscore are not stored", name)
		}
		for _, c := range name {
			if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '-') {
				return fmt.Errorf("invalid tag column %q: only alphanumeric, underscore, and hyphen are allowed", name)
			}
		}
	}
	return nil
}

// updateLastProcessedTime updates the last processed time for a query
func (h *ContinuousQueryHandler) updateLastProcessedTime(queryID int64, processedTime time.Time) {
	_, err := h.sqliteDB.Exec(`
		UPDATE continuous_queries SET last_processed_time = ? WHERE id = ?
	`, processedTime.Format(time.RFC3339), queryID)

	if err != nil {
		h.logger.Error().Err(err).Msg("Failed to update last processed time")
	}
}

// validateCQQuery runs the shared SQL validator over a continuous-query
// definition before it is stored.
//
// SECURITY: the CQ body is user-supplied SQL that executeAggregation later runs
// verbatim on the shared DuckDB handle. Before this check it reached DuckDB with
// no validation at all — no I/O-function denylist, no replacement-scan check, no
// multi-statement rejection — so a stored CQ could read any file inside the
// sandbox's allowlisted storage root (every tenant's Parquet) or mutate session
// state via ATTACH/INSTALL/LOAD. The endpoint is admin-gated, but an admin token
// is not meant to be a DuckDB shell, and the definition persists and re-executes
// on a schedule long after the request that created it.
// (GHSA-wmjj-g8xc-6hwr adversarial review, H3.)
//
// The {start_time}/{end_time} placeholders are substituted with quoted RFC3339
// timestamps at execution (see executeAggregation), so they are replaced with
// representative literals here — validating the raw form would leave a bare
// `{start_time}` token in the statement and produce spurious parse-shaped input.
func validateCQQuery(query string) error {
	if strings.TrimSpace(query) == "" {
		return nil // emptiness is reported by the caller's own required-field check
	}
	probe := strings.ReplaceAll(query, "{start_time}", "'2026-01-01T00:00:00Z'")
	probe = strings.ReplaceAll(probe, "{end_time}", "'2026-01-01T01:00:00Z'")
	if _, err := ValidateSQLRequest(probe); err != nil {
		return fmt.Errorf("invalid query: %w", err)
	}
	return nil
}

// cqUUIDColumns reports which result columns are UUID. duckdb-go scans UUID,
// BLOB and GEOMETRY all as []byte, and ingest stores a []byte as a binary
// column (#440); only the DuckDB type tells them apart.
func cqUUIDColumns(rows *sql.Rows, n int) []bool {
	out := make([]bool, n)
	cts, err := rows.ColumnTypes()
	if err != nil || len(cts) != n {
		return out
	}
	for i, ct := range cts {
		out[i] = strings.EqualFold(ct.DatabaseTypeName(), "UUID")
	}
	return out
}

// cqUUIDText writes a UUID as its text, as every other Arc output shows it;
// BLOB and GEOMETRY (WKB) stay bytes.
func cqUUIDText(v interface{}) interface{} {
	if b, ok := v.([]byte); ok && len(b) == 16 {
		return uuid.UUID(b).String()
	}
	return v
}

// cqDuplicateColumns returns, sorted and each once, the names that occur
// more than once among a result's columns. Rows are keyed by column name, so
// the later column of a name wins, which is what a query like
// SELECT *, date_trunc('hour', time) AS time means. A source column whose
// name holds a NUL byte also lands here: DuckDB hands result names out as C
// strings, cut at the NUL, so "host\x00x" beside "host" reads as a second
// "host" and its value silently replaces the real one. Ingest refuses NUL in
// names now; older files can still hold them, so the run logs a warning.
func cqDuplicateColumns(columns []string) []string {
	seen := make(map[string]int, len(columns))
	var dups []string
	for _, c := range columns {
		seen[c]++
		if seen[c] == 2 {
			dups = append(dups, c)
		}
	}
	sort.Strings(dups)
	return dups
}

// warnDuplicateResultColumns logs, once per run, the result column names
// that occur more than once; the later column of each is written.
func (h *ContinuousQueryHandler) warnDuplicateResultColumns(cq *ContinuousQuery, rows *sql.Rows) {
	columns, err := rows.Columns()
	if err != nil {
		return // scanCQRecords reports it
	}
	dups := cqDuplicateColumns(columns)
	if len(dups) == 0 {
		return
	}
	quoted := make([]string, len(dups))
	for i, d := range dups {
		quoted[i] = ingest.QuoteColumnName(d)
	}
	h.logger.Warn().
		Int64("query_id", cq.ID).
		Str("query_name", cq.Name).
		Strs("columns", quoted).
		Msg("Continuous query result has more than one column of a name; the later one is written. " +
			"If the query does not mean that, a source column whose name holds a NUL byte may be cut to this name: " +
			"run scripts/find-nul-column-names.sh, or leave such columns out with SELECT COLUMNS(lambda c: NOT contains(c, chr(0)))")
}

// scanCQRecords reads a continuous query's result rows into records keyed
// by column name. A UUID column is written as its text (#440).
func scanCQRecords(rows *sql.Rows) ([]map[string]interface{}, error) {
	// Get column names
	columns, err := rows.Columns()
	if err != nil {
		return nil, fmt.Errorf("failed to get columns: %w", err)
	}
	uuidCol := cqUUIDColumns(rows, len(columns))

	// Read all results
	var records []map[string]interface{}
	for rows.Next() {
		// Create slice of interface{} to scan into
		values := make([]interface{}, len(columns))
		valuePtrs := make([]interface{}, len(columns))
		for i := range values {
			valuePtrs[i] = &values[i]
		}

		if err := rows.Scan(valuePtrs...); err != nil {
			return nil, fmt.Errorf("failed to scan row: %w", err)
		}

		// Convert to map
		record := make(map[string]interface{})
		for i, col := range columns {
			if uuidCol[i] {
				values[i] = cqUUIDText(values[i])
			}
			record[col] = cqStorableValue(values[i])
		}
		records = append(records, record)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("row iteration error: %w", err)
	}

	return records, nil
}

// cqStorableValue turns a result value the write pipeline has no column type
// for into the one it stores for that kind elsewhere: a DECIMAL result
// (duckdb.Decimal) into a float64 and a DATE or TIMESTAMP result (time.Time)
// into epoch microseconds, as an imported timestamp is stored (the time
// column's own conversion then sees an int64). Before, a
// continuous query aggregating such a column failed to write ("unsupported
// column type ... duckdb.Decimal" / "time.Time"), e.g. sum() over a column
// ingest.decimal_columns declares (#2013). The decimal goes through its
// exact decimal string, which strconv.ParseFloat rounds correctly. Every
// other value is returned as it is.
func cqStorableValue(v interface{}) interface{} {
	switch t := v.(type) {
	case duckdb.Decimal:
		if t.Value == nil {
			return nil
		}
		f, err := strconv.ParseFloat(t.String(), 64)
		if err != nil {
			return t.Float64()
		}
		return f
	case time.Time:
		return t.UnixMicro()
	}
	return v
}
