package api

// #1988: with the cluster database registry, a database with no files is
// found on every node; once the registry decides, a stale marker is not a
// database.

import (
	"context"
	"errors"
	"io"
	"net/http/httptest"
	"os"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/basekick-labs/arc/internal/database"
	"github.com/basekick-labs/arc/internal/storage"
	"github.com/gofiber/fiber/v2"
	"github.com/rs/zerolog"
)

type registryFake struct {
	mu            sync.Mutex
	active        bool
	decides       bool
	names         map[string]bool
	registerErr   error
	unregisterErr error
	events        *[]string
	// lateName is registered by SyncDatabaseRegistry (a lagging node).
	lateName string
	synced   int
}

func (r *registryFake) SyncDatabaseRegistry(ctx context.Context) error {
	if _, ok := ctx.Deadline(); !ok {
		return errors.New("no deadline")
	}
	r.synced++
	if r.lateName != "" {
		r.mu.Lock()
		r.names[r.lateName] = true
		r.mu.Unlock()
	}
	return nil
}

func newRegistryFake(names ...string) *registryFake {
	r := &registryFake{active: true, names: map[string]bool{}}
	for _, n := range names {
		r.names[n] = true
	}
	return r
}

func (r *registryFake) DatabaseRegistryActive() bool  { return r.active }
func (r *registryFake) DatabaseRegistryDecides() bool { return r.decides }
func (r *registryFake) DatabaseRegistered(name string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.names[name]
}
func (r *registryFake) RegisteredDatabases() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, 0, len(r.names))
	for n := range r.names {
		out = append(out, n)
	}
	sort.Strings(out)
	return out
}
func (r *registryFake) RegisterDatabase(_ context.Context, name string) error {
	if r.registerErr != nil {
		return r.registerErr
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.names[name] = true
	return nil
}
func (r *registryFake) UnregisterDatabase(_ context.Context, name string) error {
	if r.events != nil {
		*r.events = append(*r.events, "unregister")
	}
	if r.unregisterErr != nil {
		return r.unregisterErr
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.names, name)
	return nil
}

func doReq(t *testing.T, app *fiber.App, method, target, body string) (int, string) {
	t.Helper()
	var rd io.Reader
	if body != "" {
		rd = strings.NewReader(body)
	}
	req := httptest.NewRequest(method, target, rd)
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := app.Test(req, testRequestTimeoutMS)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

// A database the registry holds, with no marker or file on this node (made
// on the primary, or lost from it in a failover), is found: GET, the list,
// and a create of it conflicts.
func TestRegisteredDatabaseWithoutMarkerExists(t *testing.T) {
	h, app, dir := setupTestDatabasesHandler(t, false)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	h.SetDatabaseRegistry(newRegistryFake("remote"))

	if status, body := doReq(t, app, "GET", "/api/v1/databases/remote", ""); status != fiber.StatusOK {
		t.Fatalf("GET: %d %s", status, body)
	}
	if status, body := doReq(t, app, "GET", "/api/v1/databases", ""); status != fiber.StatusOK || !strings.Contains(body, `"name":"remote"`) {
		t.Fatalf("list: %d %s", status, body)
	}
	if status, body := doReq(t, app, "POST", "/api/v1/databases", `{"name":"remote"}`); status != fiber.StatusConflict {
		t.Fatalf("create: %d %s", status, body)
	}
}

// A GET that would answer 404 syncs with the leader once first: a create
// answered on the primary may not be applied here yet.
func TestDatabaseGetSyncsBeforeNotFound(t *testing.T) {
	h, app, dir := setupTestDatabasesHandler(t, false)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	reg := newRegistryFake()
	reg.lateName = "justmade"
	h.SetDatabaseRegistry(reg)
	if status, body := doReq(t, app, "GET", "/api/v1/databases/justmade", ""); status != fiber.StatusOK {
		t.Fatalf("GET after a lagging create: %d %s", status, body)
	}
	if reg.synced != 1 {
		t.Fatalf("synced %d times, want 1", reg.synced)
	}
	reg.lateName = ""
	if status, _ := doReq(t, app, "GET", "/api/v1/databases/nosuch", ""); status != fiber.StatusNotFound {
		t.Fatalf("GET of an unknown database: %d", status)
	}
	// Without the registry on, no sync.
	reg.active = false
	before := reg.synced
	doReq(t, app, "GET", "/api/v1/databases/nosuch2", "")
	if reg.synced != before {
		t.Fatal("synced with the registry off")
	}
}

// A create registers the database; a registration that fails keeps the
// marker and answers 503 (it may still commit).
func TestDatabaseCreateRegisters(t *testing.T) {
	h, app, dir := setupTestDatabasesHandler(t, false)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	reg := newRegistryFake()
	h.SetDatabaseRegistry(reg)
	if status, body := doReq(t, app, "POST", "/api/v1/databases", `{"name":"made"}`); status != fiber.StatusCreated {
		t.Fatalf("create: %d %s", status, body)
	}
	if !reg.DatabaseRegistered("made") {
		t.Fatal("not registered")
	}
	reg.registerErr = errors.New("no leader")
	status, body := doReq(t, app, "POST", "/api/v1/databases", `{"name":"unconfirmed"}`)
	if status != fiber.StatusServiceUnavailable || !strings.Contains(body, "could not be confirmed") {
		t.Fatalf("create with a failing registry: %d %s", status, body)
	}
	if ok, _ := h.storage.Exists(context.Background(), "unconfirmed/.arc-database"); !ok {
		t.Fatal("the marker was removed after an ambiguous registration")
	}
	// Registry off (a node on an older build in the cluster): as before.
	reg.registerErr = nil
	reg.active = false
	if status, _ := doReq(t, app, "POST", "/api/v1/databases", `{"name":"plain"}`); status != fiber.StatusCreated || reg.DatabaseRegistered("plain") {
		t.Fatalf("create with the registry off: %d registered=%v", status, reg.DatabaseRegistered("plain"))
	}
}

// A delete removes the database from the registry before its marker; a
// failure keeps the marker so a retry finds the database.
func TestDatabaseDeleteUnregistersBeforeTheMarker(t *testing.T) {
	h, app, dir := setupTestDatabasesHandler(t, true)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	events := []string{}
	reg := newRegistryFake("db")
	reg.events = &events
	h.SetDatabaseRegistry(reg)
	ctx := context.Background()
	if err := h.storage.Write(ctx, "db/.arc-database", []byte("{}")); err != nil {
		t.Fatal(err)
	}
	reg.unregisterErr = errors.New("no leader")
	status, body := doReq(t, app, "DELETE", "/api/v1/databases/db?confirm=true", "")
	if status == fiber.StatusOK {
		t.Fatalf("delete with a failing unregister answered 200: %s", body)
	}
	if ok, _ := h.storage.Exists(ctx, "db/.arc-database"); !ok {
		t.Fatal("marker deleted although the registry kept the database")
	}
	reg.unregisterErr = nil
	if status, body := doReq(t, app, "DELETE", "/api/v1/databases/db?confirm=true", ""); status != fiber.StatusOK {
		t.Fatalf("retried delete: %d %s", status, body)
	}
	if reg.DatabaseRegistered("db") {
		t.Fatal("still registered")
	}
	if ok, _ := h.storage.Exists(ctx, "db/.arc-database"); ok {
		t.Fatal("marker kept")
	}
	// A database only the registry knows (the marker was on a former
	// primary) is deleted too.
	reg.names["onlyregistered"] = true
	if status, body := doReq(t, app, "DELETE", "/api/v1/databases/onlyregistered?confirm=true", ""); status != fiber.StatusOK {
		t.Fatalf("delete of a registry-only database: %d %s", status, body)
	}
	if reg.DatabaseRegistered("onlyregistered") {
		t.Fatal("registry-only database still registered")
	}
}

// Once the registry decides, a marker alone (one a former primary kept after
// a delete ran elsewhere) is not a database, and a create over it registers.
func TestStaleMarkerIgnoredOnceTheRegistryDecides(t *testing.T) {
	h, app, dir := setupTestDatabasesHandler(t, false)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	reg := newRegistryFake()
	h.SetDatabaseRegistry(reg)
	ctx := context.Background()
	if err := h.storage.Write(ctx, "stale/.arc-database", []byte("{}")); err != nil {
		t.Fatal(err)
	}
	// Before it decides (not backfilled yet), the marker counts, as before.
	if status, _ := doReq(t, app, "GET", "/api/v1/databases/stale", ""); status != fiber.StatusOK {
		t.Fatalf("GET before the registry decides: %d", status)
	}
	reg.decides = true
	if status, _ := doReq(t, app, "GET", "/api/v1/databases/stale", ""); status != fiber.StatusNotFound {
		t.Fatalf("GET of a stale marker: %d", status)
	}
	if _, body := doReq(t, app, "GET", "/api/v1/databases", ""); strings.Contains(body, `"stale"`) {
		t.Fatalf("stale marker listed: %s", body)
	}
	if got := showDatabasesWithRegistry(t, h.storage, reg); containsString(got, "stale") {
		t.Fatalf("SHOW DATABASES lists a stale marker: %v", got)
	}
	if status, body := doReq(t, app, "POST", "/api/v1/databases", `{"name":"stale"}`); status != fiber.StatusCreated {
		t.Fatalf("create over a stale marker: %d %s", status, body)
	}
	if !reg.DatabaseRegistered("stale") {
		t.Fatal("create over a stale marker did not register")
	}
	// A database written by ingest (files, no marker, no entry) still exists.
	if err := h.storage.Write(ctx, "ingested/cpu/2026/12/01/10/f.parquet", []byte("x")); err != nil {
		t.Fatal(err)
	}
	if status, _ := doReq(t, app, "GET", "/api/v1/databases/ingested", ""); status != fiber.StatusOK {
		t.Fatalf("GET of an ingested database: %d", status)
	}
}

// SHOW DATABASES lists a registered database with no directory here.
func TestShowDatabasesListsRegistered(t *testing.T) {
	h, _, dir := setupTestDatabasesHandler(t, false)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	reg := newRegistryFake("remote", "_hidden")
	if got := showDatabasesWithRegistry(t, h.storage, reg); !containsString(got, "remote") || containsString(got, "_hidden") {
		t.Fatalf("SHOW DATABASES = %v, want remote and not _hidden", got)
	}
}

// showDatabasesWithRegistry is showDatabases with the registry wired.
func showDatabasesWithRegistry(t *testing.T, backend storage.Backend, reg showDatabasesRegistry) []string {
	t.Helper()
	dir := t.TempDir()
	duck, err := database.New(&database.Config{MemoryLimit: "256MB", ThreadCount: 1, MaxConnections: 2, LocalStorageRoot: dir, TempDirectory: dir}, zerolog.Nop())
	if err != nil {
		t.Skipf("DuckDB: %v", err)
	}
	t.Cleanup(func() { duck.Close() })
	app := fiber.New()
	qh := NewQueryHandler(duck, backend, zerolog.Nop(), 30, 1000)
	qh.databaseRegistry = reg
	qh.RegisterRoutes(app)
	status, body := doReq(t, app, "POST", "/api/v1/query", `{"sql":"SHOW DATABASES"}`)
	if status != fiber.StatusOK {
		t.Fatalf("SHOW DATABASES: %d %s", status, body)
	}
	var out []string
	for _, part := range strings.Split(body, `["`)[1:] {
		out = append(out, part[:strings.Index(part, `"`)])
	}
	return out
}

// Found by its marker but not registered (before the backfill, or after a
// registration that could not be confirmed): the repeated create answers 409
// and records it.
func TestConflictingCreateRegistersAMarkerOnlyDatabase(t *testing.T) {
	h, app, dir := setupTestDatabasesHandler(t, false)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	reg := newRegistryFake()
	h.SetDatabaseRegistry(reg)
	if err := h.storage.Write(context.Background(), "markeronly/.arc-database", []byte("{}")); err != nil {
		t.Fatal(err)
	}
	if status, _ := doReq(t, app, "POST", "/api/v1/databases", `{"name":"markeronly"}`); status != fiber.StatusConflict {
		t.Fatalf("status %d, want 409", status)
	}
	if !reg.DatabaseRegistered("markeronly") {
		t.Fatal("the repeated create did not record the database")
	}
}

// caseFoldingBackend reports a storage root that folds letter case.
type caseFoldingBackend struct{ storage.Backend }

func (caseFoldingBackend) CaseFolds() bool { return true }

// On a volume that folds case, a create differing only in case from a
// database known only to the registry is refused; elsewhere it is a new name.
func TestCreateRefusesACaseVariantOfARegisteredDatabase(t *testing.T) {
	h, app, dir := setupTestDatabasesHandler(t, false)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	h.SetDatabaseRegistry(newRegistryFake("Metrics"))
	plain := h.storage
	h.storage = caseFoldingBackend{plain}
	if status, body := doReq(t, app, "POST", "/api/v1/databases", `{"name":"metrics"}`); status != fiber.StatusBadRequest || !strings.Contains(body, "letter case") {
		t.Fatalf("folding volume: %d %s", status, body)
	}
	h.storage = plain
	if f, ok := plain.(interface{ CaseFolds() bool }); ok && f.CaseFolds() {
		return // this machine's temp volume folds case: the second half does not apply
	}
	if status, body := doReq(t, app, "POST", "/api/v1/databases", `{"name":"metrics"}`); status != fiber.StatusCreated {
		t.Fatalf("case-sensitive volume: %d %s", status, body)
	}
}

// LocalMarkedDatabases lists only the databases with a marker here, reserved
// names and plain directories left out, and fails whole when a check fails:
// the backfill runs once, so a partial list would lose a database for good.
func TestLocalMarkedDatabases(t *testing.T) {
	h, _, dir := setupTestDatabasesHandler(t, false)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	ctx := context.Background()
	for _, p := range []string{"a/.arc-database", "b/.arc-database", "_schema/.arc-database", "data/cpu/f.parquet"} {
		if err := h.storage.Write(ctx, p, []byte("x")); err != nil {
			t.Fatal(err)
		}
	}
	got, err := h.LocalMarkedDatabases(ctx)
	sort.Strings(got)
	if err != nil || strings.Join(got, ",") != "a,b" {
		t.Fatalf("got %v, %v; want [a b]", got, err)
	}
	h.storage = failingExistsBackend{h.storage}
	if got, err := h.LocalMarkedDatabases(ctx); err == nil {
		t.Fatalf("a failed marker check listed %v", got)
	}
}

type failingExistsBackend struct{ storage.Backend }

func (failingExistsBackend) Exists(context.Context, string) (bool, error) {
	return false, errors.New("disk")
}

// failingDeleteBackend fails the delete of one file.
type failingDeleteBackend struct {
	storage.Backend
	path string
}

func (b failingDeleteBackend) Delete(ctx context.Context, p string) error {
	if p == b.path {
		return errors.New("disk")
	}
	return b.Backend.Delete(ctx, p)
}

func (b failingDeleteBackend) DeleteBatch(ctx context.Context, paths []string) error {
	for _, p := range paths {
		if err := b.Delete(ctx, p); err != nil {
			return err
		}
	}
	return nil
}

// A delete that could not remove every file keeps the database in the
// registry, with its marker: the retry finds it.
func TestPartialDeleteKeepsTheRegistryEntry(t *testing.T) {
	h, app, dir := setupTestDatabasesHandler(t, true)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	ctx := context.Background()
	for _, p := range []string{"db/.arc-database", "db/cpu/2026/12/01/10/f.parquet"} {
		if err := h.storage.Write(ctx, p, []byte("x")); err != nil {
			t.Fatal(err)
		}
	}
	reg := newRegistryFake("db")
	h.SetDatabaseRegistry(reg)
	h.storage = failingDeleteBackend{h.storage, "db/cpu/2026/12/01/10/f.parquet"}
	if status, body := doReq(t, app, "DELETE", "/api/v1/databases/db?confirm=true", ""); status == fiber.StatusOK {
		t.Fatalf("a partial delete answered 200: %s", body)
	}
	if !reg.DatabaseRegistered("db") {
		t.Fatal("a partial delete removed the registry entry")
	}
}
