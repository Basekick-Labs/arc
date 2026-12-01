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
	// lateName is registered by the first SyncManifest (a lagging node).
	lateName string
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

// syncingCoordinator is the delete fake whose SyncManifest makes the
// registry's lateName appear, as a node catching up with the leader.
type syncingCoordinator struct {
	databaseDeleteCoordinatorFake
	reg *registryFake
}

func (s *syncingCoordinator) SyncManifest(ctx context.Context) error {
	s.synced++
	if s.reg.lateName != "" {
		s.reg.mu.Lock()
		s.reg.names[s.reg.lateName] = true
		s.reg.mu.Unlock()
	}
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
	coord := &syncingCoordinator{databaseDeleteCoordinatorFake: databaseDeleteCoordinatorFake{primary: false, role: "reader"}, reg: reg}
	h.SetCoordinator(coord)
	h.SetDatabaseRegistry(reg)
	if status, body := doReq(t, app, "GET", "/api/v1/databases/justmade", ""); status != fiber.StatusOK {
		t.Fatalf("GET after a lagging create: %d %s", status, body)
	}
	if coord.synced != 1 {
		t.Fatalf("synced %d times, want 1", coord.synced)
	}
	reg.lateName = ""
	if status, _ := doReq(t, app, "GET", "/api/v1/databases/nosuch", ""); status != fiber.StatusNotFound {
		t.Fatalf("GET of an unknown database: %d", status)
	}
	// Without the registry on, no sync.
	reg.active = false
	before := coord.synced
	doReq(t, app, "GET", "/api/v1/databases/nosuch2", "")
	if coord.synced != before {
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
