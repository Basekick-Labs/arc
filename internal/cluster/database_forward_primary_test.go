package cluster

// #1985: a standby writer forwards a database create to the primary, and
// creates one itself only where MayCreateDatabase holds. #1986: a database
// delete goes to the node IsPrimaryWriter holds on (PrimaryWriterTarget).

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/basekick-labs/arc/internal/cluster/raft"
	"github.com/rs/zerolog"
)

func TestMayCreateDatabase(t *testing.T) {
	cases := []struct {
		name         string
		role         NodeRole
		shared       bool
		withFailover bool
		primary      bool
		claimed      bool
		want         bool
	}{
		{name: "standalone", role: RoleStandalone, want: true},
		{name: "writer without a failover manager", role: RoleWriter, want: true},
		{name: "shared storage: any writer", role: RoleWriter, shared: true, withFailover: true, want: true},
		{name: "local storage: the primary", role: RoleWriter, withFailover: true, primary: true, want: true},
		{name: "local storage: a standby", role: RoleWriter, withFailover: true, want: false},
		{name: "local storage: a primary that claimed its exit", role: RoleWriter, withFailover: true, primary: true, claimed: true, want: false},
		{name: "a reader", role: RoleReader, want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := ingestCoordinator(t, tc.role, tc.shared, tc.withFailover, tc.primary)
			c.claimedExit.Store(tc.claimed)
			if got := c.MayCreateDatabase(); got != tc.want {
				t.Errorf("MayCreateDatabase() = %v; want %v", got, tc.want)
			}
		})
	}
}

// promoteAndWait designates id as the primary writer and waits for the FSM.
func promoteAndWait(t *testing.T, rn *raft.Node, id, prev string) {
	t.Helper()
	if err := rn.PromoteWriter(id, prev, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for rn.FSM().PrimaryWriterIDFast() != id && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := rn.FSM().PrimaryWriterIDFast(); got != id {
		t.Fatalf("designated %q, want %q", got, id)
	}
}

// The create target is the write target without this node's own takeover
// gates: those protect its buffered writes, and a forwarded create buffers
// nothing here.
func TestDatabaseCreateForwardTarget(t *testing.T) {
	if testing.Short() {
		t.Skip("requires a real Raft leader")
	}
	rn := startSingleNodeRaft(t, "w-5")
	c := newPauseForwardingCoordinator(t, "w-5", RoleWriter, rn)
	for _, id := range []string{"w-1", "w-5"} {
		if err := rn.AddNode(&raft.NodeInfo{ID: id, Name: id, Role: string(RoleWriter), ClusterName: "c", Address: "127.0.0.1:1", State: string(StateHealthy)}, 5*time.Second); err != nil {
			t.Fatal(err)
		}
	}
	promoteAndWait(t, rn, "w-1", "")
	_ = c.registry.Register(writerNode("w-1", "127.0.0.1:9"))
	fr := newFenceRig()
	fr.f.localID, fr.primary = "w-5", "w-1"
	fr.f.evaluate()
	c.ingestFence.Store(fr.f)

	if n, ok := c.DatabaseCreateForwardTarget(); !ok || n.ID != "w-1" {
		t.Fatalf("steady standby: %v %v", n, ok)
	}
	c.claimedExit.Store(true)
	if _, ok := c.WriteForwardTarget(); ok {
		t.Fatal("writes forwarded from a claimed process")
	}
	if n, ok := c.DatabaseCreateForwardTarget(); !ok || n.ID != "w-1" {
		t.Fatalf("create not forwarded from a claimed process: %v %v", n, ok)
	}
	c.claimedExit.Store(false)
	// Lost contact: the designation is not trusted, for a create either.
	fr.now = fr.now.Add(8 * time.Second)
	fr.f.evaluate()
	if _, ok := c.DatabaseCreateForwardTarget(); ok {
		t.Fatal("create forwarded while out of contact with the leader")
	}
}

// PrimaryWriterTarget names the node IsPrimaryWriter holds on: the designated
// primary on local storage, the Raft leader in shared storage, never this
// node, never an unhealthy or non-writer node.
func TestPrimaryWriterTarget(t *testing.T) {
	if testing.Short() {
		t.Skip("requires a real Raft leader")
	}
	rn := startSingleNodeRaft(t, "w-5")
	c := newPauseForwardingCoordinator(t, "w-5", RoleWriter, rn)
	for _, id := range []string{"w-1", "w-5"} {
		if err := rn.AddNode(&raft.NodeInfo{ID: id, Name: id, Role: string(RoleWriter), ClusterName: "c", Address: "127.0.0.1:1", State: string(StateHealthy)}, 5*time.Second); err != nil {
			t.Fatal(err)
		}
	}
	if _, ok := c.PrimaryWriterTarget(); ok {
		t.Fatal("a target before any designation")
	}
	promoteAndWait(t, rn, "w-1", "")
	if _, ok := c.PrimaryWriterTarget(); ok {
		t.Fatal("a target the registry does not know")
	}
	_ = c.registry.Register(writerNode("w-1", "127.0.0.1:9"))
	if n, ok := c.PrimaryWriterTarget(); !ok || n.ID != "w-1" {
		t.Fatalf("designated primary: %v %v", n, ok)
	}
	// The router the coordinator builds is given these targets.
	var rc RouterConfig
	c.setDatabaseForwardTargets(&rc)
	if rc.StandbyCreateTarget == nil || rc.PrimaryWriterTarget == nil || rc.PeerDatabaseCreate == nil || rc.PeerDatabaseDelete == nil {
		t.Fatalf("database forwarding not wired into the router config: %+v", rc)
	}
	if n, ok := rc.PrimaryWriterTarget(); !ok || n.ID != "w-1" {
		t.Fatalf("router config's primary target: %v %v", n, ok)
	}
	dead := writerNode("w-1", "127.0.0.1:9")
	dead.UpdateState(StateUnhealthy)
	_ = c.registry.Register(dead)
	if _, ok := c.PrimaryWriterTarget(); ok {
		t.Fatal("an unhealthy primary")
	}
	_ = c.registry.Register(writerNode("w-1", "127.0.0.1:9"))

	// Shared storage: the leader (this node here), not the designation.
	c.cfg.SharedStorageMode = true
	if _, ok := c.PrimaryWriterTarget(); ok {
		t.Fatal("shared storage: the leader is this node, yet a target")
	}
	// Seen from another node: the leader, if it is a writer.
	other := newPauseForwardingCoordinator(t, "w-9", RoleReader, rn)
	other.cfg.SharedStorageMode = true
	if _, ok := other.PrimaryWriterTarget(); ok {
		t.Fatal("shared storage: a leader the registry does not know")
	}
	_ = other.registry.Register(writerNode("w-5", "127.0.0.1:9"))
	if n, ok := other.PrimaryWriterTarget(); !ok || n.ID != "w-5" {
		t.Fatalf("shared storage: leader writer: %v %v", n, ok)
	}
	reader := NewNode("w-5", "w-5", RoleReader, "c")
	reader.UpdateState(StateHealthy)
	reader.SetAddresses("", "127.0.0.1:9")
	_ = other.registry.Register(reader)
	if _, ok := other.PrimaryWriterTarget(); ok {
		t.Fatal("shared storage: a leader that is not a writer")
	}

	// Local storage, this node designated: no target.
	c.cfg.SharedStorageMode = false
	promoteAndWait(t, rn, "w-5", "w-1")
	_ = c.registry.Register(writerNode("w-5", "127.0.0.1:9"))
	if _, ok := c.PrimaryWriterTarget(); ok {
		t.Fatal("the primary is its own target")
	}

	// No Raft: none.
	if _, ok := (&Coordinator{localNode: NewNode("x", "x", RoleWriter, "c")}).PrimaryWriterTarget(); ok {
		t.Fatal("a target without Raft")
	}
}

func TestRouterStandbyDatabaseCreateTarget(t *testing.T) {
	var nilRouter *Router
	if _, ok := nilRouter.StandbyDatabaseCreateTarget(); ok {
		t.Fatal("nil router named a target")
	}
	primary := writerNode("w-1", "127.0.0.1:9")
	named := func() (*Node, bool) { return primary, true }
	none := func() (*Node, bool) { return nil, false }
	capable := func(id string) bool { return id == "w-1" }
	incapable := func(string) bool { return false }
	for _, tc := range []struct {
		name   string
		target func() (*Node, bool)
		peer   func(string) bool
		want   bool
	}{
		{"no target func", nil, capable, false},
		{"no capability func", named, nil, false},
		{"no target", none, capable, false},
		{"older primary", named, incapable, false},
		{"capable primary", named, capable, true},
	} {
		r := NewRouter(&RouterConfig{Registry: NewRegistry(&RegistryConfig{Logger: zerolog.Nop()}), LocalNode: NewNode("w-5", "w-5", RoleWriter, "c"), Logger: zerolog.Nop(), StandbyCreateTarget: tc.target, PeerDatabaseCreate: tc.peer})
		n, ok := r.StandbyDatabaseCreateTarget()
		if ok != tc.want || (ok && n.ID != "w-1") {
			t.Errorf("%s: %v %v, want %v", tc.name, n, ok, tc.want)
		}
	}
}

func TestRouteDatabaseDelete(t *testing.T) {
	var hits atomic.Int32
	var gotURI atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		gotURI.Store(r.Method + " " + r.URL.RequestURI())
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	primary := writerNode("w-1", strings.TrimPrefix(srv.URL, "http://"))
	named := func() (*Node, bool) { return primary, true }
	none := func() (*Node, bool) { return nil, false }
	router := func(target func() (*Node, bool), peer func(string) bool) *Router {
		return NewRouter(&RouterConfig{Registry: NewRegistry(&RegistryConfig{Logger: zerolog.Nop()}), LocalNode: NewNode("r-1", "r-1", RoleReader, "c"), Logger: zerolog.Nop(), PrimaryWriterTarget: target, PeerDatabaseDelete: peer})
	}
	req := func() *http.Request {
		r, err := http.NewRequest(http.MethodDelete, "http://x/api/v1/databases/db?confirm=true", nil)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	for _, tc := range []struct {
		name string
		r    *Router
		want error
	}{
		{"no target func", router(nil, func(string) bool { return true }), ErrNoWriterAvailable},
		{"no primary", router(none, func(string) bool { return true }), ErrNoWriterAvailable},
		{"no capability func", router(named, nil), ErrNoCapablePeer},
		{"older primary", router(named, func(string) bool { return false }), ErrNoCapablePeer},
	} {
		if _, err := tc.r.RouteDatabaseDelete(context.Background(), req()); !errors.Is(err, tc.want) {
			t.Errorf("%s: %v, want %v", tc.name, err, tc.want)
		}
	}
	if hits.Load() != 0 {
		t.Fatalf("refused deletes reached the primary %d times", hits.Load())
	}
	resp, err := router(named, func(id string) bool { return id == "w-1" }).RouteDatabaseDelete(context.Background(), req())
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if hits.Load() != 1 || gotURI.Load() != "DELETE /api/v1/databases/db?confirm=true" {
		t.Fatalf("hits %d uri %v", hits.Load(), gotURI.Load())
	}
}

// A primary whose designation has passed to another writer while stream
// takeover is on refuses a create, as it refuses writes (#1207); with
// takeover off the same node creates.
func TestMayCreateDatabaseRefusesASupersededPrimary(t *testing.T) {
	if testing.Short() {
		t.Skip("requires a real Raft leader")
	}
	rn := startSingleNodeRaft(t, "w-5")
	c := newPauseForwardingCoordinator(t, "w-5", RoleWriter, rn)
	for _, id := range []string{"w-1", "w-5"} {
		if err := rn.AddNode(&raft.NodeInfo{ID: id, Name: id, Role: string(RoleWriter), ClusterName: "c", Address: "127.0.0.1:1", State: string(StateHealthy)}, 5*time.Second); err != nil {
			t.Fatal(err)
		}
	}
	promoteAndWait(t, rn, "w-1", "")
	// No failover manager: MayAcceptIngest holds for any writer, so only the
	// takeover check can refuse.
	if !c.MayCreateDatabase() {
		t.Fatal("refused without stream takeover")
	}
	st := &takeoverOriginState{}
	st.knownOn.Store(true)
	c.takeoverOrigin.Store(st)
	if c.MayCreateDatabase() {
		t.Fatal("a superseded primary with stream takeover on may create")
	}
	promoteAndWait(t, rn, "w-5", "w-1")
	if !c.MayCreateDatabase() {
		t.Fatal("the designated primary with stream takeover on may not create")
	}
}

// A forwarded database delete is bounded by the import timeout, not the
// write timeout: the primary bounds a delete by its file count.
func TestRouteDatabaseDeleteOutlastsTheWriteTimeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(400 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	primary := writerNode("w-1", strings.TrimPrefix(srv.URL, "http://"))
	r := NewRouter(&RouterConfig{
		Registry: NewRegistry(&RegistryConfig{Logger: zerolog.Nop()}), LocalNode: NewNode("r-1", "r-1", RoleReader, "c"), Logger: zerolog.Nop(),
		WriteTimeout: 100 * time.Millisecond, ImportTimeout: 5 * time.Second,
		PrimaryWriterTarget: func() (*Node, bool) { return primary, true },
		PeerDatabaseDelete:  func(string) bool { return true },
	})
	req, err := http.NewRequest(http.MethodDelete, "http://x/api/v1/databases/db?confirm=true", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := r.RouteDatabaseDelete(context.Background(), req)
	if err != nil {
		t.Fatalf("a delete outlasting the write timeout failed: %v", err)
	}
	resp.Body.Close()
}
