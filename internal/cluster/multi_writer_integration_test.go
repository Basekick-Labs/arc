package cluster

// Multi-node Pattern 2 multi-writer integration test.
//
// Wires three real raft.Nodes (one bootstrap, two joiners) and three
// minimal Coordinator literals with cfg.SharedStorageMode=true, then
// verifies the load-bearing behaviours from PR1a end-to-end:
//
//   1. Initial state: the bootstrap writer is Raft leader →
//      IsPrimaryWriter() returns true on writer-A, false on
//      writer-B and writer-C.
//   2. Role gate (B1 regression check): if writer-A's local role is
//      mutated to RoleReader while still Raft leader, IsPrimaryWriter()
//      flips to false. This is the B1 fix from PR1a internal review —
//      a non-writer that wins Raft election must NOT run singleton
//      tasks.
//   3. Leader change: stop writer-A's Raft node entirely; within a few
//      seconds one of the remaining writers (writer-B or writer-C)
//      becomes leader and reports IsPrimaryWriter()=true.
//
// Why 3 nodes, not 2: hashicorp/raft quorum is N/2 + 1. With 2 nodes,
// killing one leaves the survivor alone and unable to form quorum to
// elect a new leader — singleton tasks would pause indefinitely (the
// documented Pattern 2 behaviour at writer.replicas=2 in the chart).
// 3 nodes is the production-realistic minimum for HA: tolerates 1
// failure and still elects a new leader for singleton tasks.
//
// Why a real-Raft test instead of an in-process mock: the only
// alternative — stubbing raftNode.IsLeader() — would not exercise
// the actual election + leader-change behaviour the singleton-task
// gate depends on. The docker-compose smoke covers the full
// container-level path; this test covers the in-process Coordinator
// gate logic the smoke can't observe directly.
//
// Port allocation: we pre-bind+close TCP listeners on 127.0.0.1:0
// to grab free ephemeral ports, then hand those to the
// raft.NodeConfig BindAddr. Racy on extremely loaded CI runners but
// standard idiom for in-process Raft tests.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/basekick-labs/arc/internal/cluster/raft"
	"github.com/basekick-labs/arc/internal/config"
	"github.com/basekick-labs/arc/internal/testnet"
	"github.com/rs/zerolog"
)

func TestForwardApplyToLeader_UsesCallerDeadline(t *testing.T) {
	if testing.Short() {
		t.Skip("requires a real Raft follower")
	}

	// forwardApplyToLeader consults Raft only for LeaderID(): "" means no
	// leader, the local node's ID means apply locally, anything else means
	// forward to that node's coordinator address from the registry. A single
	// bootstrapped node whose ID differs from the coordinator's local node ID
	// gives a leader that never changes; a two-voter cluster with 500 ms
	// lease and heartbeat timeouts can lose its leader for a moment on a
	// loaded runner, and the resulting ErrNoLeaderKnown returned before the
	// caller's deadline is what made this test flake in CI.
	raftA := startRaftNode(t, "forward-leader", allocFreePort(t), true)
	defer func() { _ = raftA.Stop() }()
	if err := raftA.WaitForLeader(10 * time.Second); err != nil {
		t.Fatalf("leader election: %v", err)
	}

	fakeLeader, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen fake leader: %v", err)
	}
	defer fakeLeader.Close()
	accepted := make(chan net.Conn, 1)
	go func() {
		conn, acceptErr := fakeLeader.Accept()
		if acceptErr != nil {
			return
		}
		accepted <- conn
		_, _ = io.Copy(io.Discard, conn)
		_ = conn.Close()
	}()

	local := NewNode("forward-follower", "forward-follower", RoleWriter, "test-cluster")
	registry := NewRegistry(&RegistryConfig{LocalNode: local, Logger: zerolog.Nop()})
	leader := NewNode("forward-leader", "forward-leader", RoleWriter, "test-cluster")
	leader.Address = fakeLeader.Addr().String()
	if err := registry.Register(leader); err != nil {
		t.Fatalf("register fake leader: %v", err)
	}
	c := &Coordinator{
		cfg:       &config.ClusterConfig{SharedSecret: "test-cluster-secret-32-bytes-long!", ClusterName: "test-cluster"},
		registry:  registry,
		raftNode:  raftA, // reports "forward-leader", which is not our local node
		localNode: local,
		logger:    zerolog.Nop(),
		ctx:       context.Background(),
	}

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	err = c.forwardApplyToLeader(ctx, &raft.Command{Type: raft.CommandRegisterFile})
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("forwardApplyToLeader() unexpectedly succeeded without an acknowledgement")
	}
	// forwardApplyToLeader sets the socket deadline from ctx's wall-clock
	// deadline directly (manifestApplyTimeout), so the read can time out at
	// that instant before context's own timer goroutine has flipped ctx.Err().
	// Both are runtime timers with the same `when`; their order is not
	// guaranteed, and under -race the gap was long enough to fail CI. Give the
	// context a moment to catch up rather than asserting synchronously; the
	// lower bound on elapsed keeps the "not early" half of the contract.
	select {
	case <-ctx.Done():
	case <-time.After(time.Second):
	}
	if !errors.Is(ctx.Err(), context.DeadlineExceeded) {
		t.Fatalf("caller context error = %v; want context.DeadlineExceeded (call returned early with: %v)", ctx.Err(), err)
	}
	if elapsed < 90*time.Millisecond {
		t.Fatalf("forwardApplyToLeader() returned after %v, before the caller's 100ms deadline (error: %v)", elapsed, err)
	}
	if elapsed >= time.Second {
		t.Fatalf("forwardApplyToLeader() took %v; caller's 100ms deadline was not enforced promptly", elapsed)
	}
	select {
	case conn := <-accepted:
		_ = conn.Close()
	case <-time.After(time.Second):
		t.Fatal("fake leader did not accept forwarded connection")
	}
}

// allocFreePort grabs a single free TCP port on 127.0.0.1. Convenience
// wrapper around allocFreePorts for single-port callers.
func allocFreePort(t *testing.T) string {
	t.Helper()
	return allocFreePorts(t, 1)[0]
}

// allocFreePorts reserves n distinct loopback ports for Raft nodes (#2071).
// Each stays held (bound, not listening: no other test can take it) until a
// raft test helper started on the address adopts it through raftListenFunc,
// so the port is never released between allocation and Start. Releasing a
// reserved port and binding it again later let a parallel test take it.
//
// Only an address a raft helper starts on belongs here. A peer that is down
// is testnet.RefusedAddr: on macOS a held, unadopted reservation drops a
// connection instead of refusing it. A node restarted on the same address
// after Stop binds it again (the reservation was consumed by its first
// Start); that window is inherent to a restart.
func allocFreePorts(t *testing.T, n int) []string {
	t.Helper()
	addrs := make([]string, n)
	for i := range addrs {
		r := testnet.Reserve(t)
		addr := r.Addr()
		addrs[i] = addr
		raftReservations.Lock()
		raftReservations.m[addr] = r
		raftReservations.Unlock()
		t.Cleanup(func() {
			// Only this test's entry: after the port was adopted and freed,
			// another test may have reserved it again.
			raftReservations.Lock()
			if raftReservations.m[addr] == r {
				delete(raftReservations.m, addr)
			}
			raftReservations.Unlock()
		})
	}
	return addrs
}

// raftReservations are the ports allocFreePorts holds, by address, until a
// raft helper adopts one.
var raftReservations = struct {
	sync.Mutex
	m map[string]*testnet.Reservation
}{m: map[string]*testnet.Reservation{}}

// raftListenFunc is the NodeConfig.ListenFunc of the raft test helpers: the
// first Start on a reserved address adopts the reservation; any other binds
// the address (a restart, or an address not from allocFreePorts).
func raftListenFunc(network, address string) (net.Listener, error) {
	raftReservations.Lock()
	r := raftReservations.m[address]
	delete(raftReservations.m, address)
	raftReservations.Unlock()
	if r != nil {
		return r.Listener()
	}
	return net.Listen(network, address)
}

// startRaftNode constructs and starts a raft.Node bound to the given
// address. If bootstrap is true, the node bootstraps a new cluster
// (becomes its own leader after election). Test takes ownership;
// caller defers Stop.
func startRaftNode(t *testing.T, nodeID, bindAddr string, bootstrap bool) *raft.Node {
	t.Helper()
	fsm := raft.NewClusterFSM(zerolog.Nop())
	cfg := &raft.NodeConfig{
		NodeID:        nodeID,
		SharedSecret:  "test-cluster-secret-32-bytes-long!",
		DataDir:       filepath.Join(t.TempDir(), nodeID),
		BindAddr:      bindAddr,
		ListenFunc:    raftListenFunc,
		AdvertiseAddr: bindAddr,
		Bootstrap:     bootstrap,
		// Production-default timings, set explicitly so a change to the
		// NodeConfig defaults cannot silently re-time this test. Do NOT
		// tighten these to speed the test up: raftAuthDeadline (400ms,
		// internal/cluster/security/raft_auth.go) must sit BELOW
		// HeartbeatTimeout, because a dial to a slow peer holds raft's
		// per-peer heartbeat goroutine for the full deadline. The old
		// 100ms heartbeat violated that and made elections compound on
		// starved CI runners (#671). (Accept-side handshakes no longer
		// block one another since #1431.) Constraint: LeaderLeaseTimeout <=
		// HeartbeatTimeout (hashicorp/raft validation).
		ElectionTimeout:    1 * time.Second,
		HeartbeatTimeout:   500 * time.Millisecond,
		LeaderLeaseTimeout: 500 * time.Millisecond,
		Logger:             zerolog.Nop(),
	}
	n, err := raft.NewNode(cfg, fsm)
	if err != nil {
		t.Fatalf("NewNode %s: %v", nodeID, err)
	}
	if err := n.Start(); err != nil {
		t.Fatalf("Start %s: %v", nodeID, err)
	}
	return n
}

// waitFor polls predicate up to timeout, returning true on success.
// Used to wait for leader change to propagate to the follower's
// IsLeader() view. An optional detail func is evaluated on timeout and
// appended to the failure, so a CI flake is diagnosable from the log.
func waitFor(t *testing.T, timeout time.Duration, predicate func() bool, msg string, detail ...func() string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if predicate() {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	extra := ""
	if len(detail) > 0 {
		extra = "; " + detail[0]()
	}
	t.Fatalf("timeout waiting for: %s%s", msg, extra)
}

// TestMultiWriter_SharedStorageMode_LeaderElection_And_RoleGate is
// the load-bearing integration test for PR1a's Pattern 2 multi-writer
// semantics. It runs a 3-node Raft cluster end-to-end and verifies
// the three properties documented at the top of this file.
//
// The test runs production-default Raft timings (1s election, 500ms
// heartbeat; see startRaftNode for why they must not be tightened) and
// budget-based waits that return early on success, so healthy runs pay
// only the real election latency (~1-3s per election) while starved CI
// runners get generous headroom (#671).
func TestMultiWriter_SharedStorageMode_LeaderElection_And_RoleGate(t *testing.T) {
	if testing.Short() {
		t.Skip("multi-writer integration test takes ~6-12s; skipped in -short mode")
	}

	// Pre-allocate three ephemeral ports.
	addrs := allocFreePorts(t, 3)
	addrA, addrB, addrC := addrs[0], addrs[1], addrs[2]

	// --- Boot writer-A as the bootstrap node ---
	raftA := startRaftNode(t, "writer-A", addrA, true)
	defer func() { _ = raftA.Stop() }()

	if err := raftA.WaitForLeader(10 * time.Second); err != nil {
		t.Fatalf("writer-A WaitForLeader: %v", err)
	}
	if !raftA.IsLeader() {
		t.Fatal("writer-A should be Raft leader after bootstrap")
	}

	// --- Boot writer-B and writer-C as non-bootstrap joiners ---
	raftB := startRaftNode(t, "writer-B", addrB, false)
	defer func() { _ = raftB.Stop() }()
	raftC := startRaftNode(t, "writer-C", addrC, false)
	defer func() { _ = raftC.Stop() }()

	// writer-A adds B and C as voters (mirrors coordinator.go AddVoter
	// path at handleJoinRequest).
	if err := raftA.AddVoter("writer-B", addrB, 10*time.Second); err != nil {
		t.Fatalf("AddVoter writer-B: %v", err)
	}
	if err := raftA.AddVoter("writer-C", addrC, 10*time.Second); err != nil {
		t.Fatalf("AddVoter writer-C: %v", err)
	}

	// Both followers should recognise writer-A as leader.
	waitFor(t, 10*time.Second, func() bool {
		return raftB.LeaderID() == "writer-A"
	}, "writer-B to recognise writer-A as leader")
	waitFor(t, 10*time.Second, func() bool {
		return raftC.LeaderID() == "writer-A"
	}, "writer-C to recognise writer-A as leader")

	// Both followers must have RECEIVED the full 3-server configuration
	// before property 3 stops the leader. AddVoter's future resolving only
	// proves the membership entry committed on a quorum — which can be A+C,
	// leaving writer-B's local configuration at {A, B}. Stop A in that state
	// and the cluster deadlocks unelectable: B needs dead A's vote, and B
	// rejects C's vote requests as "not in configuration" (#671 — this exact
	// race produced the CI failures with both followers seeing no leader).
	serverCount := func(n *raft.Node) int {
		ids, err := n.ConfigurationServerIDs()
		if err != nil {
			return 0
		}
		return len(ids)
	}
	waitFor(t, 10*time.Second, func() bool {
		return serverCount(raftB) == 3 && serverCount(raftC) == 3
	}, "writer-B and writer-C to receive the 3-server configuration", func() string {
		bIDs, _ := raftB.ConfigurationServerIDs()
		cIDs, _ := raftC.ConfigurationServerIDs()
		return fmt.Sprintf("writer-B knows %v, writer-C knows %v", bIDs, cIDs)
	})

	if raftB.IsLeader() || raftC.IsLeader() {
		t.Fatal("only writer-A should be leader at this point")
	}

	// --- Construct minimal Coordinators for all three nodes ---
	// We don't call NewCoordinator (requires license + lots of
	// dependencies); we construct the literal with just the fields
	// IsPrimaryWriter() and the methods we test touch.
	coordA := &Coordinator{
		cfg:       &config.ClusterConfig{SharedStorageMode: true},
		raftNode:  raftA,
		localNode: NewNode("writer-A", "writer-A", RoleWriter, "test-cluster"),
		logger:    zerolog.Nop(),
		ctx:       context.Background(),
	}
	coordB := &Coordinator{
		cfg:       &config.ClusterConfig{SharedStorageMode: true},
		raftNode:  raftB,
		localNode: NewNode("writer-B", "writer-B", RoleWriter, "test-cluster"),
		logger:    zerolog.Nop(),
		ctx:       context.Background(),
	}
	coordC := &Coordinator{
		cfg:       &config.ClusterConfig{SharedStorageMode: true},
		raftNode:  raftC,
		localNode: NewNode("writer-C", "writer-C", RoleWriter, "test-cluster"),
		logger:    zerolog.Nop(),
		ctx:       context.Background(),
	}

	// --- Property 1: leader + RoleWriter => IsPrimaryWriter() true ---
	if !coordA.IsPrimaryWriter() {
		t.Error("writer-A: SharedStorageMode + Raft leader + RoleWriter must report IsPrimaryWriter()=true")
	}
	if coordB.IsPrimaryWriter() || coordC.IsPrimaryWriter() {
		t.Error("only the Raft leader should report IsPrimaryWriter()=true")
	}

	// --- Property 2: B1 regression — non-writer leader is rejected ---
	// Mutate writer-A's role to RoleReader while still Raft leader.
	// The B1 fix in PR1a means IsPrimaryWriter() must flip to false:
	// only RoleWriter may run singleton tasks, even if elected leader.
	coordA.localNode.Role = RoleReader
	if coordA.IsPrimaryWriter() {
		t.Error("writer-A: RoleReader + Raft leader must NOT report IsPrimaryWriter()=true (B1 regression)")
	}
	// Restore role for the next subtest.
	coordA.localNode.Role = RoleWriter

	// --- Property 3: leader change propagates ---
	// Stop writer-A's raft node entirely. With 2 of 3 nodes remaining,
	// Raft still has quorum and one of B/C will be elected leader
	// within a few election cycles.
	if err := raftA.Stop(); err != nil {
		t.Fatalf("stop writer-A: %v", err)
	}

	// Within 20s (20x the election timeout), exactly one of writer-B
	// or writer-C must become leader. On timeout, report each node's
	// view of the leader so a CI flake is diagnosable from the log.
	waitFor(t, 20*time.Second, func() bool {
		return raftB.IsLeader() || raftC.IsLeader()
	}, "writer-B or writer-C to become Raft leader after writer-A stops", func() string {
		return fmt.Sprintf("writer-B sees leader %q, writer-C sees leader %q",
			raftB.LeaderID(), raftC.LeaderID())
	})

	// Exactly one new leader, not both.
	bLeader, cLeader := raftB.IsLeader(), raftC.IsLeader()
	if bLeader && cLeader {
		t.Fatal("both writer-B and writer-C report themselves as leader (split-brain)")
	}

	// The new leader's Coordinator must report IsPrimaryWriter()=true.
	if bLeader && !coordB.IsPrimaryWriter() {
		t.Error("writer-B: after leader change, IsPrimaryWriter must report true")
	}
	if cLeader && !coordC.IsPrimaryWriter() {
		t.Error("writer-C: after leader change, IsPrimaryWriter must report true")
	}

	// The non-leader follower must NOT report itself as primary.
	if bLeader && coordC.IsPrimaryWriter() {
		t.Error("writer-C: follower must report IsPrimaryWriter()=false")
	}
	if cLeader && coordB.IsPrimaryWriter() {
		t.Error("writer-B: follower must report IsPrimaryWriter()=false")
	}

	// writer-A is no longer a Raft leader (it stopped), so its
	// IsPrimaryWriter() must report false regardless of its role.
	if coordA.IsPrimaryWriter() {
		t.Error("writer-A: stopped node must report IsPrimaryWriter()=false")
	}
}

// TestMultiWriter_SharedStorageMode_SingleNode_IsPrimary ensures the
// production-style Raft (with Bootstrap + actual election) wires
// through IsPrimaryWriter() correctly. The unit tests in
// coordinator_test.go use a non-started raft.Node (covers the nil-
// and not-started-leader code paths); this covers the actual-leader
// path with a real election.
func TestMultiWriter_SharedStorageMode_SingleNode_IsPrimary(t *testing.T) {
	if testing.Short() {
		t.Skip("integration test; skipped in -short mode")
	}

	addr := allocFreePort(t)
	r := startRaftNode(t, "writer-solo", addr, true)
	defer func() { _ = r.Stop() }()

	if err := r.WaitForLeader(10 * time.Second); err != nil {
		t.Fatalf("WaitForLeader: %v", err)
	}

	c := &Coordinator{
		cfg:       &config.ClusterConfig{SharedStorageMode: true},
		raftNode:  r,
		localNode: NewNode("writer-solo", "writer-solo", RoleWriter, "test-cluster"),
		logger:    zerolog.Nop(),
		ctx:       context.Background(),
	}

	if !c.IsPrimaryWriter() {
		t.Error("single-node cluster: bootstrap writer with SharedStorageMode must report IsPrimaryWriter()=true")
	}

	// Stop the only Raft node — IsLeader() flips to false. Node.Stop()
	// calls raft.Shutdown() and blocks on future.Error() until the
	// shutdown completes, so IsLeader() is guaranteed false on return;
	// no sleep needed.
	if err := r.Stop(); err != nil {
		t.Fatalf("Stop: %v", err)
	}

	if c.IsPrimaryWriter() {
		t.Error("stopped Raft: IsPrimaryWriter must report false")
	}
}
