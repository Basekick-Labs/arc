package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/basekick-labs/arc/internal/cluster/protocol"
	"github.com/basekick-labs/arc/internal/cluster/raft"
)

// registryRig: cluster policies on, every node advertising this build's
// capabilities but the database registry's, which the test grants.
func registryRig(t *testing.T, role NodeRole) (*Coordinator, []string) {
	t.Helper()
	c := originRig(t, "writer-1", role)
	local := c.localCapabilities()
	if !hasCapability(local, raft.CapabilityDatabaseRegistry) {
		t.Fatalf("this build does not advertise %s", raft.CapabilityDatabaseRegistry)
	}
	older := make([]string, 0, len(local))
	for _, cp := range local {
		if cp != raft.CapabilityDatabaseRegistry {
			older = append(older, cp)
		}
	}
	capNodes(t, c, map[string][]string{"raft-1": older, "writer-1": older, "writer-2": older, "reader-1": older})
	c.maybeEnableClusterPolicies()
	waitFSM(t, c.ClusterPoliciesActive)
	return c, local
}

// The registry turns on only once every node advertises it; from then on a
// build without it cannot join.
func TestDatabaseRegistryEnableAndJoinGate(t *testing.T) {
	c, local := registryRig(t, RoleWriter)
	c.maybeEnablePolicyKinds()
	waitFSM(t, func() bool { return c.fsmOrNil().GovernancePoliciesEnabled() })
	if c.DatabaseRegistryActive() {
		t.Fatal("enabled while no node advertises it")
	}
	if st := c.ClusterPoliciesStatus(); st.DatabasesEnabled || len(st.DatabasesBlocking) == 0 {
		t.Fatalf("status %+v", st)
	}
	if err := c.RegisterDatabase(context.Background(), "db"); !errors.Is(err, ErrDatabaseRegistryNotEnabled) {
		t.Fatalf("register before the flag: %v", err)
	}
	older := []string{raft.CapabilityClusterPolicies, raft.CapabilityClusterRetention, raft.CapabilityClusterCQ, raft.CapabilityClusterGovernance, raft.CapabilityNodeLocalTokens, raft.CapabilityDeleteKeywordColumns}
	if why, release := c.clusterPoliciesJoinGate(&protocol.JoinRequest{NodeID: "w9", Capabilities: older}); why != "" {
		t.Fatalf("refused before the registry flag: %s", why)
	} else {
		release()
	}
	capNodes(t, c, map[string][]string{"raft-1": local, "writer-1": local, "writer-2": local, "reader-1": local})
	c.maybeEnablePolicyKinds()
	waitFSM(t, c.DatabaseRegistryActive)
	if !c.ClusterPoliciesStatus().DatabasesEnabled {
		t.Fatal("status says off")
	}
	if why, _ := c.clusterPoliciesJoinGate(&protocol.JoinRequest{NodeID: "w9", Capabilities: older}); !strings.Contains(why, "database registry") {
		t.Fatalf("a build without the registry joined: %q", why)
	}
	if !c.databaseRegistryGate.mu.TryLock() {
		t.Fatal("a refused join left the registry gate locked")
	}
	c.databaseRegistryGate.mu.Unlock()
	if _, ok := c.ClusterPoliciesStatus().Kinds[raft.PolicyKindDatabases]; ok {
		t.Fatal("the registry is listed as a policy kind to adopt")
	}

	// Register and unregister through the coordinator.
	ctx := context.Background()
	if err := c.RegisterDatabase(ctx, "db"); err != nil {
		t.Fatal(err)
	}
	if !c.DatabaseRegistered("db") || !reflect.DeepEqual(c.RegisteredDatabases(), []string{"db"}) {
		t.Fatalf("registered %v", c.RegisteredDatabases())
	}
	if err := c.UnregisterDatabase(ctx, "db"); err != nil {
		t.Fatal(err)
	}
	if c.DatabaseRegistered("db") {
		t.Fatal("still registered")
	}
}

func enableRegistry(t *testing.T, c *Coordinator, local []string) {
	t.Helper()
	capNodes(t, c, map[string][]string{"raft-1": local, "writer-1": local, "writer-2": local, "reader-1": local})
	c.maybeEnablePolicyKinds()
	waitFSM(t, c.DatabaseRegistryActive)
}

// The primary writer backfills the registry once from its own markers; the
// registry then decides existence on storage per node, not in shared
// storage.
func TestDatabaseRegistryBackfill(t *testing.T) {
	c, local := registryRig(t, RoleWriter)
	ctx := context.Background()
	var calls atomic.Int32
	fail := atomic.Bool{}
	c.SetLocalDatabaseLister(func(context.Context) ([]string, error) {
		calls.Add(1)
		if fail.Load() {
			return nil, errors.New("disk")
		}
		return []string{"a", "b", "_reserved"}, nil
	})
	c.maybeBackfillDatabases(ctx)
	if calls.Load() != 0 {
		t.Fatal("backfilled before the flag")
	}
	enableRegistry(t, c, local)
	if c.DatabaseRegistryDecides() {
		t.Fatal("decides before the backfill")
	}
	fail.Store(true)
	c.maybeBackfillDatabases(ctx)
	if calls.Load() != 1 || c.fsmOrNil().DatabasesBackfilled() {
		t.Fatalf("a failed listing: calls %d backfilled %v", calls.Load(), c.fsmOrNil().DatabasesBackfilled())
	}
	fail.Store(false)
	c.maybeBackfillDatabases(ctx)
	if !c.fsmOrNil().DatabasesBackfilled() || !reflect.DeepEqual(c.RegisteredDatabases(), []string{"a", "b"}) {
		t.Fatalf("backfilled %v: %v", c.fsmOrNil().DatabasesBackfilled(), c.RegisteredDatabases())
	}
	if !c.DatabaseRegistryDecides() || !c.ClusterPoliciesStatus().DatabasesBackfilled {
		t.Fatal("does not decide after the backfill on storage per node")
	}
	c.maybeBackfillDatabases(ctx)
	if calls.Load() != 2 {
		t.Fatalf("backfilled again: %d listings", calls.Load())
	}
	c.cfg.SharedStorageMode = true
	if c.DatabaseRegistryDecides() {
		t.Fatal("decides in shared storage")
	}
}

// Only the primary writer backfills.
func TestDatabaseRegistryBackfillOnlyOnThePrimary(t *testing.T) {
	c, local := registryRig(t, RoleReader)
	var calls atomic.Int32
	c.SetLocalDatabaseLister(func(context.Context) ([]string, error) { calls.Add(1); return []string{"a"}, nil })
	enableRegistry(t, c, local)
	c.maybeBackfillDatabases(context.Background())
	if calls.Load() != 0 || c.fsmOrNil().DatabasesBackfilled() {
		t.Fatal("a reader backfilled")
	}
}

// The primary writer need not be the Raft leader: a registry command it
// forwards is accepted from an ingest role, refused from a reader.
func TestForwardApply_DatabaseRegistry(t *testing.T) {
	c, local := registryRig(t, RoleWriter)
	enableRegistry(t, c, local)
	for _, tc := range []struct {
		typ     raft.CommandType
		payload any
	}{
		{raft.CommandRegisterDatabases, raft.RegisterDatabasesPayload{Names: []string{"fwd"}}},
		{raft.CommandUnregisterDatabase, raft.UnregisterDatabasePayload{Name: "fwd"}},
		{raft.CommandBackfillDatabases, raft.BackfillDatabasesPayload{Names: []string{"fwd2"}, Final: true}},
	} {
		raw, _ := json.Marshal(tc.payload)
		cmd := &raft.Command{Type: tc.typ, Payload: raw}
		if ack := forwardOnce(t, c, "reader-1", cmd); ack.Status == "ok" {
			t.Fatalf("command %d accepted from a reader: %+v", tc.typ, ack)
		}
		if ack := forwardOnce(t, c, "writer-2", cmd); ack.Status != "ok" {
			t.Fatalf("command %d from a writer: %+v", tc.typ, ack)
		}
	}
	if !c.DatabaseRegistered("fwd2") || c.DatabaseRegistered("fwd") || !c.fsmOrNil().DatabasesBackfilled() {
		t.Fatalf("after forwarding: %v backfilled=%v", c.RegisteredDatabases(), c.fsmOrNil().DatabasesBackfilled())
	}
}

// The leader syncs at once (its barrier would ignore the request's budget);
// a context without a deadline is refused rather than waiting unbounded.
func TestSyncDatabaseRegistry(t *testing.T) {
	c, _ := registryRig(t, RoleWriter)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := c.SyncDatabaseRegistry(ctx); err != nil {
		t.Fatalf("on the leader: %v", err)
	}
	if err := (&Coordinator{}).SyncDatabaseRegistry(ctx); err == nil {
		t.Fatal("synced without Raft")
	}
}
