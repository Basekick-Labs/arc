package raft

import (
	"bytes"
	"io"
	"reflect"
	"strconv"
	"testing"
)

// drFSM: cluster policies and the database registry flag enabled.
func drFSM(t *testing.T) *tkFSM {
	t.Helper()
	x := cpFSM(t)
	x.ok(CommandEnableDatabaseRegistry, EnablePolicyKindPayload{Nodes: allNodes, Now: t0})
	return x
}

func reg(names ...string) RegisterDatabasesPayload {
	return RegisterDatabasesPayload{Names: names, Now: t0}
}

// The registry needs the cluster policies flag, then its own with every node
// listed; nothing of it applies before.
func TestDatabaseRegistryNeedsItsOwnFlag(t *testing.T) {
	x := takeoverFSM(t)
	x.refused(CommandEnableDatabaseRegistry, EnablePolicyKindPayload{Nodes: allNodes, Now: t0})
	x.ok(CommandEnableClusterPolicies, EnableClusterPoliciesPayload{Nodes: allNodes, Now: t0})
	x.refused(CommandRegisterDatabases, reg("db"))
	x.refused(CommandUnregisterDatabase, UnregisterDatabasePayload{Name: "db"})
	x.refused(CommandBackfillDatabases, BackfillDatabasesPayload{Final: true, Now: t0})
	x.refused(CommandEnableDatabaseRegistry, EnablePolicyKindPayload{Nodes: []string{"w1"}, Now: t0})
	if x.f.DatabaseRegistryEnabled() {
		t.Fatal("enabled with nodes missing")
	}
	x.ok(CommandEnableDatabaseRegistry, EnablePolicyKindPayload{Nodes: allNodes, Now: t0})
	if !x.f.DatabaseRegistryEnabled() || x.f.DatabasesBackfilled() {
		t.Fatal("flag not on, or backfilled already")
	}
	// Not a policy kind to adopt.
	x.refused(CommandCollectPolicies, CollectPoliciesPayload{Kind: PolicyKindDatabases, Leader: "w1", Now: t0})
	x.refused(CommandChoosePolicyAdoption, ChoosePolicyAdoptionPayload{Kind: PolicyKindDatabases, Node: "w1", Hash: "h"})
}

func TestDatabaseRegistryRegisterAndUnregister(t *testing.T) {
	x := drFSM(t)
	x.ok(CommandRegisterDatabases, reg("a", "b"))
	x.ok(CommandRegisterDatabases, reg("a")) // idempotent
	if got := x.f.RegisteredDatabases(); !reflect.DeepEqual(got, []string{"a", "b"}) {
		t.Fatalf("registered %v", got)
	}
	x.ok(CommandUnregisterDatabase, UnregisterDatabasePayload{Name: "a"})
	x.ok(CommandUnregisterDatabase, UnregisterDatabasePayload{Name: "a"}) // idempotent
	if x.f.DatabaseRegistered("a") || !x.f.DatabaseRegistered("b") {
		t.Fatalf("after unregister: %v", x.f.RegisteredDatabases())
	}
	for _, bad := range []string{"", ".", "..", ".hidden", "_schema", "a/b", `a\b`, "a\x00"} {
		x.refused(CommandRegisterDatabases, reg(bad))
	}
	x.refused(CommandRegisterDatabases, reg())
	many := make([]string, MaxDatabaseRegistryNames+1)
	for i := range many {
		many[i] = "d" + strconv.Itoa(i)
	}
	x.refused(CommandRegisterDatabases, reg(many...))
}

// The backfill is once per cluster and skips every name unregistered since
// the flag: a delete removes the entry before its marker, so a backfill that
// lists the marker in between, or after an unregister that committed late, or
// from a primary that kept a marker deleted elsewhere, must not bring it back.
func TestDatabaseRegistryBackfill(t *testing.T) {
	x := drFSM(t)
	x.ok(CommandRegisterDatabases, reg("x"))
	x.ok(CommandUnregisterDatabase, UnregisterDatabasePayload{Name: "x"})
	x.ok(CommandUnregisterDatabase, UnregisterDatabasePayload{Name: "markeronly"}) // never registered
	x.ok(CommandBackfillDatabases, BackfillDatabasesPayload{Names: []string{"kept", "x", "markeronly"}, Now: t0})
	if !x.f.DatabaseRegistered("kept") || x.f.DatabaseRegistered("x") || x.f.DatabaseRegistered("markeronly") {
		t.Fatalf("deleted database brought back: %v", x.f.RegisteredDatabases())
	}
	if x.f.DatabasesBackfilled() {
		t.Fatal("backfilled before the final chunk")
	}
	// Re-created after its delete: the create registers it, the backfill
	// skipping the name changes nothing.
	x.ok(CommandRegisterDatabases, reg("x"))
	x.ok(CommandBackfillDatabases, BackfillDatabasesPayload{Names: []string{"x", "other"}, Final: true, Now: t0})
	if !x.f.DatabasesBackfilled() || !reflect.DeepEqual(x.f.RegisteredDatabases(), []string{"kept", "other", "x"}) {
		t.Fatalf("final chunk: backfilled=%v %v", x.f.DatabasesBackfilled(), x.f.RegisteredDatabases())
	}
	x.f.mu.RLock()
	tombs := len(x.f.databaseTombstones)
	x.f.mu.RUnlock()
	if tombs != 0 {
		t.Fatalf("%d tombstones kept after the backfill", tombs)
	}
	x.refused(CommandBackfillDatabases, BackfillDatabasesPayload{Names: []string{"late"}, Final: true, Now: t0})
	if x.f.DatabaseRegistered("late") {
		t.Fatal("a second backfill applied")
	}
	// After the backfill an unregister leaves no tombstone.
	x.ok(CommandUnregisterDatabase, UnregisterDatabasePayload{Name: "kept"})
	x.f.mu.RLock()
	tombs = len(x.f.databaseTombstones)
	x.f.mu.RUnlock()
	if tombs != 0 {
		t.Fatal("a tombstone after the backfill")
	}
}

func TestDatabaseRegistrySnapshot(t *testing.T) {
	x := drFSM(t)
	x.ok(CommandRegisterDatabases, reg("a", "b"))
	x.ok(CommandUnregisterDatabase, UnregisterDatabasePayload{Name: "gone"})
	mid := persistFSM(t, x.f)
	x.ok(CommandBackfillDatabases, BackfillDatabasesPayload{Names: []string{"c"}, Final: true, Now: t0})
	done := persistFSM(t, x.f)

	f2 := newTestFSM()
	if err := f2.Restore(io.NopCloser(bytes.NewReader(mid))); err != nil {
		t.Fatal(err)
	}
	if !f2.DatabaseRegistryEnabled() || f2.DatabasesBackfilled() || !reflect.DeepEqual(f2.RegisteredDatabases(), []string{"a", "b"}) {
		t.Fatalf("mid restore: enabled=%v backfilled=%v %v", f2.DatabaseRegistryEnabled(), f2.DatabasesBackfilled(), f2.RegisteredDatabases())
	}
	f2.mu.RLock()
	_, tomb := f2.databaseTombstones["gone"]
	f2.mu.RUnlock()
	if !tomb {
		t.Fatal("tombstone lost in the snapshot")
	}
	if err := f2.Restore(io.NopCloser(bytes.NewReader(done))); err != nil {
		t.Fatal(err)
	}
	if !f2.DatabasesBackfilled() || !reflect.DeepEqual(f2.RegisteredDatabases(), []string{"a", "b", "c"}) {
		t.Fatalf("done restore: backfilled=%v %v", f2.DatabasesBackfilled(), f2.RegisteredDatabases())
	}
	// A snapshot from before the registry restores it off and empty.
	if err := f2.Restore(io.NopCloser(bytes.NewReader(persistFSM(t, newTestFSM())))); err != nil {
		t.Fatal(err)
	}
	if f2.DatabaseRegistryEnabled() || len(f2.RegisteredDatabases()) != 0 {
		t.Fatal("an older snapshot left the registry on")
	}
}
