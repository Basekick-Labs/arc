package cluster

import (
	"fmt"
	"testing"

	"github.com/basekick-labs/arc/internal/cluster/protocol"
	"github.com/basekick-labs/arc/internal/cluster/raft"
)

// pr-ct: a DELETE record holding a time-keyword column spelling may be written
// only once the cluster's one-way flag is on; the flag is on only once every
// node advertises the capability, and from then on the join gate refuses a
// join without it.
func TestDeleteKeywordColumnsFlagAndJoinGateRefusesOlderBuilds(t *testing.T) {
	c := originRig(t, "writer-1", RoleWriter)
	if !hasCapability(c.localCapabilities(), raft.CapabilityDeleteKeywordColumns) {
		t.Fatalf("capabilities %v lack %s", c.localCapabilities(), raft.CapabilityDeleteKeywordColumns)
	}
	both := []string{raft.CapabilityClusterPolicies, raft.CapabilityDeleteKeywordColumns}
	old := []string{raft.CapabilityClusterPolicies}
	capNodes(t, c, map[string][]string{"raft-1": both, "writer-1": both, "writer-2": both, "reader-1": old})
	c.maybeEnableClusterPolicies()
	waitFSM(t, c.ClusterPoliciesActive)
	c.maybeEnablePolicyKinds()
	if b := c.DeleteKeywordColumnBlockers(); fmt.Sprint(b) != "[reader-1]" {
		t.Fatalf("blockers %v, want [reader-1]", b)
	}
	if c.raftNode.FSM().DeleteKeywordColumnsEnabled() {
		t.Fatal("enabled while reader-1 lacks the capability")
	}
	// Before the flag, an older build still joins.
	if why, release := c.policyKindsJoinGate(&protocol.JoinRequest{NodeID: "w9", Capabilities: old}); why != "" {
		t.Fatalf("an older build was refused before the flag: %s", why)
	} else {
		release()
	}
	capNodes(t, c, map[string][]string{"reader-1": both})
	c.maybeEnablePolicyKinds()
	waitFSM(t, c.raftNode.FSM().DeleteKeywordColumnsEnabled)
	if b := c.DeleteKeywordColumnBlockers(); len(b) != 0 {
		t.Fatalf("blockers %v after the flag", b)
	}

	// writer-2 is rolled back to an older build while it is down and joins
	// again, advertising what the older build advertises: the join gate
	// refuses it. (The gate is all this checks: a member never leaves the
	// Raft configuration by going down, so a refused join does not stop its
	// replay; see raft/delete_keyword_columns.go.)
	why, _ := c.policyKindsJoinGate(&protocol.JoinRequest{NodeID: "writer-2", Capabilities: old})
	if why == "" {
		t.Fatal("the join gate let an older build join")
	}
	// The flag is one-way: the refusal holds whatever the node table says.
	if !c.raftNode.FSM().DeleteKeywordColumnsEnabled() {
		t.Fatal("the flag turned off")
	}
	// The current build joins.
	why, release := c.policyKindsJoinGate(&protocol.JoinRequest{NodeID: "writer-2", Capabilities: both})
	if why != "" {
		t.Fatalf("the current build was refused: %s", why)
	}
	release()

	var none *Coordinator
	if b := none.DeleteKeywordColumnBlockers(); len(b) == 0 {
		t.Fatal("a nil coordinator reported no blockers")
	}
}
