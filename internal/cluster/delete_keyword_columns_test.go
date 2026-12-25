package cluster

import (
	"fmt"
	"testing"

	"github.com/basekick-labs/arc/internal/cluster/raft"
)

// pr-ct: a DELETE record holding a time-keyword column spelling runs only
// while every node advertises that it replays it (an older build, or one
// rolled back to it, does not).
func TestDeleteKeywordColumnBlockers(t *testing.T) {
	c := originRig(t, "writer-1", RoleWriter)
	if !hasCapability(c.localCapabilities(), raft.CapabilityDeleteKeywordColumns) {
		t.Fatalf("capabilities %v lack %s", c.localCapabilities(), raft.CapabilityDeleteKeywordColumns)
	}
	kw := []string{raft.CapabilityDeleteKeywordColumns}
	capNodes(t, c, map[string][]string{"raft-1": kw, "writer-1": kw, "writer-2": kw, "reader-1": nil})
	if b := c.DeleteKeywordColumnBlockers(); fmt.Sprint(b) != "[reader-1]" {
		t.Fatalf("blockers %v, want [reader-1]", b)
	}
	capNodes(t, c, map[string][]string{"reader-1": kw})
	if b := c.DeleteKeywordColumnBlockers(); len(b) != 0 {
		t.Fatalf("blockers %v, want none", b)
	}
	var none *Coordinator
	if b := none.DeleteKeywordColumnBlockers(); len(b) == 0 {
		t.Fatal("a nil coordinator reported no blockers")
	}
}
