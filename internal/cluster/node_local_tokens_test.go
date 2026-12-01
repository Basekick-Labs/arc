package cluster

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/basekick-labs/arc/internal/cluster/protocol"
	"github.com/basekick-labs/arc/internal/cluster/raft"
)

// nlRig: cluster policies on and the node-local token names flag on, this
// node writer-1.
func nlRig(t *testing.T) *Coordinator {
	t.Helper()
	c := originRig(t, "writer-1", RoleWriter)
	local := c.localCapabilities()
	if !hasCapability(local, raft.CapabilityNodeLocalTokens) {
		t.Fatalf("this build does not advertise %s", raft.CapabilityNodeLocalTokens)
	}
	capNodes(t, c, map[string][]string{"raft-1": local, "writer-1": local, "writer-2": local, "reader-1": local})
	c.maybeEnableClusterPolicies()
	waitFSM(t, c.ClusterPoliciesActive)
	c.maybeEnablePolicyKinds()
	waitFSM(t, c.fsmOrNil().NodeLocalTokensEnabled)
	return c
}

// The publisher publishes this node's set once ready, only on a difference,
// and a nudge-driven pass publishes a change at once.
func TestNodeLocalTokensPublisher(t *testing.T) {
	c := nlRig(t)
	ctx := context.Background()
	var ready atomic.Bool
	var calls atomic.Int32
	set := []raft.NodeLocalToken{{ID: 3, Name: "legacy"}}
	c.SetLocalTokenLister(func(context.Context) ([]raft.NodeLocalToken, bool, error) {
		calls.Add(1)
		return append([]raft.NodeLocalToken(nil), set...), ready.Load(), nil
	})
	if c.publishNodeLocalTokens(ctx) {
		t.Fatal("a pass before the node was ready reported its set published (slow pace)")
	}
	if c.fsmOrNil().NodeLocalTokensOf("writer-1") != nil {
		t.Fatal("published before the node was ready")
	}
	ready.Store(true)
	if !c.publishNodeLocalTokens(ctx) {
		t.Fatal("the publishing pass did not report its set published")
	}
	if got := c.fsmOrNil().NodeLocalTokensOf("writer-1"); got["legacy"] != 3 {
		t.Fatalf("published %v", got)
	}
	if node, _, ok := c.NodeLocalTokenHolder("legacy"); !ok || node != "writer-1" {
		t.Fatal("holder not visible")
	}
	idx := c.fsmOrNil().AppliedDone()
	if !c.publishNodeLocalTokens(ctx) { // unchanged: nothing proposed
		t.Fatal("an unchanged set did not report published")
	}
	if c.fsmOrNil().AppliedDone() != idx {
		t.Fatal("republished an unchanged set")
	}
	set = nil // the local row was deleted
	c.publishNodeLocalTokens(ctx)
	if c.fsmOrNil().NodeLocalTokensOf("writer-1") != nil {
		t.Fatal("a freed name stayed reserved")
	}
	// The nudge never blocks, even unconsumed.
	c.NudgeNodeLocalTokens()
	c.NudgeNodeLocalTokens()
}

// Nothing is published before the flag.
func TestNodeLocalTokensPublisherWaitsForTheFlag(t *testing.T) {
	c := originRig(t, "writer-1", RoleWriter)
	called := false
	c.SetLocalTokenLister(func(context.Context) ([]raft.NodeLocalToken, bool, error) {
		called = true
		return nil, true, nil
	})
	c.publishNodeLocalTokens(context.Background())
	if called {
		t.Fatal("listed before the flag")
	}
}

// A node publishes its own set only.
func TestForwardApply_NodeLocalTokens(t *testing.T) {
	c := nlRig(t)
	own, _ := json.Marshal(raft.SetNodeLocalTokensPayload{NodeID: "writer-2", Tokens: []raft.NodeLocalToken{{ID: 3, Name: "x"}}})
	if ack := forwardOnce(t, c, "writer-2", &raft.Command{Type: raft.CommandSetNodeLocalTokens, Payload: own}); ack.Status != "ok" {
		t.Fatalf("own set: %+v", ack)
	}
	if ack := forwardOnce(t, c, "reader-1", &raft.Command{Type: raft.CommandSetNodeLocalTokens, Payload: own}); ack.Status == "ok" {
		t.Fatalf("another node's set accepted: %+v", ack)
	}
	readerOwn, _ := json.Marshal(raft.SetNodeLocalTokensPayload{NodeID: "reader-1", Tokens: []raft.NodeLocalToken{{ID: 4, Name: "y"}}})
	if ack := forwardOnce(t, c, "reader-1", &raft.Command{Type: raft.CommandSetNodeLocalTokens, Payload: readerOwn}); ack.Status != "ok" {
		t.Fatalf("a reader's own set: %+v", ack)
	}
}

// The trimmed set, with names JSON escapes worst, fits the forward frame
// after the forward's double encoding.
func TestNodeLocalTokensTrimFitsTheForwardFrame(t *testing.T) {
	toks := make([]raft.NodeLocalToken, 0, 5000)
	for i := 0; i < 5000; i++ {
		toks = append(toks, raft.NodeLocalToken{ID: int64(i + 1), Name: strings.Repeat("<", 250) + strings.Repeat("z", i%6) + string(rune(0x4e00+i))})
	}
	warned := false
	trimmed := trimNodeLocalTokens("writer-1-with-a-long-node-id", toks, func(error, string) { warned = true })
	if !warned || len(trimmed) == 0 || len(trimmed) >= len(toks) {
		t.Fatalf("trimmed to %d of %d, warned %v", len(trimmed), len(toks), warned)
	}
	payload, _ := json.Marshal(raft.SetNodeLocalTokensPayload{NodeID: "writer-1-with-a-long-node-id", Tokens: trimmed})
	cmdJSON, _ := json.Marshal(&raft.Command{Type: raft.CommandSetNodeLocalTokens, Payload: payload})
	msg := &protocol.Message{Type: protocol.MsgForwardApply, Payload: &protocol.ForwardApplyRequest{CommandJSON: cmdJSON, NodeID: "writer-1-with-a-long-node-id", Nonce: strings.Repeat("n", 64), HMAC: strings.Repeat("h", 64)}}
	if err := protocol.NewEncoder(&bytes.Buffer{}).Encode(msg); err != nil {
		t.Fatalf("the trimmed set does not fit the forward frame: %v", err)
	}
}

// An entry the cluster would refuse (an over-long name) is left out, not the
// whole set refused with it.
func TestNodeLocalTokensPublisherDropsUnpublishableNames(t *testing.T) {
	c := nlRig(t)
	c.SetLocalTokenLister(func(context.Context) ([]raft.NodeLocalToken, bool, error) {
		return []raft.NodeLocalToken{{ID: 3, Name: "ok"}, {ID: 4, Name: strings.Repeat("l", 300)}}, true, nil
	})
	c.publishNodeLocalTokens(context.Background())
	got := c.fsmOrNil().NodeLocalTokensOf("writer-1")
	if got["ok"] != 3 || len(got) != 1 {
		t.Fatalf("published %v", got)
	}
}
