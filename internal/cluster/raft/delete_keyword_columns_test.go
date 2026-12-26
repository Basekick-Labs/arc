package raft

import (
	"bytes"
	"io"
	"testing"
)

// pr-ct: the flag needs cluster policies and every node, is one-way, and
// survives a snapshot (a node restoring one keeps refusing older joins).
func TestDeleteKeywordColumnsFlag(t *testing.T) {
	x := takeoverFSM(t)
	x.refused(CommandEnableDeleteKeywordColumns, EnablePolicyKindPayload{Nodes: allNodes, Now: t0})
	x = cpFSM(t)
	x.refused(CommandEnableDeleteKeywordColumns, EnablePolicyKindPayload{Nodes: []string{"w1"}, Now: t0})
	if x.f.DeleteKeywordColumnsEnabled() {
		t.Fatal("on without every node")
	}
	x.ok(CommandEnableDeleteKeywordColumns, EnablePolicyKindPayload{Nodes: allNodes, Now: t0})
	if !x.f.DeleteKeywordColumnsEnabled() {
		t.Fatal("not on")
	}
	snap, err := x.f.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := snap.Persist(&testSnapshotSink{Writer: &buf}); err != nil {
		t.Fatal(err)
	}
	f2 := newTestFSM()
	if err := f2.Restore(io.NopCloser(bytes.NewReader(buf.Bytes()))); err != nil {
		t.Fatal(err)
	}
	if !f2.DeleteKeywordColumnsEnabled() {
		t.Fatal("flag lost across a snapshot")
	}
	// A snapshot from before the flag restores it off.
	y := cpFSM(t)
	snap2, _ := y.f.Snapshot()
	var buf2 bytes.Buffer
	if err := snap2.Persist(&testSnapshotSink{Writer: &buf2}); err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(buf2.Bytes(), []byte("delete_keyword_columns")) {
		t.Fatal("a snapshot that never had the flag carries it")
	}
	if err := f2.Restore(io.NopCloser(bytes.NewReader(buf2.Bytes()))); err != nil {
		t.Fatal(err)
	}
	if f2.DeleteKeywordColumnsEnabled() {
		t.Fatal("restored on from a snapshot without it")
	}
}
