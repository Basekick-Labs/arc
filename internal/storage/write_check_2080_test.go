package storage

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// A sweep leaves a probe another check may still be reading back (written
// within writeCheckSweepMinAge) and takes old ones, including names written
// before probes carried their write time (#2080).
func TestSweepWriteChecksLeavesYoungProbes(t *testing.T) {
	b := newFaultBackend(t)
	ctx := context.Background()
	young := WriteCheckRoot + "/" + strconv.FormatInt(time.Now().UnixNano(), 10) + "-aa.probe"
	old := WriteCheckRoot + "/" + strconv.FormatInt(time.Now().Add(-time.Hour).UnixNano(), 10) + "-bb.probe"
	legacy := WriteCheckRoot + "/0123456789abcdef.probe"
	for _, k := range []string{young, old, legacy} {
		if err := b.Backend.Write(ctx, k, []byte("x")); err != nil {
			t.Fatal(err)
		}
	}
	n, failed, err := SweepWriteChecks(ctx, b, 100)
	if err != nil || n != 2 || failed != 0 {
		t.Fatalf("sweep removed %d, failed %d (%v), want 2, 0", n, failed, err)
	}
	if left := probesLeft(t, b); len(left) != 1 || left[0] != young {
		t.Fatalf("left %v, want only the young probe %s", left, young)
	}
}

// KeyPrefix places the probe, and its sweep, under that prefix only.
func TestWriteCheckKeyPrefix(t *testing.T) {
	b := newFaultBackend(t)
	ctx := context.Background()
	// A refused delete keeps the probe where it was written.
	b.deleteErr = errors.New("delete refused")
	opts := fastOpts
	opts.KeyPrefix = "spoke01/"
	if _, err := CheckWriteAccess(ctx, b, opts); err != nil {
		t.Fatal(err)
	}
	b.deleteErr = nil
	keys, err := b.List(ctx, "spoke01/"+WriteCheckRoot+"/")
	if err != nil || len(keys) != 1 || !strings.HasSuffix(keys[0], ".probe") {
		t.Fatalf("probes under spoke01/: %v (%v), want one", keys, err)
	}
	if root := probesLeft(t, b); len(root) != 0 {
		t.Fatalf("probe written at the root too: %v", root)
	}
	_ = b.Delete(ctx, keys[0])
	// A sweep with another prefix does not touch it.
	old := "spoke01/" + WriteCheckRoot + "/0123.probe"
	_ = b.Backend.Write(ctx, old, []byte("x"))
	if n, _, _ := SweepWriteChecksIn(ctx, b, "spoke02/", 100); n != 0 {
		t.Fatalf("a sweep of spoke02/ removed %d of spoke01's probes", n)
	}
	if n, _, _ := SweepWriteChecksIn(ctx, b, "spoke01/", 100); n != 1 {
		t.Fatalf("a sweep of spoke01/ removed %d, want 1", n)
	}
}

// RunWriteCheck reports every part of the outcome and decides nothing: a
// full volume is a *WriteCheckError of class no space for the caller to
// judge, not a pass.
func TestRunWriteCheckOutcome(t *testing.T) {
	b := newFaultBackend(t)
	if out := RunWriteCheck(context.Background(), b, fastOpts); out.Err != nil || out.DeleteErr != nil {
		t.Fatalf("healthy store: %+v", out)
	}
	b.writeErrs = []error{syscall.ENOSPC}
	out := RunWriteCheck(context.Background(), b, fastOpts)
	var wc *WriteCheckError
	if !errors.As(out.Err, &wc) || wc.Class != ErrClassNoSpace {
		t.Fatalf("full volume: err = %v, want a *WriteCheckError of class no space", out.Err)
	}
}
