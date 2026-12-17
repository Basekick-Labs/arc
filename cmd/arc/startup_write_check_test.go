package main

import (
	"context"
	"errors"
	"io/fs"
	"syscall"
	"testing"

	"github.com/basekick-labs/arc/internal/config"
	"github.com/basekick-labs/arc/internal/storage"
	"github.com/rs/zerolog"
)

// objectStore is a local backend that reports an object-store type.
type objectStore struct{ storage.Backend }

func (objectStore) Type() string { return "s3" }

// Which nodes skip the primary write check (#2079). Without clustering in the
// licence a configured reader runs standalone and is checked: the cluster
// never starts for it.
func TestPrimaryWriteCheckSkip(t *testing.T) {
	local, err := storage.NewLocalBackend(t.TempDir(), zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{}
	cfg.Storage.StartupWriteCheck = true
	if why := primaryWriteCheckSkip(cfg, local, false); why != "" {
		t.Errorf("standalone skipped: %s", why)
	}
	cfg.Cluster.Enabled, cfg.Cluster.Role = true, "reader"
	if why := primaryWriteCheckSkip(cfg, local, false); why != "" {
		t.Errorf("an unlicensed reader (it runs standalone) skipped: %s", why)
	}
	cfg.Storage.StartupWriteCheck = false
	if why := primaryWriteCheckSkip(cfg, local, false); why == "" {
		t.Error("storage.startup_write_check=false did not skip")
	}
	if why := primaryWriteCheckSkip(&config.Config{Storage: config.StorageConfig{StartupWriteCheck: true}}, nil, false); why == "" {
		t.Error("a nil backend was checked")
	}

	// Licensed: only a reader on an object store skips.
	cfg = &config.Config{}
	cfg.Storage.StartupWriteCheck = true
	cfg.Cluster.Enabled, cfg.Cluster.Role = true, "reader"
	if why := primaryWriteCheckSkip(cfg, objectStore{local}, true); why == "" {
		t.Error("a licensed reader on an object store was checked")
	}
	if why := primaryWriteCheckSkip(cfg, local, true); why != "" {
		t.Errorf("a licensed reader on local storage (its puller writes) skipped: %s", why)
	}
	cfg.Cluster.Role = "writer"
	if why := primaryWriteCheckSkip(cfg, objectStore{local}, true); why != "" {
		t.Errorf("a licensed writer skipped: %s", why)
	}
}

// faultStore fails chosen operations of a local backend.
type faultStore struct {
	storage.Backend
	writeErr, deleteErr error
}

func (f faultStore) Write(ctx context.Context, p string, d []byte) error {
	if f.writeErr != nil {
		return f.writeErr
	}
	return f.Backend.Write(ctx, p, d)
}

func (f faultStore) Delete(ctx context.Context, p string) error {
	if f.deleteErr != nil {
		return f.deleteErr
	}
	return f.Backend.Delete(ctx, p)
}

// runStartupWriteCheck's verdicts (#2079), pinned before #2080 moved its
// core into storage.RunWriteCheck: a pass, a full volume tolerated (#676), a
// refused delete tolerated (WORM), and a permission failure returned as a
// *WriteCheckError, which the primary Fatal and the cold-tier block rely on.
func TestRunStartupWriteCheckVerdicts(t *testing.T) {
	local, err := storage.NewLocalBackend(t.TempDir(), zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{}
	if err := runStartupWriteCheck(local, cfg, "primary", zerolog.Nop()); err != nil {
		t.Fatalf("healthy store: %v", err)
	}
	if err := runStartupWriteCheck(faultStore{Backend: local, writeErr: syscall.ENOSPC}, cfg, "primary", zerolog.Nop()); err != nil {
		t.Fatalf("full volume must be tolerated: %v", err)
	}
	if err := runStartupWriteCheck(faultStore{Backend: local, deleteErr: errors.New("WORM")}, cfg, "primary", zerolog.Nop()); err != nil {
		t.Fatalf("refused delete must be tolerated: %v", err)
	}
	err = runStartupWriteCheck(faultStore{Backend: local, writeErr: fs.ErrPermission}, cfg, "primary", zerolog.Nop())
	var wc *storage.WriteCheckError
	if !errors.As(err, &wc) || wc.Class != storage.ErrClassPermission {
		t.Fatalf("permission failure: err = %v, want a *WriteCheckError of class permission", err)
	}
}

// Which nodes probe their backup and relay destinations at startup (#2080):
// off with the global key; on a licensed cluster, not on readers or
// compactors, which never run a backup or a scheduled relay pass.
func TestDestinationWriteCheckSkip(t *testing.T) {
	cfg := &config.Config{}
	cfg.Storage.StartupWriteCheck = true
	if why := destinationWriteCheckSkip(cfg, false); why != "" {
		t.Errorf("standalone skipped: %s", why)
	}
	cfg.Cluster.Enabled = true
	for role, wantSkip := range map[string]bool{"writer": false, "reader": true, "compactor": true} {
		cfg.Cluster.Role = role
		if why := destinationWriteCheckSkip(cfg, true); (why != "") != wantSkip {
			t.Errorf("licensed %s: skip=%q, want skip=%v", role, why, wantSkip)
		}
		if why := destinationWriteCheckSkip(cfg, false); why != "" {
			t.Errorf("unlicensed %s (runs standalone) skipped: %s", role, why)
		}
	}
	cfg.Cluster.Role = "writer"
	cfg.Storage.StartupWriteCheck = false
	if why := destinationWriteCheckSkip(cfg, true); why == "" {
		t.Error("storage.startup_write_check=false did not skip")
	}
}
