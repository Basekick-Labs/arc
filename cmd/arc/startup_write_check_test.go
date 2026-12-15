package main

import (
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
