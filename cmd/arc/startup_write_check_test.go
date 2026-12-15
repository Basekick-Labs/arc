package main

import (
	"testing"

	"github.com/basekick-labs/arc/internal/config"
	"github.com/basekick-labs/arc/internal/storage"
	"github.com/rs/zerolog"
)

// Which nodes skip the primary write check (#2079). With no licence client
// licenseHasClustering is false, so a configured reader runs standalone and
// is checked: the cluster never starts for it.
func TestPrimaryWriteCheckSkip(t *testing.T) {
	local, err := storage.NewLocalBackend(t.TempDir(), zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{}
	cfg.Storage.StartupWriteCheck = true
	if why := primaryWriteCheckSkip(cfg, local, nil); why != "" {
		t.Errorf("standalone skipped: %s", why)
	}
	cfg.Cluster.Enabled, cfg.Cluster.Role = true, "reader"
	if why := primaryWriteCheckSkip(cfg, local, nil); why != "" {
		t.Errorf("an unlicensed reader (it runs standalone) skipped: %s", why)
	}
	cfg.Storage.StartupWriteCheck = false
	if why := primaryWriteCheckSkip(cfg, local, nil); why == "" {
		t.Error("storage.startup_write_check=false did not skip")
	}
	if why := primaryWriteCheckSkip(&config.Config{Storage: config.StorageConfig{StartupWriteCheck: true}}, nil, nil); why == "" {
		t.Error("a nil backend was checked")
	}
}
