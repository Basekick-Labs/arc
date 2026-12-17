package config

import "testing"

// <target>.startup_write_check (#2080): on by default, off per target, for
// backup targets and the relay sides alike.
func TestTargetStartupWriteCheckKey(t *testing.T) {
	dir := caDir(t)
	backupTargetEnv(t, "s3")
	cfg, err := loadIn(t, dir, "")
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.Backup.Targets["audit"].StartupWriteCheck {
		t.Fatal("backup target startup_write_check defaults to false, want true")
	}
	if !cfg.EdgeSync.Spoke.Relay.Target.StartupWriteCheck {
		t.Fatal("spoke relay startup_write_check defaults to false, want true")
	}
	t.Setenv("ARC_BACKUP_TARGETS_AUDIT_STARTUP_WRITE_CHECK", "false")
	t.Setenv("ARC_EDGE_SYNC_IMPORT_RELAY_STARTUP_WRITE_CHECK", "false")
	cfg, err = loadIn(t, dir, "")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Backup.Targets["audit"].StartupWriteCheck {
		t.Fatal("ARC_BACKUP_TARGETS_AUDIT_STARTUP_WRITE_CHECK=false did not turn it off")
	}
	if cfg.EdgeSync.Import.Relay.Target.StartupWriteCheck {
		t.Fatal("ARC_EDGE_SYNC_IMPORT_RELAY_STARTUP_WRITE_CHECK=false did not turn it off")
	}
}
