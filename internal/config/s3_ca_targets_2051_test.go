package config

import (
	"path/filepath"
	"strings"
	"testing"
)

// backupTargetEnv configures one backup target, "audit", from the
// environment alone: discovery needs ARC_BACKUP_TARGET_NAMES and a default.
func backupTargetEnv(t *testing.T, typ string) {
	t.Helper()
	t.Setenv("ARC_BACKUP_TARGET_NAMES", "audit")
	t.Setenv("ARC_BACKUP_DEFAULT_TARGET", "audit")
	t.Setenv("ARC_BACKUP_TARGETS_AUDIT_TYPE", typ)
	switch typ {
	case "s3":
		t.Setenv("ARC_BACKUP_TARGETS_AUDIT_S3_BUCKET", "audit-backups")
	case "azure":
		t.Setenv("ARC_BACKUP_TARGETS_AUDIT_AZURE_ACCOUNT_NAME", "acct")
		t.Setenv("ARC_BACKUP_TARGETS_AUDIT_AZURE_CONTAINER", "audit")
	}
}

// A backup target's s3_ca_cert_file (#2051) is resolved to an absolute path,
// written back to the config, and carried into the storage spec the backup
// manager builds its client from.
func TestBackupTargetS3CACertFile(t *testing.T) {
	dir := caDir(t)
	backupTargetEnv(t, "s3")
	t.Setenv("ARC_BACKUP_TARGETS_AUDIT_S3_CA_CERT_FILE", "ca.pem")
	cfg, err := loadIn(t, dir, "")
	if err != nil {
		t.Fatal(err)
	}
	want := filepath.Join(dir, "ca.pem")
	if got := cfg.Backup.Targets["audit"].S3CACertFile; got != want {
		t.Fatalf("Targets[audit].S3CACertFile = %q, want %q", got, want)
	}
	if got := cfg.Backup.Targets["audit"].BackendSpec().S3.CACertFile; got != want {
		t.Fatalf("BackendSpec().S3.CACertFile = %q, want %q", got, want)
	}
}

// type minio takes the key like s3.
func TestBackupTargetS3CACertFileOnMinioTarget(t *testing.T) {
	dir := caDir(t)
	backupTargetEnv(t, "s3")
	t.Setenv("ARC_BACKUP_TARGETS_AUDIT_TYPE", "minio")
	t.Setenv("ARC_BACKUP_TARGETS_AUDIT_S3_CA_CERT_FILE", "ca.pem")
	cfg, err := loadIn(t, dir, "")
	if err != nil {
		t.Fatal(err)
	}
	if got, want := cfg.Backup.Targets["audit"].S3CACertFile, filepath.Join(dir, "ca.pem"); got != want {
		t.Fatalf("minio target S3CACertFile = %q, want %q", got, want)
	}
}

func TestBackupTargetS3CACertFileRefusedWhenUnusable(t *testing.T) {
	dir := caDir(t)
	backupTargetEnv(t, "s3")
	for _, v := range []string{"missing.pem", "not-pem.txt"} {
		t.Setenv("ARC_BACKUP_TARGETS_AUDIT_S3_CA_CERT_FILE", v)
		if _, err := loadIn(t, dir, ""); err == nil || !strings.Contains(err.Error(), "backup.targets.audit.s3_ca_cert_file") {
			t.Errorf("%s: err = %v, want a refusal naming backup.targets.audit.s3_ca_cert_file", v, err)
		}
	}
}

// On a target that is not s3/minio the key is ignored with a warning, and
// blanked, so no client is handed it.
func TestBackupTargetS3CACertFileIgnoredOnNonS3Target(t *testing.T) {
	dir := caDir(t)
	backupTargetEnv(t, "azure")
	t.Setenv("ARC_BACKUP_TARGETS_AUDIT_S3_CA_CERT_FILE", "missing.pem")
	cfg, err := loadIn(t, dir, "")
	if err != nil {
		t.Fatal(err)
	}
	if got := cfg.Backup.Targets["audit"].S3CACertFile; got != "" {
		t.Fatalf("S3CACertFile = %q on an azure target, want it blanked", got)
	}
	if !hasWarning(cfg, "backup.targets.audit.s3_ca_cert_file", "no effect") {
		t.Fatalf("no warning: %+v", cfg.Warnings)
	}
}

// Both relay sides (#1685) take the key, resolved on the config itself: the
// validator works on copies of the relay structs.
func TestEdgeSyncRelayS3CACertFile(t *testing.T) {
	dir := caDir(t)
	t.Setenv("ARC_EDGE_SYNC_SPOKE_SPOKE_ID", "rocket01")
	t.Setenv("ARC_EDGE_SYNC_SPOKE_HUB_ID", "hub-1")
	t.Setenv("ARC_EDGE_SYNC_SPOKE_SECRET", "0123456789abcdef0123456789abcdef")
	t.Setenv("ARC_EDGE_SYNC_SPOKE_RELAY_ENABLED", "true")
	t.Setenv("ARC_EDGE_SYNC_SPOKE_RELAY_TYPE", "s3")
	t.Setenv("ARC_EDGE_SYNC_SPOKE_RELAY_S3_BUCKET", "relay")
	t.Setenv("ARC_EDGE_SYNC_SPOKE_RELAY_S3_CA_CERT_FILE", "ca.pem")
	t.Setenv("ARC_EDGE_SYNC_HUB_ID", "hub-1")
	t.Setenv("ARC_EDGE_SYNC_IMPORT_RELAY_ENABLED", "true")
	t.Setenv("ARC_EDGE_SYNC_IMPORT_RELAY_TYPE", "s3")
	t.Setenv("ARC_EDGE_SYNC_IMPORT_RELAY_S3_BUCKET", "relay")
	t.Setenv("ARC_EDGE_SYNC_IMPORT_RELAY_STAGING_DIR", filepath.Join(t.TempDir(), "staging"))
	t.Setenv("ARC_EDGE_SYNC_IMPORT_RELAY_S3_CA_CERT_FILE", "ca.pem.bak")
	cfg, err := loadIn(t, dir, "")
	if err != nil {
		t.Fatal(err)
	}
	if got, want := cfg.EdgeSync.Spoke.Relay.Target.BackendSpec().S3.CACertFile, filepath.Join(dir, "ca.pem"); got != want {
		t.Errorf("spoke relay CACertFile = %q, want %q", got, want)
	}
	// Each side may name its own file: no DuckDB secret constrains them.
	if got, want := cfg.EdgeSync.Import.Relay.Target.BackendSpec().S3.CACertFile, filepath.Join(dir, "ca.pem.bak"); got != want {
		t.Errorf("import relay CACertFile = %q, want %q", got, want)
	}

	t.Setenv("ARC_EDGE_SYNC_IMPORT_RELAY_S3_CA_CERT_FILE", "missing.pem")
	if _, err := loadIn(t, dir, ""); err == nil || !strings.Contains(err.Error(), "edge_sync.import.relay.s3_ca_cert_file") {
		t.Errorf("missing import-relay bundle: err = %v, want a refusal naming the key", err)
	}
	t.Setenv("ARC_EDGE_SYNC_IMPORT_RELAY_S3_CA_CERT_FILE", "ca.pem.bak")
	t.Setenv("ARC_EDGE_SYNC_SPOKE_RELAY_S3_CA_CERT_FILE", "missing.pem")
	if _, err := loadIn(t, dir, ""); err == nil || !strings.Contains(err.Error(), "edge_sync.spoke.relay.s3_ca_cert_file") {
		t.Errorf("missing spoke-relay bundle: err = %v, want a refusal naming the key", err)
	}
	t.Setenv("ARC_EDGE_SYNC_SPOKE_RELAY_S3_CA_CERT_FILE", "ca.pem")

	// A disabled side is not validated, as for its other fields.
	t.Setenv("ARC_EDGE_SYNC_IMPORT_RELAY_ENABLED", "false")
	if _, err := loadIn(t, dir, ""); err != nil {
		t.Errorf("disabled import relay with a missing bundle: %v", err)
	}
}
