package backup

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/basekick-labs/arc/internal/storage"
	"github.com/rs/zerolog"
)

// errLostResponse is the failure #1110 is about: the object was committed and
// the call still returned an error (a lost response, or a deadline that fired
// after the commit). It is the only way a Write can leave an object behind on
// S3, Azure or GCS, which commit nothing on any other failure.
var errLostResponse = errors.New("fake: committed, but the response was lost")

// lostResponseBackend wraps a real backend and, for every key ending in
// failSuffix, performs the write and then reports it as failed. It embeds
// only storage.Backend, so it does NOT satisfy StagingInspector: it stands in
// for a remote destination, which takes the Delete branch of the
// compensation.
type lostResponseBackend struct {
	storage.Backend
	failSuffix string
	deleteErr  error // when set, Delete records the call and returns this instead

	mu        sync.Mutex
	deleted   []string
	deadlines []time.Duration // time left on the Delete's ctx; -1 when it had none
	ctxErrs   []error
}

func (b *lostResponseBackend) Write(ctx context.Context, path string, data []byte) error {
	if err := b.Backend.Write(ctx, path, data); err != nil {
		return err
	}
	if strings.HasSuffix(path, b.failSuffix) {
		return errLostResponse
	}
	return nil
}

func (b *lostResponseBackend) Delete(ctx context.Context, path string) error {
	b.mu.Lock()
	b.deleted = append(b.deleted, path)
	left := time.Duration(-1)
	if dl, ok := ctx.Deadline(); ok {
		left = time.Until(dl)
	}
	b.deadlines = append(b.deadlines, left)
	b.ctxErrs = append(b.ctxErrs, ctx.Err())
	b.mu.Unlock()
	if b.deleteErr != nil {
		return b.deleteErr
	}
	return b.Backend.Delete(ctx, path)
}

func (b *lostResponseBackend) deletedWithSuffix(suffix string) []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	var out []string
	for _, d := range b.deleted {
		if strings.HasSuffix(d, suffix) {
			out = append(out, d)
		}
	}
	return out
}

var _ storage.Backend = (*lostResponseBackend)(nil)

// syncBuffer is a bytes.Buffer safe to read while copy workers may still log.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) lines() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return strings.Split(strings.TrimSpace(b.buf.String()), "\n")
}

// captureWarnings points the manager's logger at a buffer, Warn and above.
func captureWarnings(m *Manager) *syncBuffer {
	out := &syncBuffer{}
	m.logger = zerolog.New(out).Level(zerolog.WarnLevel)
	return out
}

// manifestFailureWarnings returns the decoded log lines that carry the
// manifest-failure decision (the ones with a backup_state field).
func manifestFailureWarnings(t *testing.T, out *syncBuffer) []map[string]any {
	t.Helper()
	var found []map[string]any
	for _, line := range out.lines() {
		if line == "" {
			continue
		}
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatalf("log line is not JSON: %q: %v", line, err)
		}
		if _, ok := entry["backup_state"]; ok {
			found = append(found, entry)
		}
	}
	return found
}

// The manifest-failure text keeps main's (#1110 follow-up): the
// returned error is "failed to write the manifest to <target>: <cause>" and
// /status carries the cause alone, exactly as before #1110. The new reading
// of the failure goes to the log, never into either string.
func assertManifestFailureTextUnchanged(t *testing.T, err error, statusErr, describe string) {
	t.Helper()
	if want := "failed to write the manifest to " + describe + ": " + errLostResponse.Error(); err.Error() != want {
		t.Errorf("returned error = %q, want the unchanged %q", err.Error(), want)
	}
	if want := errLostResponse.Error(); statusErr != want {
		t.Errorf("/status error = %q, want the unchanged %q", statusErr, want)
	}
	for _, msg := range []string{err.Error(), statusErr} {
		for _, added := range []string{"complete and listed", "is partial", "take another"} {
			if strings.Contains(msg, added) {
				t.Errorf("user-visible failure text gained %q: %q; it belongs in the Warn log", added, msg)
			}
		}
	}
}

// A config copy whose write committed but reported failure is removed, so the
// manifest's has_config=false matches what the backup holds: no copy of
// arc.toml, with every target's credentials in it, sits in a backup that says
// it has none (#1110). The run still succeeds, because a failed config copy is
// tolerated by design.
func TestConfigCopyCompensatesACommittedButFailedWrite(t *testing.T) {
	rig := newConfigRig(t, writeConfig(t, "[server]\nport = 8000\n"))
	fake := &lostResponseBackend{Backend: rig.m.backupStorage, failSuffix: "/config/arc.toml"}
	rig.m.backupStorage = fake

	result, err := rig.m.CreateBackup(context.Background(), BackupOptions{IncludeConfig: true})
	if err != nil {
		t.Fatalf("CreateBackup: %v; a failed config copy must not fail the run", err)
	}
	id := result.Manifest.BackupID
	if result.Manifest.HasConfig {
		t.Fatal("manifest has_config=true for a config copy that reported failure")
	}
	if got := fake.deletedWithSuffix("/config/arc.toml"); len(got) != 1 || got[0] != id+"/config/arc.toml" {
		t.Fatalf("Delete calls for the config key = %v, want exactly [%s/config/arc.toml]", got, id)
	}
	if ok, err := fake.Backend.Exists(context.Background(), id+"/config/arc.toml"); err != nil || ok {
		t.Fatalf("config copy still in the backup after a failed write (exists=%v, err=%v); the manifest says the backup holds none", ok, err)
	}
	// Driven through the real call site, because the natural mistake there is
	// handing the cleanup the write's context: backupConfig cancels it before
	// it looks at the error, so the Delete would run on a dead context and
	// do nothing against a remote store.
	if err := fake.ctxErrs[0]; err != nil {
		t.Fatalf("the compensating Delete ran on a context already done (%v); it must derive from the run's context, not the write's", err)
	}
	if left := fake.deadlines[0]; left < 0 || left > destinationProbeTimeout {
		t.Fatalf("the compensating Delete had %v left; want a deadline of at most %v", left, destinationProbeTimeout)
	}
}

// The compensating Delete runs on a context of its own, bounded by the
// destination timeout and derived from the caller's: never unbounded (a
// stalled store must not hold the run, and the operation lock, for the rest of
// its budget on a path whose failure is otherwise tolerated in a minute), and
// never an already-expired one.
func TestCleanupPartialBackupWriteBoundsItsDelete(t *testing.T) {
	rig := newConfigRig(t, writeConfig(t, "x = 1\n"))
	fake := &lostResponseBackend{Backend: rig.m.backupStorage}
	rig.m.backupStorage = fake

	rig.m.cleanupPartialBackupWrite(context.Background(), rig.m.defaultDestination(), "backup-20260101-000000-abcdef12/config/arc.toml")

	if len(fake.deadlines) != 1 {
		t.Fatalf("Delete called %d times, want 1", len(fake.deadlines))
	}
	left := fake.deadlines[0]
	if left < 0 {
		t.Fatal("the compensating Delete ran on a context with no deadline")
	}
	if left > destinationProbeTimeout {
		t.Fatalf("the compensating Delete had %v left, more than destinationProbeTimeout (%v)", left, destinationProbeTimeout)
	}
	if fake.ctxErrs[0] != nil {
		t.Fatalf("the compensating Delete ran on a context already done: %v", fake.ctxErrs[0])
	}

	// A shorter deadline on the caller's context still wins.
	short, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	rig.m.cleanupPartialBackupWrite(short, rig.m.defaultDestination(), "backup-20260101-000000-abcdef12/config/arc.toml")
	if left := fake.deadlines[1]; left < 0 || left > 5*time.Second {
		t.Fatalf("the compensating Delete had %v left; the caller's shorter deadline must win", left)
	}
}

// A manifest whose write committed but reported failure is LEFT IN PLACE.
// Every other file of the leg landed before it, so it describes a complete,
// restorable leg; deleting it would turn that into an aborted run with all of
// its data present and nothing a restore can read, to agree with an error
// message. The listing then shows it, exactly as it shows a run whose
// finaliseRunIndex failed. The no-Delete half passes before #1110 by design
// (it pins the decision against a later "every write gets the same
// compensation" refactor). The error text is unchanged from before #1110; the
// Warn line saying the backup may be complete is new in #1110.
func TestManifestCommittedButFailedIsKept(t *testing.T) {
	rig := newConfigRig(t, writeConfig(t, "x = 1\n"))
	fake := &lostResponseBackend{Backend: rig.m.backupStorage, failSuffix: "/manifest.json"}
	rig.m.backupStorage = fake
	logs := captureWarnings(rig.m)

	_, err := rig.m.CreateBackup(context.Background(), BackupOptions{})
	if err == nil || !errors.Is(err, errLostResponse) {
		t.Fatalf("CreateBackup error = %v, want the manifest write's error surfaced", err)
	}
	assertManifestFailureTextUnchanged(t, err, rig.m.GetProgress().Error, "the backup destination")
	// "failed" must not read as "no backup": the log says the backup may be
	// complete and listed.
	warnings := manifestFailureWarnings(t, logs)
	if len(warnings) != 1 {
		t.Fatalf("manifest-failure log lines = %v, want exactly one", warnings)
	}
	w := warnings[0]
	if w["level"] != "warn" || w["backup_state"] != "complete_if_committed" {
		t.Errorf("log line = %v, want level=warn backup_state=complete_if_committed", w)
	}
	if msg, _ := w["message"].(string); !strings.Contains(msg, "complete and listed") {
		t.Errorf("log message does not say the backup may be complete and listed: %q", msg)
	}
	if _, ok := w["error"]; ok {
		t.Errorf("log line repeats the error, which the caller already logs: %v", w)
	}
	if _, ok := w["target"]; ok {
		t.Errorf("log line carries an empty target for the unnamed destination: %v", w)
	}
	if got := fake.deletedWithSuffix("/manifest.json"); len(got) != 0 {
		t.Fatalf("Delete issued for %v; a landed manifest is a complete leg and must not be removed", got)
	}
	backups, err := rig.m.ListBackups(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(backups) != 1 {
		t.Fatalf("listing shows %d backups, want the one whose manifest landed", len(backups))
	}
	if w["backup_id"] != backups[0].BackupID {
		t.Errorf("log backup_id = %v, want %s", w["backup_id"], backups[0].BackupID)
	}
	if ok, err := fake.Backend.Exists(context.Background(), backups[0].BackupID+"/manifest.json"); err != nil || !ok {
		t.Fatalf("manifest.json gone (exists=%v, err=%v)", ok, err)
	}
}

// The run index is never compensated either: it is overwritten in place
// ("started", then "complete"), so a Delete would destroy the intent record the
// listing uses to enumerate an aborted run's leftovers. Passes before #1110 by
// design.
func TestRunIndexCommittedButFailedIsKept(t *testing.T) {
	rig := newConfigRig(t, writeConfig(t, "x = 1\n"))
	fake := &lostResponseBackend{Backend: rig.m.backupStorage, failSuffix: "/index.json"}
	rig.m.backupStorage = fake

	if _, err := rig.m.CreateBackup(context.Background(), BackupOptions{}); err == nil {
		t.Fatal("CreateBackup succeeded although the run index write failed")
	}
	if got := fake.deletedWithSuffix("/index.json"); len(got) != 0 {
		t.Fatalf("Delete issued for %v; the run index must never be compensated", got)
	}
}

// stagingLostResponseBackend is lostResponseBackend that still answers as a
// StagingInspector, delegating to the LocalBackend underneath: the local
// destination, the default one and the most common.
type stagingLostResponseBackend struct {
	*lostResponseBackend
	si storage.StagingInspector
}

func (b *stagingLostResponseBackend) StagedSize(ctx context.Context, key string) (int64, error) {
	return b.si.StagedSize(ctx, key)
}

func (b *stagingLostResponseBackend) ReadStaged(ctx context.Context, key string, w io.Writer) error {
	return b.si.ReadStaged(ctx, key, w)
}

func (b *stagingLostResponseBackend) DeleteStaged(ctx context.Context, key string) error {
	return b.si.DeleteStaged(ctx, key)
}

func (b *stagingLostResponseBackend) ListStaged(ctx context.Context, prefix string) ([]storage.ObjectInfo, error) {
	return b.si.ListStaged(ctx, prefix)
}

var _ storage.StagingInspector = (*stagingLostResponseBackend)(nil)

// On a LOCAL destination the config copy is removed too. LocalBackend.Write
// leaves a file behind only when the directory fsync fails after the rename,
// and the cleanup helper's staging branch would not touch it (a Write leaves
// no staging file). The config site deletes the key on every backend.
func TestConfigCopyCompensatesOnALocalDestination(t *testing.T) {
	rig := newConfigRig(t, writeConfig(t, "x = 1\n"))
	si, ok := rig.m.backupStorage.(storage.StagingInspector)
	if !ok {
		t.Fatal("the rig's backup storage is not a StagingInspector; this test would not model a local destination")
	}
	fake := &stagingLostResponseBackend{
		lostResponseBackend: &lostResponseBackend{Backend: rig.m.backupStorage, failSuffix: "/config/arc.toml"},
		si:                  si,
	}
	rig.m.backupStorage = fake

	result, err := rig.m.CreateBackup(context.Background(), BackupOptions{IncludeConfig: true})
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	id := result.Manifest.BackupID
	if result.Manifest.HasConfig {
		t.Fatal("manifest has_config=true for a config copy that reported failure")
	}
	if ok, err := fake.Backend.Exists(context.Background(), id+"/config/arc.toml"); err != nil || ok {
		t.Fatalf("config copy still in a local backup after a failed write (exists=%v, err=%v)", ok, err)
	}
}

// A manifest that fails on a NON-default leg is not a complete backup, landed
// or not: the default leg commits last and never does, so the listing shows a
// partial run and restore refuses it. The Warn line must say so, not repeat
// the default leg's "complete and listed" (#1110 review); the error text stays
// as it was.
func TestRoutedManifestCommittedButFailedIsPartial(t *testing.T) {
	rig := newRoutedRig(t, map[string]string{"auditdb": "audit"})
	rig.write(t, "prod/cpu/2026/10/07/00/a.parquet", "PAR1")
	rig.write(t, "auditdb/cpu/2026/10/07/00/b.parquet", "PAR1")
	audit := rig.m.targets["audit"]
	fake := &lostResponseBackend{Backend: audit.backend, failSuffix: "/manifest.json"}
	audit.backend = fake
	rig.m.targets["audit"] = audit
	logs := captureWarnings(rig.m)

	_, err := rig.m.CreateBackup(context.Background(), BackupOptions{})
	if err == nil || !errors.Is(err, errLostResponse) {
		t.Fatalf("CreateBackup error = %v, want the manifest write's error surfaced", err)
	}
	assertManifestFailureTextUnchanged(t, err, rig.m.GetProgress().Error, "backup target audit")
	warnings := manifestFailureWarnings(t, logs)
	if len(warnings) != 1 {
		t.Fatalf("manifest-failure log lines = %v, want exactly one", warnings)
	}
	w := warnings[0]
	if w["level"] != "warn" || w["backup_state"] != "partial" || w["target"] != "audit" || w["default_target"] != "main" {
		t.Errorf("log line = %v, want level=warn backup_state=partial target=audit default_target=main", w)
	}
	msg, _ := w["message"].(string)
	if strings.Contains(msg, "is complete") {
		t.Errorf("log message calls a partial run complete: %q", msg)
	}
	if !strings.Contains(msg, "is partial") {
		t.Errorf("log message does not say the run is partial: %q", msg)
	}
	if _, ok := w["error"]; ok {
		t.Errorf("log line repeats the error, which the caller already logs: %v", w)
	}
	if got := fake.deletedWithSuffix("/manifest.json"); len(got) != 0 {
		t.Fatalf("Delete issued for %v; the manifest is never compensated", got)
	}
	listing, err := rig.m.ListBackupsDetailed(context.Background(), false)
	if err != nil {
		t.Fatal(err)
	}
	if len(listing.IncompleteRuns) != 1 || len(listing.IncompleteRuns[0].Missing) != 1 || listing.IncompleteRuns[0].Missing[0] != "main" {
		t.Fatalf("incomplete runs = %+v, want one run missing the default target", listing.IncompleteRuns)
	}
}

// If the compensating Delete of a failed config copy fails too, the backup may
// still hold arc.toml while its manifest says has_config=false: the state the
// cleanup exists to prevent. That is logged at Warn, with the backup id, so an
// operator hears of it; the run still succeeds.
func TestConfigCopyCleanupFailureWarns(t *testing.T) {
	rig := newConfigRig(t, writeConfig(t, "[server]\nport = 8000\n"))
	fake := &lostResponseBackend{Backend: rig.m.backupStorage, failSuffix: "/config/arc.toml", deleteErr: errors.New("delete refused")}
	rig.m.backupStorage = fake
	out := captureWarnings(rig.m)

	result, err := rig.m.CreateBackup(context.Background(), BackupOptions{IncludeConfig: true})
	if err != nil {
		t.Fatalf("CreateBackup: %v; a failed config cleanup must not fail the run", err)
	}
	id := result.Manifest.BackupID
	var found int
	for _, line := range out.lines() {
		if line == "" {
			continue
		}
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("log line is not JSON: %q", line)
		}
		if rec["level"] == "warn" && rec["backup_id"] == id && rec["path"] == id+"/config/arc.toml" && rec["error"] == "delete refused" {
			found++
		}
	}
	if found != 1 {
		t.Fatalf("Warn lines for the failed config cleanup = %d, want exactly 1; log:\n%s", found, strings.Join(out.lines(), "\n"))
	}
}
