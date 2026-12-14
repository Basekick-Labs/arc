package compaction

import (
	"context"
	"encoding/json"
	"errors"
	"sort"
	"testing"
	"time"

	"github.com/basekick-labs/arc/internal/storage"
	"github.com/rs/zerolog"
)

func openJobsRig(t *testing.T) (*OpenJobs, storage.Backend) {
	t.Helper()
	b, err := storage.NewLocalBackend(t.TempDir(), zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	return NewOpenJobs(b), b
}

func excluded(o *OpenJobs, prefix string) []string {
	out := o.ExcludedFor(context.Background(), prefix)
	sort.Strings(out)
	return out
}

// Before the output exists the output is left out; once it exists, the
// inputs the manifest lists (not the parent's candidates: a corrupted input
// the job skipped stays readable); a finished job leaves nothing out.
func TestOpenJobsExcludesOneSide(t *testing.T) {
	o, b := openJobsRig(t)
	ctx := context.Background()
	out := "db/m/2026/10/20/10/m_x_b1_compacted.parquet"
	man := "_compaction_state/hourly/db/job1.json"
	in1, in2, bad := "db/m/2026/10/20/10/a.parquet", "db/m/2026/10/20/10/b.parquet", "db/m/2026/10/20/10/corrupt.parquet"
	before := o.Generation()
	o.register(out, man, []string{in1, in2, bad})
	g0 := o.Generation()
	if g0 == before {
		t.Fatal("registering a job did not change the generation; a cached read would miss it")
	}

	if got := excluded(o, "db/m/"); len(got) != 0 {
		t.Fatalf("output absent: excluded %v, want none (read as main does)", got)
	}
	if got := excluded(o, "db/other/"); len(got) != 0 {
		t.Fatalf("another measurement: excluded %v, want none", got)
	}
	data, _ := json.Marshal(&Manifest{OutputPath: out, InputFiles: []string{in1, in2}})
	if err := b.Write(ctx, man, data); err != nil {
		t.Fatal(err)
	}
	if err := b.Write(ctx, out, []byte("parquet")); err != nil {
		t.Fatal(err)
	}
	if got := excluded(o, "db/m/"); len(got) != 2 || got[0] != in1 || got[1] != in2 {
		t.Fatalf("output present: excluded %v, want the manifest's inputs only", got)
	}
	// The subprocess reports its inputs deleted: the job is over.
	o.finish(out, true)
	if got := excluded(o, "db/m/"); len(got) != 0 {
		t.Fatalf("finished: excluded %v, want none", got)
	}
	if o.Generation() == g0 {
		t.Fatal("generation unchanged after the set changed")
	}
}

// A failed delete keeps the entry until its manifest is gone; a manifest
// found in storage (an earlier process, a crash) becomes an entry.
func TestOpenJobsAdopt(t *testing.T) {
	o, b := openJobsRig(t)
	ctx := context.Background()
	out := "db/m/2026/10/20/10/m_y_b1_compacted.parquet"
	man := "_compaction_state/hourly/db/job2.json"
	in := "db/m/2026/10/20/10/a.parquet"
	o.register(out, man, []string{in})
	_ = b.Write(ctx, out, []byte("parquet"))
	o.finish(out, false) // inputs not all deleted
	m := &Manifest{OutputPath: out, InputFiles: []string{in}}
	o.adopt(map[string]*Manifest{man: m})
	if got := excluded(o, "db/m/"); len(got) != 1 || got[0] != in {
		t.Fatalf("after a failed delete: excluded %v, want the input", got)
	}
	// Recovery deleted the inputs and the manifest (never written to b here):
	// the cycle's prune drops the entry.
	o.pruneFinished(ctx)
	if got := excluded(o, "db/m/"); len(got) != 0 {
		t.Fatalf("after recovery: excluded %v, want none", got)
	}
	// Seeded from a surviving manifest at startup.
	o2, b2 := openJobsRig(t)
	_ = b2.Write(ctx, out, []byte("parquet"))
	o2.adopt(map[string]*Manifest{man: m})
	if got := excluded(o2, "db/m/"); len(got) != 1 || got[0] != in {
		t.Fatalf("seeded: excluded %v, want the input", got)
	}
	// An adoption never removes: a running job, and a finished one whose
	// manifest the adoption's listing lacked (not yet written, or unreadable,
	// #2043), both keep their entries.
	o3, _ := openJobsRig(t)
	o3.register(out, man, []string{in})
	other := "db/m/2026/10/20/11/m_z_b1_compacted.parquet"
	o3.register(other, "_compaction_state/hourly/db/job3.json", []string{in})
	o3.finish(other, false)
	o3.adopt(map[string]*Manifest{})
	if _, ok := o3.jobs[out]; !ok {
		t.Fatal("running job dropped by an adoption")
	}
	if _, ok := o3.jobs[other]; !ok {
		t.Fatal("finished job whose manifest the listing lacked dropped by an adoption")
	}
}

// The parent's output name and the job's are the same function.
func TestCompactionOutputNameShape(t *testing.T) {
	n := CompactionOutputName("cpu", "hourly", 3, mustTime("2026-10-20T10:00:00Z"))
	if want := "_b3_compacted.parquet"; len(n) < len(want) || n[len(n)-len(want):] != want {
		t.Fatalf("name %q", n)
	}
	if d := CompactionOutputName("cpu", "daily", 1, mustTime("2026-10-20T10:00:00Z")); d[len(d)-len("_b1_daily.parquet"):] != "_b1_daily.parquet" {
		t.Fatalf("daily name %q", d)
	}
}

func mustTime(s string) time.Time {
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		panic(err)
	}
	return t
}

// Each cycle drops a finished job once recovery has removed its manifest,
// without listing.
func TestOpenJobsPruneFinished(t *testing.T) {
	o, b := openJobsRig(t)
	ctx := context.Background()
	out := "db/m/2026/10/20/10/m_z_b1_compacted.parquet"
	man := "_compaction_state/hourly/db/job3.json"
	in := "db/m/2026/10/20/10/a.parquet"
	_ = b.Write(ctx, man, []byte(`{"output_path":"`+out+`","input_files":["`+in+`"]}`))
	_ = b.Write(ctx, out, []byte("parquet"))
	o.register(out, man, []string{in})
	o.finish(out, false)
	o.pruneFinished(ctx)
	if got := excluded(o, "db/m/"); len(got) != 1 {
		t.Fatalf("manifest still there: excluded %v, want the input", got)
	}
	_ = b.Delete(ctx, man)
	o.pruneFinished(ctx)
	if got := excluded(o, "db/m/"); len(got) != 0 {
		t.Fatalf("manifest gone: excluded %v, want none", got)
	}
	// A running job is never pruned (its manifest may not be written yet).
	o.register(out, man, []string{in})
	o.pruneFinished(ctx)
	if _, ok := o.jobs[out]; !ok {
		t.Fatal("running job pruned")
	}
}

// With the output in place and its manifest gone the inputs were deleted:
// nothing is left out and the entry goes, on any node (one that never runs a
// cycle included).
func TestOpenJobsDropsAnEntryWhoseManifestIsGone(t *testing.T) {
	o, b := openJobsRig(t)
	ctx := context.Background()
	out := "db/m/2026/10/20/10/m_w_b1_compacted.parquet"
	_ = b.Write(ctx, out, []byte("parquet"))
	o.adopt(map[string]*Manifest{"_compaction_state/hourly/db/job4.json": {OutputPath: out}})
	o.jobs[out].inputs = nil // force a manifest read
	g := o.Generation()
	if got := excluded(o, "db/m/"); len(got) != 0 {
		t.Fatalf("excluded %v, want none", got)
	}
	if _, ok := o.jobs[out]; ok || o.Generation() == g {
		t.Fatal("the entry for a job whose manifest is gone was kept")
	}
}

// A result with its inputs deleted, or a success that wrote nothing, ends a
// job; a failure does not.
func TestJobOver(t *testing.T) {
	for _, tc := range []struct {
		r    *SubprocessJobResult
		want bool
	}{
		{nil, false},
		{&SubprocessJobResult{Success: true, OutputFile: "x", SourcesDeleted: true}, true},
		{&SubprocessJobResult{Success: true, OutputFile: "x"}, false},
		{&SubprocessJobResult{Success: true}, true},
		{&SubprocessJobResult{Success: false}, false},
	} {
		if got := jobOver(tc.r); got != tc.want {
			t.Errorf("jobOver(%+v) = %v, want %v", tc.r, got, tc.want)
		}
	}
}

// The parent's chosen name reaches the job, and the job reports its deletes.
func TestSubprocessCarriesOutputNameAndSourcesDeleted(t *testing.T) {
	cfg := subprocessJobConfig(&SubprocessJobConfig{Measurement: "cpu", Tier: "hourly", OutputName: "cpu_x_b1_compacted.parquet"}, nil, zerolog.Nop(), nil, nil)
	if cfg.OutputName != "cpu_x_b1_compacted.parquet" {
		t.Fatalf("OutputName %q not carried to the job", cfg.OutputName)
	}
	j := NewJob(cfg)
	if got := j.outputFileName(); got != "cpu_x_b1_compacted.parquet" {
		t.Fatalf("job names its output %q, want the parent's", got)
	}
	j.sourcesDeleted = true
	if r := subprocessResult(j, nil); !r.SourcesDeleted {
		t.Fatal("SourcesDeleted not reported")
	}
}

// An edge-sync hub's spoke partition: the registered manifest is the one the
// job writes (its Manifest.Database keeps the spoke prefix).
func TestRegisterOpenJobUsesTheJobsManifestPath(t *testing.T) {
	b, err := storage.NewLocalBackend(t.TempDir(), zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	m := &Manager{OpenJobs: NewOpenJobs(b), ManifestManager: NewManifestManager(b, zerolog.Nop())}
	c := Candidate{Database: "spoke1/db", Measurement: "m", Tier: "hourly", PartitionPath: "spoke1/db/m/2026/10/20/10"}
	out := m.registerOpenJob(c, "job5", "m_x_b1_compacted.parquet")
	want := m.ManifestManager.GenerateManifestPath("hourly", "spoke1/db", c.PartitionPath, "job5")
	if got := m.OpenJobs.jobs[out].manifestPath; got != want {
		t.Fatalf("registered manifest %q, the job writes %q", got, want)
	}
}

// The hook runs once per job, the first time its output is seen.
func TestOpenJobsOnOutputSeenOnce(t *testing.T) {
	o, b := openJobsRig(t)
	ctx := context.Background()
	out := "db/m/2026/10/20/10/m_v_b1_compacted.parquet"
	calls := 0
	o.SetOnOutputSeen(func() { calls++ })
	o.register(out, "_compaction_state/hourly/db/job6.json", []string{"db/m/2026/10/20/10/a.parquet"})
	o.ExcludedFor(ctx, "db/m/")
	if calls != 0 {
		t.Fatal("hook ran before the output existed")
	}
	_ = b.Write(ctx, out, []byte("parquet"))
	o.ExcludedFor(ctx, "db/m/")
	o.ExcludedFor(ctx, "db/m/")
	if calls != 1 {
		t.Fatalf("hook ran %d times, want once", calls)
	}
}

type flakyBackend struct {
	storage.Backend
	statErr, readErr error
}

func (f *flakyBackend) StatFile(ctx context.Context, p string) (int64, error) {
	if f.statErr != nil {
		return 0, f.statErr
	}
	return f.Backend.StatFile(ctx, p)
}

func (f *flakyBackend) Read(ctx context.Context, p string) ([]byte, error) {
	if f.readErr != nil {
		return nil, f.readErr
	}
	return f.Backend.Read(ctx, p)
}

// The strict variant (the Iceberg export, #939 A0) fails where a read
// guesses: an output it cannot stat, a manifest it cannot read. An
// unparsable manifest is not retried into an error: it falls back to the
// candidates, as reads do.
func TestOpenJobsStrict(t *testing.T) {
	ctx := context.Background()
	o, b := openJobsRig(t)
	out := "db/m/2026/10/20/10/m_x_b1_compacted.parquet"
	man := "_compaction_state/hourly/db/job1.json"
	in1, in2 := "db/m/2026/10/20/10/a.parquet", "db/m/2026/10/20/10/b.parquet"
	data, _ := json.Marshal(&Manifest{OutputPath: out, InputFiles: []string{in1, in2}})
	if err := b.Write(ctx, man, data); err != nil {
		t.Fatal(err)
	}
	if err := b.Write(ctx, out, []byte("parquet")); err != nil {
		t.Fatal(err)
	}
	fb := &flakyBackend{Backend: b}
	o.backend = fb
	o.register(out, man, []string{in1, in2})

	fb.statErr = errors.New("throttled")
	if got := o.ExcludedFor(ctx, "db/m/"); len(got) != 0 {
		t.Fatalf("lenient, stat failing: excluded %v, want none", got)
	}
	if _, err := o.ExcludedForStrict(ctx, "db/m/"); err == nil {
		t.Fatal("strict, stat failing: no error")
	}
	fb.statErr = nil
	fb.readErr = errors.New("connection reset")
	if _, err := o.ExcludedForStrict(ctx, "db/m/"); err == nil {
		t.Fatal("strict, manifest unreadable: no error")
	}
	fb.readErr = nil
	got, err := o.ExcludedForStrict(ctx, "db/m/")
	sort.Strings(got)
	if err != nil || len(got) != 2 || got[0] != in1 || got[1] != in2 {
		t.Fatalf("strict, healthy: excluded %v (%v), want both inputs", got, err)
	}

	o2, b2 := openJobsRig(t)
	if err := b2.Write(ctx, man, []byte("{not json")); err != nil {
		t.Fatal(err)
	}
	if err := b2.Write(ctx, out, []byte("parquet")); err != nil {
		t.Fatal(err)
	}
	o2.register(out, man, []string{in1})
	if got, err := o2.ExcludedForStrict(ctx, "db/m/"); err != nil || len(got) != 1 || got[0] != in1 {
		t.Fatalf("strict, manifest unparsable: excluded %v (%v), want the candidates", got, err)
	}
}
