package config

import (
	"fmt"
	"testing"

	"github.com/basekick-labs/arc/internal/sysmem"
)

func TestDeriveCompactionMemoryLimit(t *testing.T) {
	tests := []struct {
		name          string
		dbLimit       string
		maxConcurrent int
		want          string
		// skipRegexCheck marks fallback outputs that intentionally return the
		// (invalid) input verbatim rather than a derivable limit.
		skipRegexCheck bool
	}{
		{name: "even GB division", dbLimit: "8GB", maxConcurrent: 2, want: "4GB"},
		{name: "odd GB division keeps decimals", dbLimit: "7GB", maxConcurrent: 2, want: "3.5GB"},
		{name: "floors to 2 decimals, never rounds total up", dbLimit: "14GB", maxConcurrent: 3, want: "4.66GB"},
		{name: "MB unit preserved", dbLimit: "512MB", maxConcurrent: 2, want: "256MB"},
		{name: "decimal input", dbLimit: "2.5GB", maxConcurrent: 2, want: "1.25GB"},
		{name: "sub-GB decimal result", dbLimit: "0.5GB", maxConcurrent: 2, want: "0.25GB"},
		{name: "explicit B unit works", dbLimit: "100000B", maxConcurrent: 2, want: "50000B"},
		{name: "max_concurrent 1 returns input verbatim", dbLimit: "8GB", maxConcurrent: 1, want: "8GB"},
		{name: "max_concurrent 0 treated as default 2", dbLimit: "8GB", maxConcurrent: 0, want: "4GB"},
		{name: "whitespace tolerated like the validation regex", dbLimit: "8 GB", maxConcurrent: 2, want: "4GB"},
		// DuckDB's SET memory_limit rejects percent and unit-less forms, and
		// either as database.memory_limit aborts startup at the main DB's loud
		// SET — derive nothing rather than smuggle an un-SETtable value
		// downstream to the subprocess's warn-only SET.
		{name: "percent input derives nothing", dbLimit: "80%", maxConcurrent: 2, want: ""},
		{name: "unit-less input derives nothing", dbLimit: "1000000", maxConcurrent: 2, want: ""},
		{name: "percent with max_concurrent 1 still derives nothing", dbLimit: "80%", maxConcurrent: 1, want: ""},
		// Defensive fallbacks — unreachable through Load (dbLimit is already
		// regex-validated there); return the input verbatim, i.e. the
		// pre-derivation behavior of one full database limit per subprocess.
		{name: "unparseable input returned verbatim (defensive)", dbLimit: "lots", maxConcurrent: 2, want: "lots", skipRegexCheck: true},
		{name: "near-zero result falls back to input", dbLimit: "0.01GB", maxConcurrent: 2, want: "0.01GB"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := deriveCompactionMemoryLimit(tt.dbLimit, tt.maxConcurrent)
			if got != tt.want {
				t.Errorf("deriveCompactionMemoryLimit(%q, %d) = %q, want %q", tt.dbLimit, tt.maxConcurrent, got, tt.want)
			}
			// Whatever we derive must itself pass the memory_limit validation
			// regex — the derived value is later handed to DuckDB SET.
			if got != "" && !tt.skipRegexCheck && !memoryLimitRe.MatchString(got) {
				t.Errorf("derived value %q does not match memoryLimitRe", got)
			}
		})
	}
}

// TestValidateCompactionMemoryLimit covers the forms DuckDB's SET
// memory_limit accepts vs rejects. Unlike database.memory_limit (whose failed
// SET aborts startup loudly), the compaction subprocess only warns on a failed
// SET — so validation must reject anything DuckDB would refuse, or the
// subprocess runs silently unbounded.
func TestValidateCompactionMemoryLimit(t *testing.T) {
	valid := []string{"", "2GB", "512MB", "0.5GB", "8 GB", "100000B", "1.5TB", "4KB"}
	for _, v := range valid {
		if err := validateCompactionMemoryLimit(v); err != nil {
			t.Errorf("validateCompactionMemoryLimit(%q) = %v, want nil", v, err)
		}
	}
	invalid := []string{"40%", "80 %", "1000000", "0.5", "bogus", "GB", "-1GB"}
	for _, v := range invalid {
		if err := validateCompactionMemoryLimit(v); err == nil {
			t.Errorf("validateCompactionMemoryLimit(%q) = nil, want error", v)
		}
	}
}

// TestGetDefaultCompactionThreads_UsesEffectiveCores drives the effective-core
// count through the injectable seam, because CI runners may have no CPU quota.
func TestGetDefaultCompactionThreads_UsesEffectiveCores(t *testing.T) {
	original := effectiveCoresFn
	defer func() { effectiveCoresFn = original }()

	for _, c := range []struct {
		cores, maxConcurrent, want int
	}{
		{8, 2, 4},  // the default stays byte-for-byte equivalent to the prior half-core value
		{16, 4, 4}, // raised concurrency divides the cores; the pre-#1037 always-halve rule returns 8
		{8, 4, 2},  // a constrained process uses the same concurrency rule
		{8, 0, 4},  // an explicit max_concurrent = 0 falls back to two, as NewManager does
	} {
		t.Run(fmt.Sprintf("cores_%d_concurrent_%d", c.cores, c.maxConcurrent), func(t *testing.T) {
			effectiveCoresFn = func() int { return c.cores }
			if got := getDefaultCompactionThreads(c.maxConcurrent); got != c.want {
				t.Errorf("with %d effective cores and max_concurrent=%d: got %d, want %d", c.cores, c.maxConcurrent, got, c.want)
			}
		})
	}
}

// TestLoad_CompactionThreadsResolvesFromEffectiveCores pins Load's wiring with
// fixed injected core counts; it runs deterministically on low-core CI too.
func TestLoad_CompactionThreadsResolvesFromEffectiveCores(t *testing.T) {
	original := effectiveCoresFn
	defer func() { effectiveCoresFn = original }()
	t.Chdir(t.TempDir())

	for _, c := range []struct {
		cores, maxConcurrent, want int
	}{
		{8, 2, 4},
		{16, 4, 4},
	} {
		t.Run(fmt.Sprintf("cores_%d_concurrent_%d", c.cores, c.maxConcurrent), func(t *testing.T) {
			effectiveCoresFn = func() int { return c.cores }
			t.Setenv("ARC_COMPACTION_MAX_CONCURRENT", fmt.Sprint(c.maxConcurrent))
			t.Setenv("ARC_COMPACTION_THREADS", "0")
			t.Chdir(t.TempDir())

			cfg, err := Load()
			if err != nil {
				t.Fatalf("Load() error = %v", err)
			}
			if cfg.Compaction.Threads != c.want {
				t.Errorf("with %d effective cores and max_concurrent=%d: Compaction.Threads = %d, want %d", c.cores, c.maxConcurrent, cfg.Compaction.Threads, c.want)
			}
		})
	}
}

func TestLoad_ExplicitCompactionThreadsSurvives(t *testing.T) {
	original := effectiveCoresFn
	defer func() { effectiveCoresFn = original }()
	effectiveCoresFn = func() int { return 2 }
	t.Setenv("ARC_COMPACTION_THREADS", "6")
	t.Chdir(t.TempDir())

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.Compaction.Threads != 6 {
		t.Errorf("Compaction.Threads = %d, want 6 (explicit values are not rewritten)", cfg.Compaction.Threads)
	}
}

// TestDeriveCompactionMemoryLimit_EmptyDatabaseLimitDerivesFromSystem pins the
// contract change in #1026.
//
// This case used to return "", which was correct while database.memory_limit
// always had a value. It no longer does: Arc now leaves that empty so DuckDB
// applies its own cgroup-aware default. Returning "" here would mean EVERY
// compaction subprocess also falls back to DuckDB's default and takes 80% of the
// same cgroup — a main process plus the default two subprocesses budgeting 240%
// of the container. subprocess.go only warns when a SET fails, so it would do
// that silently.
//
// The share is detected*0.8/(maxConcurrent+1): the +1 reserves the main
// process's share, because the subprocesses are separate processes in the SAME
// cgroup rather than independent budgets.
func TestDeriveCompactionMemoryLimit_EmptyDatabaseLimitDerivesFromSystem(t *testing.T) {
	detected, _, ok := sysmem.Limit()
	if !ok {
		t.Skip("no memory limit detectable on this platform")
	}

	for _, maxConcurrent := range []int{1, 2, 4} {
		got := deriveCompactionMemoryLimit("", maxConcurrent)
		if got == "" {
			t.Fatalf("maxConcurrent=%d: derived \"\", so each subprocess would take DuckDB's own 80%% of the whole cgroup (#1026)", maxConcurrent)
		}
		if !memoryLimitRe.MatchString(got) {
			t.Fatalf("maxConcurrent=%d: derived %q, which config validation would reject", maxConcurrent, got)
		}
		if err := validateCompactionMemoryLimit(got); err != nil {
			t.Fatalf("maxConcurrent=%d: derived %q, which DuckDB would reject: %v", maxConcurrent, got, err)
		}

		// The whole point: a share, never the whole box.
		var bytes uint64
		if _, err := fmt.Sscanf(got, "%dB", &bytes); err != nil {
			t.Fatalf("derived %q is not the exact <bytes>B form: %v", got, err)
		}
		if bytes >= detected {
			t.Fatalf("maxConcurrent=%d: derived %d bytes from a detected limit of %d — that is not a share", maxConcurrent, bytes, detected)
		}
		want := uint64(float64(detected)*0.8) / uint64(maxConcurrent+1)
		if bytes != want {
			t.Fatalf("maxConcurrent=%d: derived %d bytes, want %d (detected*0.8/(maxConcurrent+1))", maxConcurrent, bytes, want)
		}
	}
}

// withSystemMemory injects the detected memory limit for one test.
func withSystemMemory(t *testing.T, bytes uint64, source sysmem.Source, ok bool) {
	t.Helper()
	original := systemMemoryLimitFn
	t.Cleanup(func() { systemMemoryLimitFn = original })
	systemMemoryLimitFn = func() (uint64, sysmem.Source, bool) { return bytes, source, ok }
}

// loadInEmptyDir runs Load with no config file and the memory keys unset.
func loadInEmptyDir(t *testing.T, dbLimit, compactionLimit string) *Config {
	t.Helper()
	t.Chdir(t.TempDir())
	t.Setenv("HOME", t.TempDir())
	t.Setenv("ARC_DATABASE_MEMORY_LIMIT", dbLimit)
	t.Setenv("ARC_COMPACTION_MEMORY_LIMIT", compactionLimit)
	t.Setenv("ARC_COMPACTION_MAX_CONCURRENT", "2")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	return cfg
}

// mainCompactionShare is the compaction subprocess limit main computed before
// #1367 with database.memory_limit unset: detected * 0.8 / (max_concurrent+1).
func mainCompactionShare(detected uint64, maxConcurrent int) string {
	if maxConcurrent <= 0 {
		maxConcurrent = 2
	}
	return formatDuckDBBytes(uint64(float64(detected)*0.8) / uint64(maxConcurrent+1))
}

// duckDBOwn is DuckDB's own default under a limit, as config computes it.
func duckDBOwn(l uint64) uint64 { return uint64(float64(l) * duckdbDefaultMemoryFraction) }

const gib = uint64(1 << 30)
const mib = uint64(1 << 20)

// TestDeriveDefaultDatabaseMemoryLimit_Sizes pins the per-size table the
// release note publishes (#1367): L minus max(1.5 GiB, 20% of L), never below
// L/2 (raised to 128 MiB) and never above DuckDB's own 80%.
func TestDeriveDefaultDatabaseMemoryLimit_Sizes(t *testing.T) {
	cases := []struct {
		detected uint64
		want     uint64
	}{
		{100 * mib, 80 * mib},  // L/2 and 128 MiB both above 80%: DuckDB's own value
		{200 * mib, 128 * mib}, // 128 MiB floor
		{256 * mib, 128 * mib},
		{512 * mib, 256 * mib}, // L/2
		{1 * gib, 512 * mib},
		{2 * gib, 1 * gib},
		{3 * gib, 1536 * mib},       // the #1367 reader: was DuckDB's 2.4 GiB
		{4 * gib, 4*gib - 1536*mib}, // L - reserve
		{6 * gib, 6*gib - 1536*mib},
		{7*gib + 512*mib, 6 * gib},    // 5 * reserve: L - reserve == 80%
		{8 * gib, duckDBOwn(8 * gib)}, // 80%, unchanged from DuckDB's own
		{64 * gib, duckDBOwn(64 * gib)},
	}
	for _, c := range cases {
		for _, source := range []sysmem.Source{sysmem.SourceCgroupV1, sysmem.SourceCgroupV2} {
			got := deriveDefaultDatabaseMemoryLimit(c.detected, source, true)
			if want := formatDuckDBBytes(c.want); got != want {
				t.Errorf("%s %d MiB: got %s, want %s", source, c.detected/mib, got, want)
			}
		}
	}
}

// TestDeriveDefaultDatabaseMemoryLimit_MonotonicAndBelowDuckDBDefault checks
// that a larger container never gets a smaller budget and that the derived
// value never exceeds what DuckDB would have taken by itself.
func TestDeriveDefaultDatabaseMemoryLimit_MonotonicAndBelowDuckDBDefault(t *testing.T) {
	var prev uint64
	for l := 64 * mib; l <= 80*gib; l += 32 * mib {
		got := deriveDefaultDatabaseMemoryLimit(l, sysmem.SourceCgroupV2, true)
		var v uint64
		if _, err := fmt.Sscanf(got, "%dB", &v); err != nil {
			t.Fatalf("L=%d: unparsable %q", l, got)
		}
		if v < prev {
			t.Fatalf("L=%d MiB: %d < %d at the previous size", l/mib, v, prev)
		}
		if duck := uint64(float64(l) * duckdbDefaultMemoryFraction); v > duck {
			t.Fatalf("L=%d MiB: %d above DuckDB's own %d", l/mib, v, duck)
		}
		prev = v
	}
}

// TestDeriveDefaultDatabaseMemoryLimit_OnlyUnderACgroup: a host limit, an
// unknown source or nothing detected leaves DuckDB's own default.
func TestDeriveDefaultDatabaseMemoryLimit_OnlyUnderACgroup(t *testing.T) {
	for _, c := range []struct {
		source sysmem.Source
		ok     bool
		bytes  uint64
	}{
		{sysmem.SourceMemInfo, true, 3 * gib},
		{sysmem.SourceSysctl, true, 3 * gib},
		{sysmem.SourceUnknown, true, 3 * gib},
		{sysmem.SourceCgroupV2, false, 3 * gib},
		{sysmem.SourceCgroupV2, true, 0},
	} {
		if got := deriveDefaultDatabaseMemoryLimit(c.bytes, c.source, c.ok); got != "" {
			t.Errorf("%s ok=%v %d: got %q, want \"\"", c.source, c.ok, c.bytes, got)
		}
	}
}

// TestLoad_CgroupMemoryDefaultLeavesHeadroom: under a 3 GiB cgroup, Load sets
// database.memory_limit to 1.5 GiB and leaves compaction sizing exactly as main
// had it (#1369 review: never derived from the main database's derived value).
func TestLoad_CgroupMemoryDefaultLeavesHeadroom(t *testing.T) {
	withSystemMemory(t, 3*gib, sysmem.SourceCgroupV2, true)
	cfg := loadInEmptyDir(t, "", "")
	if want := formatDuckDBBytes(1536 * mib); cfg.Database.MemoryLimit != want {
		t.Errorf("database.memory_limit = %q, want %q", cfg.Database.MemoryLimit, want)
	}
	if want := mainCompactionShare(3*gib, 2); cfg.Compaction.MemoryLimit != want {
		t.Errorf("compaction.memory_limit = %q, want main's %q", cfg.Compaction.MemoryLimit, want)
	}
	if cfg.Database.MemoryLimitFromCgroup != 3*gib {
		t.Errorf("MemoryLimitFromCgroup = %d, want %d", cfg.Database.MemoryLimitFromCgroup, 3*gib)
	}
}

// TestLoad_CompactionSizingUnchangedByDerivedLimit compares, for every cgroup
// size and max_concurrent, the compaction limit Load resolves with the
// database limit's formula against main's formula.
func TestLoad_CompactionSizingUnchangedByDerivedLimit(t *testing.T) {
	for _, l := range []uint64{256 * mib, 1 * gib, 2 * gib, 3 * gib, 8 * gib, 64 * gib} {
		for _, mc := range []string{"0", "1", "2", "4"} {
			withSystemMemory(t, l, sysmem.SourceCgroupV2, true)
			t.Chdir(t.TempDir())
			t.Setenv("HOME", t.TempDir())
			t.Setenv("ARC_DATABASE_MEMORY_LIMIT", "")
			t.Setenv("ARC_COMPACTION_MEMORY_LIMIT", "")
			t.Setenv("ARC_COMPACTION_MAX_CONCURRENT", mc)
			cfg, err := Load()
			if err != nil {
				t.Fatalf("L=%d mc=%s: %v", l, mc, err)
			}
			var n int
			if _, err := fmt.Sscanf(mc, "%d", &n); err != nil {
				t.Fatal(err)
			}
			if want := mainCompactionShare(l, n); cfg.Compaction.MemoryLimit != want {
				t.Errorf("L=%d MiB mc=%s: compaction.memory_limit = %q, want main's %q", l/mib, mc, cfg.Compaction.MemoryLimit, want)
			}
		}
	}
}

// TestLoad_ExplicitDatabaseMemoryLimitStillWins: an operator's value is used
// as is, compaction divides it as before, and nothing is probed.
func TestLoad_ExplicitDatabaseMemoryLimitStillWins(t *testing.T) {
	var detections int
	original := systemMemoryLimitFn
	t.Cleanup(func() { systemMemoryLimitFn = original })
	systemMemoryLimitFn = func() (uint64, sysmem.Source, bool) {
		detections++
		return 3 * gib, sysmem.SourceCgroupV2, true
	}
	cfg := loadInEmptyDir(t, "2GB", "")
	if cfg.Database.MemoryLimit != "2GB" {
		t.Errorf("database.memory_limit = %q, want explicit 2GB", cfg.Database.MemoryLimit)
	}
	if cfg.Database.MemoryLimitFromCgroup != 0 {
		t.Errorf("MemoryLimitFromCgroup = %d with an explicit limit, want 0", cfg.Database.MemoryLimitFromCgroup)
	}
	if cfg.Compaction.MemoryLimit != "1GB" {
		t.Errorf("compaction.memory_limit = %q, want 2GB / 2 = 1GB", cfg.Compaction.MemoryLimit)
	}
	if detections != 0 {
		t.Errorf("system memory probed %d times with an explicit database.memory_limit; want 0", detections)
	}
}

// TestLoad_RestoringPreviousBudgetNeedsBothKeys pins what the release note
// tells operators: setting only database.memory_limit to DuckDB's former 80%
// also changes compaction (explicit limit / max_concurrent instead of
// detected * 0.8 / (max_concurrent + 1)), so restoring the previous budgets
// takes both keys.
func TestLoad_RestoringPreviousBudgetNeedsBothKeys(t *testing.T) {
	withSystemMemory(t, 3*gib, sysmem.SourceCgroupV2, true)
	old := formatDuckDBBytes(duckDBOwn(3 * gib))
	oldCompaction := mainCompactionShare(3*gib, 2)

	cfg := loadInEmptyDir(t, old, "")
	if cfg.Compaction.MemoryLimit == oldCompaction {
		t.Fatalf("database.memory_limit alone restored compaction too (%q); the release note's two-key advice is then wrong", cfg.Compaction.MemoryLimit)
	}

	cfg = loadInEmptyDir(t, old, oldCompaction)
	if cfg.Database.MemoryLimit != old || cfg.Compaction.MemoryLimit != oldCompaction {
		t.Errorf("both keys set: database %q compaction %q, want %q and %q", cfg.Database.MemoryLimit, cfg.Compaction.MemoryLimit, old, oldCompaction)
	}
}

// TestLoad_ExplicitCompactionMemoryLimitStillWins: an explicit compaction
// limit is kept next to a derived database limit.
func TestLoad_ExplicitCompactionMemoryLimitStillWins(t *testing.T) {
	withSystemMemory(t, 3*gib, sysmem.SourceCgroupV2, true)
	cfg := loadInEmptyDir(t, "", "256MB")
	if want := formatDuckDBBytes(1536 * mib); cfg.Database.MemoryLimit != want {
		t.Errorf("database.memory_limit = %q, want the derived %q", cfg.Database.MemoryLimit, want)
	}
	if cfg.Compaction.MemoryLimit != "256MB" {
		t.Errorf("compaction.memory_limit = %q, want explicit 256MB", cfg.Compaction.MemoryLimit)
	}
}

// TestLoad_WithoutCgroupKeepsDuckDBDatabaseDefault: on a host, database.
// memory_limit stays empty and compaction keeps main's host-derived share.
func TestLoad_WithoutCgroupKeepsDuckDBDatabaseDefault(t *testing.T) {
	withSystemMemory(t, 3*gib, sysmem.SourceMemInfo, true)
	cfg := loadInEmptyDir(t, "", "")
	if cfg.Database.MemoryLimit != "" {
		t.Errorf("database.memory_limit = %q, want empty without a cgroup limit", cfg.Database.MemoryLimit)
	}
	if want := mainCompactionShare(3*gib, 2); cfg.Compaction.MemoryLimit != want {
		t.Errorf("compaction.memory_limit = %q, want main's %q", cfg.Compaction.MemoryLimit, want)
	}
}

// TestFormatDuckDBBytes_IsAcceptedEverywhere pins the string form.
//
// memoryLimitRe makes the unit OPTIONAL, so a bare number passes config
// validation and then hard-fails inside DuckDB with `Unknown unit for memory:
// ”` — a startup crash in every deployment. The binary units that would be
// exact (MiB/GiB) are the ones memoryLimitRe rejects, and MB/GB are powers of
// 1000 so they cannot render a byte count exactly. "<bytes>B" is the only form
// that is both exact and accepted by both validators.
func TestFormatDuckDBBytes_IsAcceptedEverywhere(t *testing.T) {
	for _, b := range []uint64{1, 256 << 20, 536870912, 1 << 30, 1<<30 + 1} {
		got := formatDuckDBBytes(b)
		if !memoryLimitRe.MatchString(got) {
			t.Fatalf("formatDuckDBBytes(%d) = %q, which memoryLimitRe rejects", b, got)
		}
		if err := validateDuckDBMemoryLimit("database.memory_limit", got); err != nil {
			t.Fatalf("formatDuckDBBytes(%d) = %q, rejected by the DuckDB rule: %v", b, got, err)
		}
	}
}

// TestValidateDuckDBMemoryLimit_RejectsWhatDuckDBRejects closes a pre-existing
// startup crash: database.memory_limit was checked against the loose regex only,
// so "50%" and a bare number passed config load and then failed inside DuckDB.
func TestValidateDuckDBMemoryLimit_RejectsWhatDuckDBRejects(t *testing.T) {
	for _, bad := range []string{"50%", "0", "536870912", "100"} {
		if err := validateDuckDBMemoryLimit("database.memory_limit", bad); err == nil {
			t.Errorf("validateDuckDBMemoryLimit accepted %q; DuckDB fails with \"Unknown unit for memory\" and the node would crash at startup", bad)
		}
	}
	for _, good := range []string{"", "8GB", "512MB", "536870912B", "1.5GB"} {
		if err := validateDuckDBMemoryLimit("database.memory_limit", good); err != nil {
			t.Errorf("validateDuckDBMemoryLimit rejected %q: %v", good, err)
		}
	}
}
