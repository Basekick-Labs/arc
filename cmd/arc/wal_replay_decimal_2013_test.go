package main

// A WAL entry holding a value a declared decimal column cannot hold (a NaN a
// release before #2013 accepted, or a string infinity v26.09.x appended to
// the WAL before converting) replays with that value as NULL, and every other
// row of the WAL replays: the entry does not fail, the rows after it in its
// file and the files after it are not held back, nothing is quarantined.

import (
	"context"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/basekick-labs/arc/internal/config"
	"github.com/basekick-labs/arc/internal/ingest"
	"github.com/basekick-labs/arc/internal/storage"
	"github.com/basekick-labs/arc/internal/wal"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

// replayDecimalWAL writes each entry into a WAL file of its own through a
// buffer without decimal config (as a release that accepted the value did),
// replays the WAL through the production callbacks into a buffer that
// declares dc:price=15,2, and returns the replayed price of each row by its
// "i" (nil for NULL) and the names left in the WAL directory.
func replayDecimalWAL(t *testing.T, entries ...map[string][]interface{}) (map[int64]interface{}, []string) {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	walDir := filepath.Join(dir, "wal")
	cfg := func(decimal []string) *config.IngestConfig {
		return &config.IngestConfig{MaxBufferSize: 1_000_000, MaxBufferAgeMS: 600000,
			Compression: "snappy", ShardCount: 2, FlushWorkers: 1, FlushQueueSize: 8, FlushTimeoutSeconds: 5,
			DecimalColumns: decimal}
	}
	w, err := wal.NewWriter(&wal.WriterConfig{WALDir: walDir, SyncMode: wal.SyncModeFsync, Logger: zerolog.Nop()})
	require.NoError(t, err)
	discard, err := storage.NewLocalBackend(filepath.Join(dir, "never-flushed"), zerolog.Nop())
	require.NoError(t, err)
	src := ingest.NewArrowBuffer(cfg(nil), discard, zerolog.Nop())
	src.SetWAL(w)
	for _, e := range entries {
		require.NoError(t, src.WriteColumnarDirect(ctx, "test", "dc", e))
		require.NoError(t, w.Rotate()) // one closed WAL file per entry
	}

	replayRoot := filepath.Join(dir, "replayed")
	backend, err := storage.NewLocalBackend(replayRoot, zerolog.Nop())
	require.NoError(t, err)
	dst := ingest.NewArrowBuffer(cfg([]string{"dc:price=15,2"}), backend, zerolog.Nop())
	t.Cleanup(func() { _ = dst.Close(); _ = w.Close() })
	_, err = wal.NewRecovery(walDir, zerolog.Nop()).RecoverWithOptions(ctx, nil, &wal.RecoveryOptions{
		SkipActiveFile:                 w.CurrentFile(),
		BatchSize:                      10000,
		ValidateTrackedRows:            validateTrackedWALRecoveryRows,
		TrackedRowCallback:             createTrackedWALRecoveryCallback(dst, zerolog.Nop()),
		ColumnarCallbackWithTagColumns: createColumnarRecoveryCallback(dst, zerolog.Nop()),
	})
	require.NoError(t, err)
	require.NoError(t, dst.FlushAllAndWait(ctx))

	got := map[int64]interface{}{}
	_ = filepath.Walk(replayRoot, func(p string, info os.FileInfo, err error) error {
		if err != nil || info.IsDir() || !strings.HasSuffix(p, ".parquet") || strings.Contains(p, "_schema") {
			return err
		}
		f, err := os.Open(p)
		require.NoError(t, err)
		defer f.Close()
		pf, err := file.NewParquetReader(f)
		require.NoError(t, err)
		defer pf.Close()
		fr, err := pqarrow.NewFileReader(pf, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
		require.NoError(t, err)
		tbl, err := fr.ReadTable(ctx)
		require.NoError(t, err)
		defer tbl.Release()
		tr := array.NewTableReader(tbl, -1)
		defer tr.Release()
		for tr.Next() {
			rec := tr.RecordBatch()
			ids := rec.Column(rec.Schema().FieldIndices("i")[0]).(*array.Int64)
			price := rec.Column(rec.Schema().FieldIndices("price")[0])
			for r := 0; r < int(rec.NumRows()); r++ {
				if price.IsNull(r) {
					got[ids.Value(r)] = nil
					continue
				}
				d := price.(*array.Decimal128)
				got[ids.Value(r)] = d.Value(r).ToString(2)
			}
		}
		return nil
	})
	des, err := os.ReadDir(walDir)
	require.NoError(t, err)
	var names []string
	for _, de := range des {
		names = append(names, de.Name())
	}
	return got, names
}

func entry(first int64, prices ...interface{}) map[string][]interface{} {
	cols := map[string][]interface{}{"time": {}, "i": {}, "price": {}}
	for k, p := range prices {
		i := first + int64(k)
		cols["time"] = append(cols["time"], int64(1767225600000000)+i*1_000_000)
		cols["i"] = append(cols["i"], i)
		cols["price"] = append(cols["price"], p)
	}
	return cols
}

func requireReplayed(t *testing.T, got map[int64]interface{}, walNames []string, want map[int64]interface{}) {
	t.Helper()
	require.Equal(t, want, got)
	for _, n := range walNames {
		require.False(t, strings.HasSuffix(n, ".failed"), "a WAL file was quarantined: %v", walNames)
	}
}

// A float NaN, as main and v26.09.x accepted it into a decimal column.
func TestWALReplayDecimalNaNIsNull2013(t *testing.T) {
	got, names := replayDecimalWAL(t, entry(0, 1.5, math.NaN(), 2.5), entry(3, 3.5, 4.5))
	requireReplayed(t, got, names, map[int64]interface{}{0: "1.50", 1: nil, 2: "2.50", 3: "3.50", 4: "4.50"})
}

// A string infinity, as v26.09.4 appended it to the WAL before converting
// (that release then panicked converting it, at the write and at every
// start's replay).
func TestWALReplayDecimalStringInfIsNull2013(t *testing.T) {
	got, names := replayDecimalWAL(t, entry(0, "1.5", "inf", "2.5"), entry(3, "3.5", "4.5"))
	requireReplayed(t, got, names, map[int64]interface{}{0: "1.50", 1: nil, 2: "2.50", 3: "3.50", 4: "4.50"})
}
