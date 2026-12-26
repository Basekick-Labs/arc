package ingest

import (
	"context"
	"errors"
	"testing"

	"github.com/basekick-labs/arc/pkg/models"
	"github.com/stretchr/testify/require"
)

// A NUL byte in a tag or field name is refused at live ingest: DuckDB hands
// result names out as C strings, so "a\x00b" comes back as "a" and
// "time\x00x" as a second "time". Other control bytes cross C strings
// intact and stay accepted; replay keeps an acknowledged NUL column.

func TestColumnNameNULRule(t *testing.T) {
	refused := []string{"\x00", "\x00a", "a\x00b", "a\x00", "time\x00x", "time\x00", "host\x00x"}
	for _, name := range refused {
		require.Equal(t, ColumnNameNUL, ColumnNameProblem(name), "%q", name)
		require.Empty(t, storedColumnNameProblem(name), "replay keeps %q", name)
	}
	// Pinned on purpose: widening to every control byte is a decision, not a
	// drive-by (see the plan's measurements: these read back intact).
	for _, name := range []string{"a\x01b", "a\tb", "a\nb", "a\rb", "a\x1bb", "a\x1fb", "a\x7fb"} {
		require.Empty(t, ColumnNameProblem(name), "%q", name)
	}
	// The #1342 kinds keep their own reason, on both rules.
	require.Equal(t, ColumnNameNotUTF8, ColumnNameProblem("\xb0\x00"))
	require.Equal(t, ColumnNameTimeAlike, storedColumnNameProblem("Time"))
}

func TestLPWriteDropsNULNames(t *testing.T) {
	body := []byte("cpu,host=a v=1 1\n" +
		"cpu,host=a,t\x00g=x v=2 2\n" + // NUL tag key
		"cpu,host=a f\x00x=3 3\n" + // NUL field key
		"cpu,host=a time\x00x=4 4\n" + // reads back as a second "time"
		"cpu,host=a,host\x00x=z v=5 5\n" + // reads back as a second "host"
		"cpu,host=b v=6 6\n")
	batches, rows, drops, err := NewLineProtocolParser().ParseLPWrite(body, "ns")
	require.NoError(t, err)
	require.Equal(t, 2, rows["cpu"], "the two clean points are written")
	got := lpDropReasons(drops)
	for _, col := range []string{"t\x00g", "f\x00x", "time\x00x", "host\x00x"} {
		// LPDropNUL, not LPDropName: the not-UTF-8 text would mislabel it.
		require.Equal(t, 1, got[col+"|"+LPDropNUL], "drops = %v", got)
	}
	for c := range batches["cpu"].Data {
		require.NotContains(t, c, "\x00")
	}
}

func TestFilterRecordNamesRefusesNUL(t *testing.T) {
	good := &models.Record{Measurement: "m", Fields: map[string]interface{}{"v": 1.0}}
	nulField := &models.Record{Measurement: "m", Fields: map[string]interface{}{"a\x00b": 1.0}}
	nulTag := &models.Record{Measurement: "m", Tags: map[string]string{"t\x00g": "x"}, Fields: map[string]interface{}{"v": 1.0}}
	nulColumnar := &models.ColumnarRecord{Measurement: "m", Columns: map[string][]interface{}{"time": {int64(1)}, "a\x00b": {1.0}}}
	tab := &models.Record{Measurement: "m", Fields: map[string]interface{}{"a\tb": 1.0}}
	kept, drops, removed := FilterRecordNames([]interface{}{good, nulField, nulTag, nulColumnar, tab}, nil)
	list := kept.([]interface{})
	require.Equal(t, 3, removed)
	require.Equal(t, []interface{}{good, tab}, list)
	got := lpDropReasons(drops)
	require.Equal(t, 2, got["a\x00b|"+ColumnNameNUL], "drops = %v", got)
	require.Equal(t, 1, got["t\x00g|"+ColumnNameNUL], "drops = %v", got)
}

// MQTT keeps the reading and drops only the NUL-named key.
func TestStripRecordNamesDropsNULKey(t *testing.T) {
	rec := &models.Record{Measurement: "sensor", Fields: map[string]interface{}{"temp\x00\x00": 21.5, "hum": 40.0}}
	drops := StripRecordNames([]interface{}{rec}, nil)
	require.NotContains(t, rec.Fields, "temp\x00\x00")
	require.Contains(t, rec.Fields, "hum")
	require.Len(t, drops, 1)
	require.Equal(t, ColumnNameNUL, drops[0].Reason)
}

// The backstop is wide for a live write: a path that skipped the filter
// fails rather than storing the column.
func TestBufferBackstopRefusesNULOnLiveWrites(t *testing.T) {
	r := newFlushRig(t, nil)
	err := r.buf.WriteColumnarRecord(context.Background(), "d", &models.ColumnarRecord{Measurement: "m", Columnar: true,
		Columns: map[string][]interface{}{"time": {int64(1760000000000000)}, "a\x00b": {1.0}}})
	require.True(t, errors.Is(err, ErrUnstorableColumnName), "err = %v", err)
	err = r.buf.WriteColumnarDirect(context.Background(), "d", "m", map[string][]interface{}{
		"time": {int64(1760000000000000)}, "a\x00b": {1.0}})
	require.True(t, errors.Is(err, ErrUnstorableColumnName), "err = %v", err)
	// WriteColumnarDirectNoWAL skips the WAL but is a live write: skipping
	// the WAL is not what makes a write a replay.
	err = r.buf.WriteColumnarDirectNoWAL(context.Background(), "d", "m", map[string][]interface{}{
		"time": {int64(1760000000000000)}, "a\x00b": {1.0}})
	require.True(t, errors.Is(err, ErrUnstorableColumnName), "err = %v", err)
	batch := &TypedColumnBatch{Data: map[string]interface{}{"time": []int64{1760000000000000}, "a\x00b": []float64{1}}}
	err = r.buf.WriteTypedColumnarDirect(context.Background(), "d", "m", batch, 1)
	require.True(t, errors.Is(err, ErrUnstorableColumnName), "err = %v", err)
}

// A WAL entry an older binary acknowledged with a NUL-named column is
// replayed with it: queries still return it, and every replica, on any
// version, writes the same file. #1342's kinds are still dropped.
func TestWALReplayKeepsNULColumn(t *testing.T) {
	r := newFlushRig(t, nil)
	ts := int64(1760000000000000)
	require.NoError(t, r.buf.WriteColumnarDirectReplay(context.Background(), "d", "m", map[string][]interface{}{
		"time": {ts, ts + 1}, "v": {1.0, 2.0}, "a\x00b": {3.0, 4.0}, "Time": {5.0, 6.0},
	}, ""))
	files := r.files(t)
	require.Len(t, files, 1)
	require.Contains(t, files[0].types, "a\x00b")
	require.Len(t, files[0].cols["a\x00b"], 2)
	require.NotContains(t, files[0].types, "Time")
}

func TestClaimedReplayKeepsNULColumn(t *testing.T) {
	reg := &coverageRegistrar{}
	b, _ := newCoverageBuffer(t, 1000, reg)
	entry := columnarEntry("db", "cpu", []int64{usAt(rcH1, 1)}, []interface{}{1.0})
	entry.ColumnarData.Columns["a\x00b"] = []interface{}{2.0}
	subs, out := b.claimedRecordSubs(0, ClaimedRecord{CSeq: 1, Chunks: 1, Entry: entry, Keep: keepAll},
		ClaimedReplay{Database: "db", Measurement: "cpu", Instance: 1, Epoch: 1})
	require.Empty(t, out)
	require.NotEmpty(t, subs)
	for _, s := range subs {
		require.Contains(t, s.batch.Data, "a\x00b")
	}
}

func TestQuoteColumnNameEscapesControlBytes(t *testing.T) {
	require.Equal(t, `"a\x00b"`, QuoteColumnName("a\x00b"))
	require.Equal(t, `"a\x1b[31mb"`, QuoteColumnName("a\x1b[31mb"))
	require.Equal(t, `"a\x7fb"`, QuoteColumnName("a\x7fb"))
	require.Equal(t, "temp°C", QuoteColumnName("temp°C"))
}
