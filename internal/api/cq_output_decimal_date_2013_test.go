package api

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/basekick-labs/arc/internal/config"
	"github.com/basekick-labs/arc/internal/ingest"
	"github.com/basekick-labs/arc/internal/storage"
	_ "github.com/duckdb/duckdb-go/v2"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

// A continuous query aggregating a DECIMAL column (one ingest.decimal_columns
// declares, or an imported one) or a DATE/TIMESTAMP column writes its result
// (#2013). duckdb-go scans those as duckdb.Decimal and time.Time, which the
// write pipeline has no column type for: the run failed with "unsupported
// column type for 's': duckdb.Decimal" / "time.Time". The decimal is written
// as the correctly rounded float64, the date or timestamp as epoch µs.
// Through scanCQRecords and the columnar write executeAggregation makes.
func TestCQOutputDecimalAndDateAreStorable2013(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	require.NoError(t, err)
	defer db.Close()
	rows, err := db.Query(`SELECT TIMESTAMPTZ '2026-01-02 00:00:00+00' AS time,
		22225.35::DECIMAL(38,2) AS s, DATE '1998-09-02' AS d,
		TIMESTAMP '1998-09-02 10:00:00' AS ts, NULL::DECIMAL(15,2) AS n`)
	require.NoError(t, err)
	defer rows.Close()
	records, err := scanCQRecords(rows)
	require.NoError(t, err)
	require.Len(t, records, 1)
	rec := records[0]
	require.Equal(t, 22225.35, rec["s"]) // not 22225.350000000002 (#2014)
	require.Equal(t, time.Date(1998, 9, 2, 0, 0, 0, 0, time.UTC).UnixMicro(), rec["d"])
	require.Equal(t, time.Date(1998, 9, 2, 10, 0, 0, 0, time.UTC).UnixMicro(), rec["ts"])
	require.Equal(t, time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC).UnixMicro(), rec["time"])
	require.Nil(t, rec["n"])

	backend, err := storage.NewLocalBackend(t.TempDir(), zerolog.Nop())
	require.NoError(t, err)
	buf := ingest.NewArrowBuffer(&config.IngestConfig{
		MaxBufferSize: 1000, MaxBufferAgeMS: 600000, Compression: "snappy",
		FlushWorkers: 1, FlushQueueSize: 4, ShardCount: 1, DataPageVersion: "2.0",
	}, backend, zerolog.Nop())
	defer buf.Close()
	cols := map[string][]interface{}{}
	for k, v := range rec {
		cols[k] = []interface{}{v}
	}
	require.NoError(t, buf.WriteColumnarDirect(context.Background(), "d", "cqout", cols))
	require.NoError(t, buf.FlushAllAndWait(context.Background()))
}
