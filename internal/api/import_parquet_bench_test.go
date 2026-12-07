package api

// Parquet import benchmark: a 1M-row file with the column types imports took
// before #2013 (TIMESTAMP time, VARCHAR, DOUBLE, BIGINT, DECIMAL, TIMESTAMP
// value), whole requests through /api/v1/import/parquet into a real buffer.
// "legacy" has no decimal config (DECIMAL stored as DOUBLE, as before);
// "decimal_columns" declares the DECIMAL column (stored at its spec, #2013).

import (
	"bytes"
	"database/sql"
	"fmt"
	"mime/multipart"
	"os"
	"path/filepath"
	"testing"

	"github.com/basekick-labs/arc/internal/config"
	"github.com/basekick-labs/arc/internal/ingest"
	"github.com/basekick-labs/arc/internal/storage"
	"github.com/gofiber/fiber/v2"
	"github.com/rs/zerolog"
	"github.com/valyala/fasthttp"
)

const parquetBenchRows = 1_000_000

func parquetBenchBody(b *testing.B) ([]byte, string) {
	b.Helper()
	db, err := sql.Open("duckdb", "")
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	p := filepath.Join(b.TempDir(), "bench.parquet")
	if _, err := db.Exec(fmt.Sprintf(`COPY (SELECT TIMESTAMP '2026-01-01' + INTERVAL (i) MILLISECOND AS time,
		'server' || (i %% 100)::VARCHAR AS host, (i %% 1000) + 0.5 AS value, i AS k,
		((i %% 100000) / 100.0)::DECIMAL(15,2) AS price, TIMESTAMP '1998-09-02' + INTERVAL (i %% 2500) DAY AS shipdate
		FROM range(%d) t(i)) TO '%s' (FORMAT PARQUET)`, parquetBenchRows, p)); err != nil {
		b.Fatal(err)
	}
	data, err := os.ReadFile(p)
	if err != nil {
		b.Fatal(err)
	}
	var body bytes.Buffer
	w := multipart.NewWriter(&body)
	fw, _ := w.CreateFormFile("file", "data.parquet")
	_, _ = fw.Write(data)
	_ = w.Close()
	return body.Bytes(), w.FormDataContentType()
}

func BenchmarkImportParquet(b *testing.B) {
	body, contentType := parquetBenchBody(b)
	for _, bc := range []struct {
		name    string
		decimal []string
	}{{"legacy", nil}, {"decimal_columns", []string{"bench:price=15,2"}}} {
		b.Run(bc.name, func(b *testing.B) {
			backend, err := storage.NewLocalBackend(filepath.Join(b.TempDir(), "data"), zerolog.Nop())
			if err != nil {
				b.Fatal(err)
			}
			buf := ingest.NewArrowBuffer(&config.IngestConfig{
				MaxBufferSize: 50000, MaxBufferAgeMS: 5000, Compression: "snappy",
				FlushWorkers: 4, FlushQueueSize: 64, ShardCount: 32, DataPageVersion: "2.0",
				DecimalColumns: bc.decimal,
			}, backend, zerolog.Nop())
			defer buf.Close()
			app := fiber.New(appConfig(DefaultServerConfig(), zerolog.Nop()))
			h := NewImportHandler(zerolog.Nop())
			h.SetArrowBuffer(buf)
			h.RegisterRoutes(app)
			handler := app.Handler()
			b.SetBytes(int64(len(body)))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				var ctx fasthttp.RequestCtx
				ctx.Init(&fasthttp.Request{}, nil, nil)
				ctx.Request.Header.SetMethod("POST")
				ctx.Request.SetRequestURI("/api/v1/import/parquet?measurement=bench")
				ctx.Request.Header.SetContentType(contentType)
				ctx.Request.Header.Set("x-arc-database", "production")
				ctx.Request.SetBody(body)
				handler(&ctx)
				if sc := ctx.Response.StatusCode(); sc != fasthttp.StatusOK {
					b.Fatalf("status %d: %s", sc, ctx.Response.Body())
				}
			}
			b.ReportMetric(float64(b.N)*parquetBenchRows/b.Elapsed().Seconds(), "rows/s")
		})
	}
}
