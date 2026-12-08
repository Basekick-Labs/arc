package api

// #2030: line protocol and TLE bodies decode to at most server.max_payload_size
// (and at most 100MB), answered 413 past it; imports follow
// ingest.max_import_size, and a gzipped TLE import max_payload_size too.

import (
	"bytes"
	"compress/gzip"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/basekick-labs/arc/internal/config"
	"github.com/gofiber/fiber/v2"
	"github.com/klauspost/compress/zstd"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

func gzipBytes(t *testing.T, b []byte) []byte {
	t.Helper()
	var out bytes.Buffer
	w := gzip.NewWriter(&out)
	_, err := w.Write(b)
	require.NoError(t, err)
	require.NoError(t, w.Close())
	return out.Bytes()
}

func zstdBytes(t *testing.T, b []byte, opts ...zstd.EOption) []byte {
	t.Helper()
	var out bytes.Buffer
	w, err := zstd.NewWriter(&out, opts...)
	require.NoError(t, err)
	_, err = w.Write(b)
	require.NoError(t, err)
	require.NoError(t, w.Close())
	return out.Bytes()
}

func lpLines(n int) []byte {
	var b strings.Builder
	for i := 0; i < n; i++ {
		b.WriteString("cpu,host=h v=1i 1700000000000000000\n")
	}
	return []byte(b.String())
}

func TestBodyDecodeCap2030(t *testing.T) {
	require.Equal(t, decodeDefaultMaxSize, bodyDecodeCap(0, decodeDefaultMaxSize), "unset: the ceiling")
	require.Equal(t, 8<<20, bodyDecodeCap(8<<20, decodeDefaultMaxSize))
	require.Equal(t, decodeDefaultMaxSize, bodyDecodeCap(1<<30, decodeDefaultMaxSize), "the 1GB default does not raise it")
}

type capRoute struct {
	name string
	path string
	app  func(maxPayload int64) *fiber.App
	body func(n int) []byte // about n bytes decoded
}

func capRoutes(t *testing.T) []capRoute {
	return []capRoute{
		{"line protocol", "/api/v1/write/line-protocol", func(maxPayload int64) *fiber.App {
			app := fiber.New(fiber.Config{DisableStartupMessage: true})
			h := NewLineProtocolHandler(admissionBuffer(t, 0), zerolog.Nop())
			h.SetMaxPayloadSize(maxPayload)
			h.RegisterRoutes(app)
			return app
		}, func(n int) []byte { return lpLines(n / 36) }},
		{"tle", "/api/v1/write/tle", func(maxPayload int64) *fiber.App {
			app := fiber.New(fiber.Config{DisableStartupMessage: true})
			h := NewTLEHandler(admissionBuffer(t, 0), zerolog.Nop())
			h.SetMaxPayloadSize(maxPayload)
			h.RegisterRoutes(app)
			return app
		}, func(n int) []byte { return []byte(strings.Repeat(testTLE, max(n/len(testTLE), 1))) }},
	}
}

func postBody(t *testing.T, app *fiber.App, path string, body []byte) (int, string) {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body))
	req.Header.Set("x-arc-database", "d")
	resp, err := app.Test(req, -1)
	require.NoError(t, err)
	out, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(out)
}

func TestLiveWriteDecodeCap2030(t *testing.T) {
	const capBytes = 64 << 10
	for _, rt := range capRoutes(t) {
		t.Run(rt.name, func(t *testing.T) {
			app := rt.app(capBytes)
			big, small := rt.body(4*capBytes), rt.body(capBytes/4)
			for name, body := range map[string][]byte{
				"gzip": gzipBytes(t, big), "zstd": zstdBytes(t, big), "uncompressed": big,
			} {
				status, out := postBody(t, app, rt.path, body)
				require.Equal(t, fiber.StatusRequestEntityTooLarge, status, "%s: %s", name, out)
				require.Contains(t, out, "max_payload_size")
			}
			for name, body := range map[string][]byte{
				"gzip": gzipBytes(t, small), "zstd": zstdBytes(t, small), "uncompressed": small,
			} {
				status, out := postBody(t, app, rt.path, body)
				require.Less(t, status, 300, "%s: %s", name, out)
			}
			// A corrupt body stays 400.
			corrupt := append([]byte{0x1f, 0x8b}, bytes.Repeat([]byte{0xAA}, 64)...)
			status, out := postBody(t, app, rt.path, corrupt)
			require.Equal(t, fiber.StatusBadRequest, status, out)

			// Unset (tests, and before #2030 always): 100MB, so the large body goes through.
			status, out = postBody(t, rt.app(0), rt.path, gzipBytes(t, big))
			require.Less(t, status, 300, out)
		})
	}
}

// Below 32MB the zstd decoder refuses a frame whose declared window is over
// the cap before decoding it, whatever the body's size: 413, as MessagePack.
func TestLiveWriteZstdWindowOverCap2030(t *testing.T) {
	app := capRoutes(t)[0].app(1 << 20)
	// One raw block holding a 10-byte line, in a frame declaring a 2MB window.
	line := []byte("cpu v=1 1\n")
	body := append([]byte{0x28, 0xb5, 0x2f, 0xfd, 0x00, 11 << 3, byte(len(line)<<3 | 1), 0x00, 0x00}, line...)
	require.Equal(t, uint64(2<<20), zstdFirstFrameWindow(body))
	status, out := postBody(t, app, "/api/v1/write/line-protocol", body)
	require.Equal(t, fiber.StatusRequestEntityTooLarge, status, out)
	require.Contains(t, out, "window")
}

func capImportApp(t *testing.T, maxPayload int64) *fiber.App {
	app := fiber.New(fiber.Config{DisableStartupMessage: true, BodyLimit: 64 << 20})
	h := NewImportHandler(zerolog.Nop())
	h.SetArrowBuffer(admissionBuffer(t, 0))
	h.SetMaxPayloadSize(maxPayload)
	h.RegisterRoutes(app)
	return app
}

func postImport(t *testing.T, app *fiber.App, path, name string, content []byte) (int, string) {
	t.Helper()
	body, ct := multipartFile(name, string(content))
	req := httptest.NewRequest(http.MethodPost, path, body)
	req.Header.Set("Content-Type", ct)
	req.Header.Set("x-arc-database", "d")
	resp, err := app.Test(req, -1)
	require.NoError(t, err)
	out, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(out)
}

// A gzipped TLE import is parsed whole: it decodes to at most
// server.max_payload_size, answered 413 past it (before #2030: 400, at 500MB).
func TestTLEImportDecodeCap2030(t *testing.T) {
	tle := []byte(strings.Repeat(testTLE, 2000)) // ~330KB
	status, out := postImport(t, capImportApp(t, 64<<10), "/api/v1/import/tle?db=d", "data.tle.gz", gzipBytes(t, tle))
	require.Equal(t, fiber.StatusRequestEntityTooLarge, status, out)
	require.Contains(t, out, "max_payload_size")
	require.Contains(t, out, "decompresses past")
	status, out = postImport(t, capImportApp(t, 1<<20), "/api/v1/import/tle?db=d", "data.tle.gz", gzipBytes(t, tle))
	require.Less(t, status, 300, out)
}

// The #2031 admission estimate is capped at the decode cap: a zstd frame
// stating more than max_payload_size is charged at most it.
func TestAdmissionEstimateFollowsDecodeCap2030(t *testing.T) {
	b := newWriteBudget(1<<30, 0)
	writeBudgetCurrent.Store(b)
	t.Cleanup(func() { writeBudgetCurrent.Store(nil) })
	var held int64
	writeAdmittedHook = func() { held = b.usedNow() }
	t.Cleanup(func() { writeAdmittedHook = nil })
	enc, err := zstd.NewWriter(nil)
	require.NoError(t, err)
	body := enc.EncodeAll(lpLines((4<<20)/36), nil) // states ~4MB
	require.NoError(t, enc.Close())
	status, out := postBody(t, capRoutes(t)[0].app(1<<20), "/api/v1/write/line-protocol", body)
	require.Equal(t, fiber.StatusRequestEntityTooLarge, status, out)
	require.Equal(t, int64(1<<20), held)
}

// ingest.max_import_size bounds every import, the forward bound with it.
func TestImportSizeConfigurable2030(t *testing.T) {
	t.Cleanup(func() { ConfigureImportSize(0) })
	require.Equal(t, defaultMaxImportSize, maxImportSize())
	require.Equal(t, defaultMaxImportSize+1<<20, maxForwardedImportBody())

	ConfigureImportSize(1 << 20)
	require.Equal(t, 1<<20, maxImportSize())
	require.Equal(t, 2<<20, maxForwardedImportBody())

	lp := lpLines((2 << 20) / 36)
	for name, body := range map[string][]byte{"plain": lp, "gzip": gzipBytes(t, lp)} {
		status, out := postImport(t, capImportApp(t, 0), "/api/v1/import/lp?db=d", "data.lp", body)
		require.Equal(t, fiber.StatusRequestEntityTooLarge, status, "%s: %s", name, out)
		require.Contains(t, out, "1MB", name)
	}
	tle := []byte(strings.Repeat(testTLE, 13000)) // ~2MB
	status, out := postImport(t, capImportApp(t, 0), "/api/v1/import/tle?db=d", "data.tle.gz", gzipBytes(t, tle))
	require.Equal(t, fiber.StatusRequestEntityTooLarge, status, out)

	ConfigureImportSize(0)
	status, out = postImport(t, capImportApp(t, 0), "/api/v1/import/lp?db=d", "data.lp", gzipBytes(t, lp))
	require.Less(t, status, 300, out)
}

func TestMaxImportSizeConfigKey2030(t *testing.T) {
	cfg, err := config.Load()
	require.NoError(t, err)
	require.Equal(t, int64(500<<20), cfg.Ingest.MaxImportSize)
	t.Setenv("ARC_INGEST_MAX_IMPORT_SIZE", "2GB")
	cfg, err = config.Load()
	require.NoError(t, err)
	require.Equal(t, int64(2<<30), cfg.Ingest.MaxImportSize)
	for _, bad := range []string{"512KB", "0", "lots", "65GB"} {
		t.Setenv("ARC_INGEST_MAX_IMPORT_SIZE", bad)
		_, err = config.Load()
		require.ErrorContains(t, err, "ingest.max_import_size", bad)
	}
}
