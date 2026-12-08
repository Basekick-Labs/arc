package api

// #2031: ingest.max_write_bytes_in_flight bounds the decoded body bytes of
// live HTTP writes being decoded, parsed and buffered at once.

import (
	"bytes"
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/basekick-labs/arc/internal/config"
	"github.com/basekick-labs/arc/internal/ingest"
	"github.com/basekick-labs/arc/internal/metrics"
	"github.com/basekick-labs/arc/internal/storage"
	"github.com/gofiber/fiber/v2"
	"github.com/klauspost/compress/snappy"
	"github.com/klauspost/compress/zstd"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

func (b *writeBudget) usedNow() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.used
}

func (b *writeBudget) queuedNow() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.queue.Len()
}

func snap(key string) int64 { return metrics.Get().Snapshot()[key].(int64) }

func TestWriteBudgetAdmitsUntilFull2031(t *testing.T) {
	b := newWriteBudget(100, 0)
	a, err := b.acquire(context.Background(), 60)
	require.NoError(t, err)
	c, err := b.acquire(context.Background(), 40)
	require.NoError(t, err)
	before := snap("ingest_write_admission_rejections")
	_, err = b.acquire(context.Background(), 1)
	require.ErrorIs(t, err, ingest.ErrWriteBytesInFlight, "wait 0 refuses at once when full")
	require.Equal(t, before+1, snap("ingest_write_admission_rejections"))
	a.release()
	a.release() // idempotent
	require.Equal(t, int64(40), b.usedNow())
	c.release()
	require.Zero(t, b.usedNow())
}

// A body larger than the whole budget is admitted alone, never refused for
// good or left waiting forever.
func TestWriteBudgetOversizedAdmittedAlone2031(t *testing.T) {
	b := newWriteBudget(100, 2*time.Second)
	small, err := b.acquire(context.Background(), 10)
	require.NoError(t, err)
	got := make(chan error, 1)
	go func() {
		big, err := b.acquire(context.Background(), 10_000)
		if err == nil {
			err = big.settle(context.Background(), 10_000) // decoded: over the capacity, alone
			if b.usedNow() != 10_000 {
				err = fmt.Errorf("used %d after settle, want 10000", b.usedNow())
			}
			big.release()
		}
		got <- err
	}()
	require.Eventually(t, func() bool { return b.queuedNow() == 1 }, time.Second, time.Millisecond)
	small.release()
	require.NoError(t, <-got)
	require.Zero(t, b.usedNow())
}

// First come first served: a small write does not pass a queued large one,
// and the large one's turn comes when room frees.
func TestWriteBudgetFIFO2031(t *testing.T) {
	b := newWriteBudget(100, 5*time.Second)
	hold, err := b.acquire(context.Background(), 50)
	require.NoError(t, err)
	order := make(chan string, 2)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		t2, err := b.acquire(context.Background(), 80)
		if err == nil {
			order <- "large"
			t2.release()
		}
	}()
	require.Eventually(t, func() bool { return b.queuedNow() == 1 }, time.Second, time.Millisecond)
	wg.Add(1)
	go func() {
		defer wg.Done()
		t3, err := b.acquire(context.Background(), 10) // would fit now, but queues behind
		if err == nil {
			order <- "small"
			t3.release()
		}
	}()
	require.Eventually(t, func() bool { return b.queuedNow() == 2 }, time.Second, time.Millisecond)
	// 50 bytes are free and the small write would fit, yet it queued behind
	// the large one.
	require.Equal(t, int64(50), b.usedNow())
	hold.release() // both fit now: admitted together
	wg.Wait()
	require.Len(t, order, 2)
	require.Zero(t, b.usedNow())
}

// A waiter that times out leaves the queue, and the one behind it is
// admitted if it fits.
func TestWriteBudgetTimeoutLeavesQueue2031(t *testing.T) {
	b := newWriteBudget(100, 50*time.Millisecond)
	hold, err := b.acquire(context.Background(), 90)
	require.NoError(t, err)
	waitsBefore := snap("ingest_write_admission_waits")
	_, err = b.acquire(context.Background(), 50)
	require.ErrorIs(t, err, ingest.ErrWriteBytesInFlight)
	require.Equal(t, waitsBefore+1, snap("ingest_write_admission_waits"))
	require.Zero(t, b.queuedNow())

	// A large head that gives up unblocks a small one behind it.
	b.wait = 5 * time.Second
	ctx, cancel := context.WithCancel(context.Background())
	headDone := make(chan error, 1)
	go func() { _, err := b.acquire(ctx, 50); headDone <- err }()
	require.Eventually(t, func() bool { return b.queuedNow() == 1 }, time.Second, time.Millisecond)
	smallDone := make(chan error, 1)
	go func() {
		t2, err := b.acquire(context.Background(), 10)
		if err == nil {
			t2.release()
		}
		smallDone <- err
	}()
	require.Eventually(t, func() bool { return b.queuedNow() == 2 }, time.Second, time.Millisecond)
	cancel()
	require.ErrorIs(t, <-headDone, ingest.ErrWriteBytesInFlight)
	require.NoError(t, <-smallDone)
	hold.release()
	require.Zero(t, b.usedNow())
}

// settle: up past the capacity alone is allowed and holds back the next
// write; down frees room at once for a queued one.
func TestWriteBudgetSettleAlone2031(t *testing.T) {
	b := newWriteBudget(100, 2*time.Second)
	a, err := b.acquire(context.Background(), 10)
	require.NoError(t, err)
	require.NoError(t, a.settle(context.Background(), 150))
	require.Equal(t, int64(150), b.usedNow())
	done := make(chan error, 1)
	go func() {
		t2, err := b.acquire(context.Background(), 20)
		if err == nil {
			t2.release()
		}
		done <- err
	}()
	require.Eventually(t, func() bool { return b.queuedNow() == 1 }, time.Second, time.Millisecond)
	require.NoError(t, a.settle(context.Background(), 30)) // its body decoded smaller than its header said
	require.NoError(t, <-done)
	a.release()
	require.NoError(t, a.settle(context.Background(), 500)) // after release: nothing
	require.Zero(t, b.usedNow())
	var none *writeTicket
	require.NoError(t, none.settle(context.Background(), 10))
	none.release()
}

// A body whose header understated its size, settled while others hold
// room, gives its room back and queues for the whole size: refused when
// it cannot get it, admitted (after the others) when it can.
func TestWriteBudgetSettleRequeues2031(t *testing.T) {
	b := newWriteBudget(100, 0)
	other, err := b.acquire(context.Background(), 50)
	require.NoError(t, err)
	a, err := b.acquire(context.Background(), 5)
	require.NoError(t, err)
	require.NoError(t, a.settle(context.Background(), 40), "fits: taken at once")
	require.Equal(t, int64(90), b.usedNow())
	require.ErrorIs(t, a.settle(context.Background(), 80), ingest.ErrWriteBytesInFlight)
	require.Equal(t, int64(50), b.usedNow(), "a refused settle holds nothing")
	a.release()
	require.Equal(t, int64(50), b.usedNow())

	b.wait = 2 * time.Second
	c, err := b.acquire(context.Background(), 5)
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() { done <- c.settle(context.Background(), 80) }()
	require.Eventually(t, func() bool { return b.queuedNow() == 1 }, time.Second, time.Millisecond)
	require.Equal(t, int64(50), b.usedNow(), "it waits without holding room")
	other.release()
	require.NoError(t, <-done)
	require.Equal(t, int64(80), b.usedNow())
	c.release()
	require.Zero(t, b.usedNow())
}

func TestEstimateDecodedSize2031(t *testing.T) {
	plain := bytes.Repeat([]byte("cpu,host=a v=1 1\n"), 4096)
	var gz bytes.Buffer
	w := gzip.NewWriter(&gz)
	_, _ = w.Write(plain)
	require.NoError(t, w.Close())
	enc, err := zstd.NewWriter(nil)
	require.NoError(t, err)
	zs := enc.EncodeAll(plain, nil) // carries the frame content size
	require.NoError(t, enc.Close())
	n := int64(len(plain))
	require.Equal(t, n, estimateDecodedSize(plain, 0, false))
	require.Equal(t, n, estimateDecodedSize(gz.Bytes(), 0, false))
	require.Equal(t, n, estimateDecodedSize(zs, 0, false))
	garbled := []byte{0x28, 0xB5, 0x2F, 0xFD, 0xFF, 0xFF, 0xFF, 0xFF}
	require.Equal(t, int64(len(garbled)), estimateDecodedSize(garbled, 0, false), "no readable content size: the raw length")
	require.Equal(t, n, estimateDecodedSize(snappy.Encode(nil, plain), 0, true))
	// A snappy block declaring far more than it could hold is not charged it.
	bomb := snappy.Encode(nil, []byte("x"))
	bomb[0] = 0xff
	bomb = append([]byte{bomb[0], 0xff, 0xff, 0x7f}, bomb[1:]...)
	require.LessOrEqual(t, estimateDecodedSize(bomb, 0, true), int64(maxSnappyRatio*len(bomb)+1024))
	require.Equal(t, int64(1000), estimateDecodedSize(gz.Bytes(), 1000, false), "clamped to the decoder's cap")
	require.Equal(t, int64(len(plain)), estimateDecodedSize(plain, 10, false), "never below the raw length")
	// A gzip trailer that understates: the raw length.
	lying := append([]byte(nil), gz.Bytes()...)
	copy(lying[len(lying)-4:], []byte{1, 0, 0, 0})
	require.Equal(t, int64(len(lying)), estimateDecodedSize(lying, 0, false))
	// One that overstates past deflate's ratio is charged at most that ratio.
	copy(lying[len(lying)-4:], []byte{0xff, 0xff, 0xff, 0xff})
	require.Equal(t, int64(maxGzipRatio*len(lying)), estimateDecodedSize(lying, 0, false))
}

func TestConfigureWriteAdmission2031(t *testing.T) {
	t.Cleanup(func() { writeBudgetCurrent.Store(nil) })
	require.Zero(t, ConfigureWriteAdmission(0, false, time.Second, 1<<30))
	require.Nil(t, writeBudgetCurrent.Load())
	require.Equal(t, int64(64<<20), ConfigureWriteAdmission(64<<20, false, time.Second, 0))
	require.Equal(t, int64(32<<20), ConfigureWriteAdmission(0, true, time.Second, 1<<30), "auto: a 32nd of the memory limit")
	require.Equal(t, int64(minWriteBudget), ConfigureWriteAdmission(0, true, time.Second, 4<<20), "auto: at least 1MB")
	require.Zero(t, ConfigureWriteAdmission(0, true, time.Second, 0), "auto with no memory limit: off")
	require.Nil(t, writeBudgetCurrent.Load())
}

func TestWriteAdmissionConfigKeys2031(t *testing.T) {
	cfg, err := config.Load()
	require.NoError(t, err)
	require.Zero(t, cfg.Ingest.MaxWriteBytesInFlight)
	require.False(t, cfg.Ingest.MaxWriteBytesInFlightAuto)
	require.Equal(t, config.DefaultWriteAdmissionWaitMS, cfg.Ingest.WriteAdmissionWaitMS)

	t.Setenv("ARC_INGEST_MAX_WRITE_BYTES_IN_FLIGHT", "48MB")
	t.Setenv("ARC_INGEST_WRITE_ADMISSION_WAIT_MS", "0")
	cfg, err = config.Load()
	require.NoError(t, err)
	require.Equal(t, int64(48<<20), cfg.Ingest.MaxWriteBytesInFlight)
	require.Zero(t, cfg.Ingest.WriteAdmissionWaitMS)

	t.Setenv("ARC_INGEST_MAX_WRITE_BYTES_IN_FLIGHT", "auto")
	cfg, err = config.Load()
	require.NoError(t, err)
	require.True(t, cfg.Ingest.MaxWriteBytesInFlightAuto)

	// On a cluster the wait must stay inside the forwarder's timeout.
	t.Setenv("ARC_CLUSTER_ENABLED", "true")
	t.Setenv("ARC_CLUSTER_WRITE_FORWARD_TIMEOUT_MS", "5000")
	t.Setenv("ARC_INGEST_WRITE_ADMISSION_WAIT_MS", "5000")
	_, err = config.Load()
	require.ErrorContains(t, err, "cluster.write_forward_timeout_ms")
	noWaitErr := func(err error) {
		if err != nil {
			require.NotContains(t, err.Error(), "write_admission_wait_ms")
		}
	}
	t.Setenv("ARC_INGEST_WRITE_ADMISSION_WAIT_MS", "4999") // just below: accepted
	_, err = config.Load()
	noWaitErr(err)
	t.Setenv("ARC_CLUSTER_WRITE_FORWARD_TIMEOUT_MS", "0") // 0: the router uses 60 s
	t.Setenv("ARC_INGEST_WRITE_ADMISSION_WAIT_MS", "10000")
	_, err = config.Load()
	noWaitErr(err)
	t.Setenv("ARC_CLUSTER_WRITE_FORWARD_TIMEOUT_MS", "5000")
	t.Setenv("ARC_INGEST_WRITE_ADMISSION_WAIT_MS", "5000")
	t.Setenv("ARC_INGEST_MAX_WRITE_BYTES_IN_FLIGHT", "0") // limit off: the wait is unused
	_, err = config.Load()
	noWaitErr(err)
	t.Setenv("ARC_CLUSTER_ENABLED", "false")
	t.Setenv("ARC_INGEST_WRITE_ADMISSION_WAIT_MS", "1000")

	for _, bad := range []struct{ key, val, want string }{
		{"ARC_INGEST_MAX_WRITE_BYTES_IN_FLIGHT", "512KB", "ingest.max_write_bytes_in_flight"},
		{"ARC_INGEST_MAX_WRITE_BYTES_IN_FLIGHT", "lots", "ingest.max_write_bytes_in_flight"},
		{"ARC_INGEST_WRITE_ADMISSION_WAIT_MS", "-1", "ingest.write_admission_wait_ms"},
		{"ARC_INGEST_WRITE_ADMISSION_WAIT_MS", "10001", "ingest.write_admission_wait_ms"},
	} {
		t.Run(bad.key+"="+bad.val, func(t *testing.T) {
			t.Setenv("ARC_INGEST_MAX_WRITE_BYTES_IN_FLIGHT", "0")
			t.Setenv("ARC_INGEST_WRITE_ADMISSION_WAIT_MS", "1000")
			t.Setenv(bad.key, bad.val)
			_, err := config.Load()
			require.ErrorContains(t, err, bad.want)
		})
	}
}

type admissionRoute struct {
	name     string
	register func(app *fiber.App, buf *ingest.ArrowBuffer)
	body     func(t *testing.T) []byte
	path     string
	hdr      map[string]string
	snappy   bool
}

func admissionRoutes() []admissionRoute {
	lp := func(t *testing.T) []byte { return lpCPU(time.Now()) }
	return []admissionRoute{
		{name: "line protocol", path: "/api/v1/write/line-protocol", body: lp,
			register: func(app *fiber.App, buf *ingest.ArrowBuffer) {
				NewLineProtocolHandler(buf, zerolog.Nop()).RegisterRoutes(app)
			}},
		{name: "influx v1", path: "/write?db=d", body: lp,
			register: func(app *fiber.App, buf *ingest.ArrowBuffer) {
				NewLineProtocolHandler(buf, zerolog.Nop()).RegisterRoutes(app)
			}},
		{name: "msgpack", path: "/api/v1/write/msgpack", hdr: map[string]string{"Content-Type": "application/msgpack"},
			body: func(t *testing.T) []byte { return mpCPU(t, time.Now()) },
			register: func(app *fiber.App, buf *ingest.ArrowBuffer) {
				NewMsgPackHandler(zerolog.Nop(), buf, 10<<20).RegisterRoutes(app)
			}},
		{name: "tle", path: "/api/v1/write/tle", body: func(t *testing.T) []byte { return []byte(testTLE) },
			register: func(app *fiber.App, buf *ingest.ArrowBuffer) {
				NewTLEHandler(buf, zerolog.Nop()).RegisterRoutes(app)
			}},
		{name: "prometheus", path: prometheusRemoteWritePath, hdr: remoteWriteTestHeaders(), snappy: true,
			body: func(t *testing.T) []byte {
				return remoteWriteTestBody(remoteWriteTestRequest(remoteWriteTestSeries(
					[]remoteWriteTestLabel{{"__name__", "up"}, {"job", "a"}},
					[]remoteWriteTestSample{{1, time.Now().UnixMilli()}}, false, false)))
			},
			register: func(app *fiber.App, buf *ingest.ArrowBuffer) {
				NewLineProtocolHandler(buf, zerolog.Nop()).RegisterRoutes(app)
			}},
	}
}

func admissionBuffer(t *testing.T, maxBuffered int64) *ingest.ArrowBuffer {
	t.Helper()
	backend, err := storage.NewLocalBackend(t.TempDir(), zerolog.Nop())
	require.NoError(t, err)
	buf := ingest.NewArrowBuffer(&config.IngestConfig{
		MaxBufferSize: 1_000_000, MaxBufferAgeMS: 600000, Compression: "snappy",
		FlushWorkers: 1, FlushQueueSize: 4, ShardCount: 1, DataPageVersion: "2.0",
		MaxBufferedBytes: maxBuffered,
	}, backend, zerolog.Nop())
	t.Cleanup(func() { buf.Close() })
	return buf
}

func (r admissionRoute) request(body []byte) *http.Request {
	req := httptest.NewRequest(http.MethodPost, r.path, bytes.NewReader(body))
	req.Header.Set("x-arc-database", "d")
	for k, v := range r.hdr {
		req.Header.Set(k, v)
	}
	return req
}

// Every live write route: a write held inside the window (after admission,
// before its parse) fills the budget, the next is refused with 503
// write_bytes_in_flight and Retry-After 1 before anything is written, and
// once the first finishes the budget is whole again and a write goes through.
func TestWriteAdmissionRoutes2031(t *testing.T) {
	for _, rt := range admissionRoutes() {
		t.Run(rt.name, func(t *testing.T) {
			refusals, _ := captureRefusals(t)
			buf := admissionBuffer(t, 0)
			app := fiber.New(fiber.Config{DisableStartupMessage: true})
			rt.register(app, buf)
			body := rt.body(t)
			capacity := estimateDecodedSize(body, 0, rt.snappy)
			b := newWriteBudget(capacity, 0)
			writeBudgetCurrent.Store(b)
			t.Cleanup(func() { writeBudgetCurrent.Store(nil) })

			var calls atomic.Int32
			entered, hold := make(chan struct{}), make(chan struct{})
			writeAdmittedHook = func() {
				if calls.Add(1) == 1 {
					close(entered)
					<-hold
				}
			}
			t.Cleanup(func() { writeAdmittedHook = nil })

			first := make(chan int, 1)
			go func() {
				resp, err := app.Test(rt.request(body), -1)
				if err != nil {
					first <- -1
					return
				}
				first <- resp.StatusCode
			}()
			<-entered
			require.Equal(t, capacity, b.usedNow())

			rejBefore := snap("ingest_write_admission_rejections")
			buffered := buf.BufferedBytes()
			resp, err := app.Test(rt.request(rt.body(t)), -1)
			require.NoError(t, err)
			out, _ := io.ReadAll(resp.Body)
			require.Equal(t, fiber.StatusServiceUnavailable, resp.StatusCode, string(out))
			require.Equal(t, ingest.RefusalWriteBytesInFlight, resp.Header.Get(IngestRefusedHeader))
			require.Equal(t, "1", resp.Header.Get("Retry-After"))
			require.Empty(t, resp.Header.Get(IngestFencedHeader), "a forwarder would read the fence header as a failover")
			require.Equal(t, buffered, buf.BufferedBytes(), "the refused write was buffered")
			require.Equal(t, rejBefore+1, snap("ingest_write_admission_rejections"))
			require.Contains(t, refusals.String(), `"reason":"write_bytes_in_flight"`)
			require.Contains(t, refusals.String(), "arc_ingest_write_admission_rejections_total")

			close(hold)
			require.Less(t, <-first, 300)
			require.Zero(t, b.usedNow(), "room still held after the write answered")

			resp, err = app.Test(rt.request(rt.body(t)), -1)
			require.NoError(t, err)
			out, _ = io.ReadAll(resp.Body)
			require.Less(t, resp.StatusCode, 300, string(out))
			require.Zero(t, b.usedNow())
		})
	}
}

// Writes answered 400 or refused by the buffer's own checks give their room
// back; a buffer-full refusal comes before the budget and takes none.
func TestWriteAdmissionNoLeak2031(t *testing.T) {
	b := newWriteBudget(1<<20, 0)
	writeBudgetCurrent.Store(b)
	t.Cleanup(func() { writeBudgetCurrent.Store(nil) })
	var admitted atomic.Int32
	writeAdmittedHook = func() { admitted.Add(1) }
	t.Cleanup(func() { writeAdmittedHook = nil })

	for _, rt := range admissionRoutes() {
		t.Run(rt.name+" bad body", func(t *testing.T) {
			buf := admissionBuffer(t, 0)
			app := fiber.New(fiber.Config{DisableStartupMessage: true})
			rt.register(app, buf)
			resp, err := app.Test(rt.request([]byte("\x01not a valid body\x02")), -1)
			require.NoError(t, err)
			require.GreaterOrEqual(t, resp.StatusCode, 400)
			require.Less(t, resp.StatusCode, 500)
			require.Zero(t, b.usedNow())
		})
		t.Run(rt.name+" buffer full", func(t *testing.T) {
			buf := newPrefilledBuffer(t, testMaxBufferedBytes)
			app := fiber.New(fiber.Config{DisableStartupMessage: true})
			rt.register(app, buf)
			before := admitted.Load()
			resp, err := app.Test(rt.request(rt.body(t)), -1)
			require.NoError(t, err)
			require.Equal(t, fiber.StatusServiceUnavailable, resp.StatusCode)
			require.Equal(t, ingest.RefusalBufferFull, resp.Header.Get(IngestRefusedHeader))
			require.Equal(t, before, admitted.Load(), "a write the buffer refuses anyway took room first")
			require.Zero(t, b.usedNow())
		})
	}
}

// With the budget full, a write the buffer refuses anyway gets that refusal,
// not a wait for room: the buffer's checks come first.
func TestWriteAdmissionPrecheckFirst2031(t *testing.T) {
	b := newWriteBudget(1<<20, 0)
	writeBudgetCurrent.Store(b)
	t.Cleanup(func() { writeBudgetCurrent.Store(nil) })
	full, err := b.acquire(context.Background(), 1<<20)
	require.NoError(t, err)
	t.Cleanup(full.release)
	for _, rt := range admissionRoutes() {
		t.Run(rt.name, func(t *testing.T) {
			buf := newPrefilledBuffer(t, testMaxBufferedBytes)
			app := fiber.New(fiber.Config{DisableStartupMessage: true})
			rt.register(app, buf)
			resp, err := app.Test(rt.request(rt.body(t)), -1)
			require.NoError(t, err)
			require.Equal(t, fiber.StatusServiceUnavailable, resp.StatusCode)
			require.Equal(t, ingest.RefusalBufferFull, resp.Header.Get(IngestRefusedHeader))
		})
	}
}

// A streamed zstd body states no decoded size: charged its compressed size
// first, it is settled to the real size before its parse, and refused when
// that does not fit beside what other writes hold.
func TestWriteAdmissionStreamedZstd2031(t *testing.T) {
	plain := []byte(strings.Repeat("cpu,host=h v=1i 1700000000000000000\n", 20000))
	var z bytes.Buffer
	zw, err := zstd.NewWriter(&z)
	require.NoError(t, err)
	_, _ = zw.Write(plain)
	require.NoError(t, zw.Close())
	require.Less(t, estimateDecodedSize(z.Bytes(), 0, false), int64(len(plain)), "this frame must not state its size")

	b := newWriteBudget(int64(len(plain)), 0)
	writeBudgetCurrent.Store(b)
	t.Cleanup(func() { writeBudgetCurrent.Store(nil) })
	buf := admissionBuffer(t, 0)
	app := fiber.New(fiber.Config{DisableStartupMessage: true})
	NewLineProtocolHandler(buf, zerolog.Nop()).RegisterRoutes(app)
	post := func() *http.Response {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/write/line-protocol", bytes.NewReader(z.Bytes()))
		req.Header.Set("x-arc-database", "d")
		resp, err := app.Test(req, -1)
		require.NoError(t, err)
		return resp
	}

	other, err := b.acquire(context.Background(), int64(len(plain))/2)
	require.NoError(t, err)
	resp := post()
	require.Equal(t, fiber.StatusServiceUnavailable, resp.StatusCode)
	require.Equal(t, ingest.RefusalWriteBytesInFlight, resp.Header.Get(IngestRefusedHeader))
	require.Zero(t, buf.BufferedBytes(), "the refused write was buffered")
	require.Equal(t, int64(len(plain))/2, b.usedNow())
	other.release()

	resp = post()
	require.Equal(t, fiber.StatusNoContent, resp.StatusCode)
	require.Zero(t, b.usedNow())
}

// A gzip body is charged what it decodes to, not its compressed size.
func TestWriteAdmissionChargesDecodedSize2031(t *testing.T) {
	plain := []byte(strings.Repeat("cpu,host=h v=1i 1700000000000000000\n", 2000))
	var gz bytes.Buffer
	w := gzip.NewWriter(&gz)
	_, _ = w.Write(plain)
	require.NoError(t, w.Close())
	require.Less(t, gz.Len(), len(plain)/10)

	b := newWriteBudget(1<<30, 0)
	writeBudgetCurrent.Store(b)
	t.Cleanup(func() { writeBudgetCurrent.Store(nil) })
	var held int64
	writeAdmittedHook = func() { held = b.usedNow() }
	t.Cleanup(func() { writeAdmittedHook = nil })

	buf := admissionBuffer(t, 0)
	app := fiber.New(fiber.Config{DisableStartupMessage: true})
	NewLineProtocolHandler(buf, zerolog.Nop()).RegisterRoutes(app)
	req := httptest.NewRequest(http.MethodPost, "/api/v1/write/line-protocol", bytes.NewReader(gz.Bytes()))
	req.Header.Set("x-arc-database", "d")
	resp, err := app.Test(req, -1)
	require.NoError(t, err)
	require.Equal(t, fiber.StatusNoContent, resp.StatusCode)
	require.Equal(t, int64(len(plain)), held)
	require.Zero(t, b.usedNow())
}

// A visible write gives its room back before its wait (up to 20 s) starts.
func TestWriteAdmissionVisibleReleasesBeforeWait2031(t *testing.T) {
	for _, path := range []string{"/api/v1/write/msgpack", "/api/v1/write/line-protocol"} {
		t.Run(path, func(t *testing.T) {
			r := newVisRig(t, visOpts{})
			b := newWriteBudget(1<<20, 0)
			writeBudgetCurrent.Store(b)
			t.Cleanup(func() { writeBudgetCurrent.Store(nil) })
			body := lpCPU(time.Now())
			if strings.Contains(path, "msgpack") {
				body = mpCPU(t, time.Now())
			}
			budget := waitVisibleBudget
			waitVisibleBudget = 50 * time.Millisecond
			t.Cleanup(func() { waitVisibleBudget = budget })
			held := int64(-1)
			waitVisibleBeforeWait = func(*fiber.Ctx) { held = b.usedNow() }
			t.Cleanup(func() { waitVisibleBeforeWait = nil })
			resp, out := r.post(t, path, body, WaitVisibleHeader, "visible")
			require.Less(t, resp.StatusCode, 300, out)
			require.Equal(t, int64(0), held, "room under max_write_bytes_in_flight still held when the wait began")
		})
	}
}
