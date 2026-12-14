package storage

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/aws/aws-sdk-go-v2/feature/s3/manager"
	"github.com/rs/zerolog"
)

// #2055: a backend records what its store answered writes, and only that.

func wantWrites(t *testing.T, r WriteHealthReporter, last string, consecutive int64) WriteHealth {
	t.Helper()
	h := r.WriteHealth()
	if h.LastWrite != last || h.ConsecutiveFailures != consecutive {
		t.Fatalf("write health = %q/%d, want %q/%d", h.LastWrite, h.ConsecutiveFailures, last, consecutive)
	}
	return h
}

func TestWriteOutcomesClassification(t *testing.T) {
	storeErr := errors.New("connection refused")
	expired := func() context.Context {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		return ctx
	}

	cases := []struct {
		name    string
		ctx     func() context.Context
		inHand  bool
		srcFail bool
		err     error
		want    string // "" = not recorded
	}{
		{"success", context.Background, true, false, nil, WriteOK},
		{"store error", context.Background, true, false, storeErr, WriteFailed},
		{"store error, streamed body", context.Background, false, false, storeErr, WriteFailed},
		{"caller's body failed", context.Background, false, true, storeErr, ""},
		{"cancelled error", context.Background, true, false, context.Canceled, ""},
		{"context done at entry", expired, true, false, storeErr, ""},
		{"deadline, body in hand, no caller deadline", context.Background, true, false, context.DeadlineExceeded, WriteFailed},
		{"deadline, streamed body", context.Background, false, false, context.DeadlineExceeded, ""},
		{"deadline, budget below the floor at entry", func() context.Context {
			ctx, cancel := context.WithTimeout(context.Background(), writeDeadlineFloor/2)
			t.Cleanup(cancel)
			return ctx
		}, true, false, context.DeadlineExceeded, ""},
		{"deadline, budget above the floor at entry", func() context.Context {
			ctx, cancel := context.WithTimeout(context.Background(), 2*writeDeadlineFloor)
			t.Cleanup(cancel)
			return ctx
		}, true, false, context.DeadlineExceeded, WriteFailed},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var w writeOutcomes
			a := w.begin(tc.ctx(), tc.inHand)
			if tc.srcFail || !tc.inHand {
				r := a.track(&cutBody{fail: tc.srcFail})
				_, _ = io.ReadAll(r)
			}
			a.done(tc.err)
			h := w.snapshot()
			if h.LastWrite != tc.want {
				t.Fatalf("LastWrite = %q, want %q", h.LastWrite, tc.want)
			}
		})
	}
}

func TestWriteOutcomesSuccessResetsTheRun(t *testing.T) {
	var w writeOutcomes
	if h := w.snapshot(); h.LastWrite != "" || h.LastOK != nil || h.LastFailed != nil {
		t.Fatalf("zero value reports %+v, want nothing", h)
	}
	for i := 0; i < 3; i++ {
		w.begin(context.Background(), true).done(errors.New("refused"))
	}
	h := w.snapshot()
	if h.LastWrite != WriteFailed || h.ConsecutiveFailures != 3 || h.LastFailed == nil || h.LastOK != nil {
		t.Fatalf("after 3 failures: %+v", h)
	}
	w.begin(context.Background(), true).done(nil)
	h = w.snapshot()
	if h.LastWrite != WriteOK || h.ConsecutiveFailures != 0 || h.LastOK == nil || h.LastFailed == nil {
		t.Fatalf("after a success: %+v (the last failure's time stays)", h)
	}
}

// A done that runs twice (a defer behind an explicit call) records once.
func TestWriteAttemptRecordsOnce(t *testing.T) {
	var w writeOutcomes
	a := w.begin(context.Background(), true)
	a.done(errors.New("refused"))
	a.done(errors.New("refused"))
	if n := w.snapshot().ConsecutiveFailures; n != 1 {
		t.Fatalf("ConsecutiveFailures = %d, want 1", n)
	}
}

type cutBody struct {
	fail bool
	sent bool
}

func (r *cutBody) Read(p []byte) (int, error) {
	if r.sent {
		if r.fail {
			return 0, errors.New("peer went away")
		}
		return 0, io.EOF
	}
	r.sent = true
	return copy(p, "abc"), nil
}

// --- S3 ---

// s3Switch answers object writes with *status; HEAD of the bucket is 200.
func s3Switch(status *atomic.Int32) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		code := int(status.Load())
		if code >= 300 {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(code)
			errCode := "InternalError"
			if code == http.StatusPreconditionFailed {
				errCode = "PreconditionFailed"
			}
			_, _ = io.WriteString(w, "<Error><Code>"+errCode+"</Code><Message>m</Message></Error>")
			return
		}
		w.Header().Set("ETag", `"e"`)
		w.WriteHeader(code)
	}
}

func TestS3WriteOutcomes(t *testing.T) {
	var status atomic.Int32
	status.Store(http.StatusInternalServerError)
	b := s3BackendFor(t, s3Switch(&status))
	ctx := context.Background()

	for i := int64(1); i <= 2; i++ {
		if err := b.Write(ctx, "db/m/x.parquet", []byte("abc")); err == nil {
			t.Fatal("Write against a store answering 500 succeeded")
		}
		wantWrites(t, b, WriteFailed, i)
	}
	status.Store(http.StatusOK)
	if err := b.Write(ctx, "db/m/x.parquet", []byte("abc")); err != nil {
		t.Fatal(err)
	}
	h := wantWrites(t, b, WriteOK, 0)
	if h.LastOK == nil || h.LastFailed == nil {
		t.Fatalf("timestamps: %+v", h)
	}
}

// 412 is the store saying the key exists: an answer, not a failure.
func TestS3WriteIfAbsentPreconditionIsAnAnswer(t *testing.T) {
	var status atomic.Int32
	status.Store(http.StatusPreconditionFailed)
	b := s3BackendFor(t, s3Switch(&status))
	created, err := b.WriteIfAbsent(context.Background(), "db/m/x.json", []byte("abc"))
	if err != nil || created {
		t.Fatalf("WriteIfAbsent = %v, %v; want false, nil", created, err)
	}
	wantWrites(t, b, WriteOK, 0)
}

// An unrewindable body that fails (a peer fetch cut short) is the caller's:
// the store was never at fault, so nothing is recorded. Unknown size takes
// the Uploader path; a known small size takes the spool path, which fails
// before the store is asked.
func TestS3StreamedBodyFailureIsTheCallers(t *testing.T) {
	var status atomic.Int32
	status.Store(http.StatusOK)
	b := s3BackendFor(t, s3Switch(&status))
	b.uploader = manager.NewUploader(b.client)
	for _, size := range []int64{0, 10} {
		err := b.WriteReader(context.Background(), "db/m/x.parquet", &cutBody{fail: true}, size)
		if err == nil {
			t.Fatalf("size %d: WriteReader with a failing body succeeded", size)
		}
		wantWrites(t, b, "", 0)
	}
}

// --- Azure ---

func TestAzureWriteOutcomes(t *testing.T) {
	var status atomic.Int32
	status.Store(http.StatusInternalServerError)
	b := azureBackendFor(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		code := int(status.Load())
		if code >= 300 {
			w.Header().Set("x-ms-error-code", "InternalError")
		}
		w.WriteHeader(code)
	})
	ctx := context.Background()
	if err := b.Write(ctx, "db/m/x.parquet", []byte("abc")); err == nil {
		t.Fatal("Write against a store answering 500 succeeded")
	}
	wantWrites(t, b, WriteFailed, 1)

	status.Store(http.StatusCreated)
	if err := b.Write(ctx, "db/m/x.parquet", []byte("abc")); err != nil {
		t.Fatal(err)
	}
	wantWrites(t, b, WriteOK, 0)

	// A failing unrewindable body leaves the outcome alone.
	if err := b.WriteReader(ctx, "db/m/y.parquet", &cutBody{fail: true}, 0); err == nil {
		t.Fatal("WriteReader with a failing body succeeded")
	}
	wantWrites(t, b, WriteOK, 0)
}

// --- local ---

// writeToClosed drives io.Copy through WriterTo and fails on the destination
// itself, the shape of a disk refusing the bytes.
type writeToClosed struct{}

func (writeToClosed) Read([]byte) (int, error) { return 0, io.EOF }

func (writeToClosed) WriteTo(dst io.Writer) (int64, error) {
	f := dst.(*os.File)
	_ = f.Close()
	n, err := f.Write([]byte("x"))
	return int64(n), err
}

func TestLocalWriteOutcomes(t *testing.T) {
	b, err := NewLocalBackend(t.TempDir(), zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	// A path outside the root is the caller's mistake.
	if err := b.Write(ctx, "../escape", []byte("x")); err == nil {
		t.Fatal("Write outside the root succeeded")
	}
	wantWrites(t, b, "", 0)

	// The disk refusing the temp file is the store's failure.
	orig := createTempFn
	createTempFn = func(string, string) (*os.File, error) { return nil, errors.New("no space left on device") }
	err = b.Write(ctx, "db/m/x.parquet", []byte("x"))
	createTempFn = orig
	if err == nil {
		t.Fatal("Write with a failing disk succeeded")
	}
	wantWrites(t, b, WriteFailed, 1)

	if err := b.Write(ctx, "db/m/x.parquet", []byte("x")); err != nil {
		t.Fatal(err)
	}
	wantWrites(t, b, WriteOK, 0)

	// A file already in place is an answer.
	if created, err := b.WriteIfAbsent(ctx, "db/m/x.parquet", []byte("y")); err != nil || created {
		t.Fatalf("WriteIfAbsent over an existing file = %v, %v", created, err)
	}
	wantWrites(t, b, WriteOK, 0)

	// An edge upload or peer fetch cut short is the caller's; its .part stays.
	if err := b.WriteReader(ctx, "db/m/z.parquet", &cutBody{fail: true}, 0); err == nil {
		t.Fatal("WriteReader with a failing body succeeded")
	}
	wantWrites(t, b, WriteOK, 0)

	// A missing .part to append to is the caller's stale offset.
	if err := b.AppendReader(ctx, "db/m/none.parquet", bytes.NewReader([]byte("x")), 1); err == nil {
		t.Fatal("AppendReader without a .part succeeded")
	}
	wantWrites(t, b, WriteOK, 0)

	// The disk refusing the staging file is the store's failure, also for a
	// rewindable body.
	origStaging := createStagingFn
	createStagingFn = func(string) (*os.File, error) { return nil, errors.New("read-only file system") }
	err = b.WriteReader(ctx, "db/m/w.parquet", bytes.NewReader([]byte("x")), 1)
	createStagingFn = origStaging
	if err == nil {
		t.Fatal("WriteReader with a failing disk succeeded")
	}
	wantWrites(t, b, WriteFailed, 1)

	if err := b.WriteReader(ctx, "db/m/w.parquet", bytes.NewReader([]byte("x")), 1); err != nil {
		t.Fatal(err)
	}
	wantWrites(t, b, WriteOK, 0)

	// A copy that fails writing the staging file is the disk's, even when
	// the body drives the copy (WriterTo).
	if err := b.WriteReader(ctx, "db/m/v.parquet", writeToClosed{}, 0); err == nil {
		t.Fatal("WriteReader onto a closed staging file succeeded")
	}
	wantWrites(t, b, WriteFailed, 1)
	if _, err := os.Stat(filepath.Join(b.GetBasePath(), "db/m/w.parquet")); err != nil {
		t.Fatal(err)
	}
}

// A backend built as a struct literal reports nothing and does not panic.
func TestWriteHealthZeroValueBackends(t *testing.T) {
	for _, r := range []WriteHealthReporter{&S3Backend{}, &AzureBlobBackend{}, &GCSBackend{}, &LocalBackend{}} {
		if h := r.WriteHealth(); h != (WriteHealth{}) {
			t.Fatalf("%T reports %+v", r, h)
		}
	}
}
