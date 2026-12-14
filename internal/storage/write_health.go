package storage

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"sync/atomic"
	"time"
)

// Write outcomes for /health (#2055). The storage "state" in /health is a
// credential label: static keys read "ok" for as long as the process runs,
// whatever the store answers. These record what the store answered the
// writes, so an endpoint that refuses or cannot be reached shows up there.
//
// Only outcomes the store is answerable for are recorded:
//   - a write whose context was already done when it started is not recorded;
//   - a cancelled context is the caller's (shutdown, abandonment);
//   - a failure of the caller's body (a peer fetch that dropped, an edge
//     upload cut short, a body of the wrong length) is the caller's; see
//     writeAttempt.track;
//   - when the CALLER's deadline expired, the write counts only if its body
//     was in hand and the store call itself had at least writeDeadlineFloor:
//     with less the caller had spent its budget elsewhere (encoding, an
//     earlier request), and with a streamed body the time may have gone to
//     the source. A timeout while the caller's context is live is the
//     transport's (a dial or response timeout against an unreachable store)
//     and counts like any other store error, streamed or not.
//
// No error text is kept: /health is unauthenticated and store errors carry
// bucket, host and key names.

// WriteHealth is one backend's write outcomes since the process started.
// LastWrite is "" until a write has been recorded.
type WriteHealth struct {
	LastWrite           string // WriteOK or WriteFailed
	ConsecutiveFailures int64  // failures since the last success
	LastOK              *time.Time
	LastFailed          *time.Time
}

// LastWrite values.
const (
	WriteOK     = "ok"
	WriteFailed = "failed"
)

// WriteHealthReporter is implemented by every backend NewBackend returns.
type WriteHealthReporter interface {
	WriteHealth() WriteHealth
}

// writeDeadlineFloor is the least time the store call must have run for the
// caller's expired deadline to be the store's fault.
const writeDeadlineFloor = time.Second

// writeOutcomes is a backend's tracker. The zero value is ready to use, so a
// backend built as a struct literal (tests) needs no setup.
type writeOutcomes struct {
	consecutive atomic.Int64
	lastOK      atomic.Int64 // unix nanoseconds, 0 = never
	lastFailed  atomic.Int64 // unix nanoseconds, 0 = never
}

func (w *writeOutcomes) succeeded() {
	w.lastOK.Store(time.Now().UnixNano())
	w.consecutive.Store(0)
}

func (w *writeOutcomes) failed() {
	w.lastFailed.Store(time.Now().UnixNano())
	w.consecutive.Add(1)
}

// snapshot reports the outcomes. LastWrite follows the counter, so a success
// racing a failure reads consistently with the count it reports.
func (w *writeOutcomes) snapshot() WriteHealth {
	var h WriteHealth
	if ns := w.lastOK.Load(); ns != 0 {
		t := time.Unix(0, ns).UTC()
		h.LastOK = &t
	}
	if ns := w.lastFailed.Load(); ns != 0 {
		t := time.Unix(0, ns).UTC()
		h.LastFailed = &t
	}
	h.ConsecutiveFailures = w.consecutive.Load()
	switch {
	case h.ConsecutiveFailures > 0:
		h.LastWrite = WriteFailed
	case h.LastOK != nil:
		h.LastWrite = WriteOK
	}
	return h
}

// begin starts recording one write, just before the store is asked. inHand
// says the body is fully available ([]byte, or a rewindable reader), which
// is what lets the caller's expired deadline count against the store.
func (w *writeOutcomes) begin(ctx context.Context, inHand bool) *writeAttempt {
	a := &writeAttempt{w: w, ctx: ctx, inHand: inHand, start: time.Now()}
	if ctx.Err() != nil {
		a.skip = true
	}
	return a
}

// writeAttempt is one write in flight. done records its outcome once. Used
// from the calling goroutine only; the body's failure flag is the one field
// an SDK goroutine may write.
type writeAttempt struct {
	w      *writeOutcomes
	ctx    context.Context
	inHand bool
	start  time.Time
	skip   bool
	src    *sourceReader
}

// track wraps the caller's body so that a failure of the body is attributed
// to the caller. Wrap only a body that is not rewindable: the wrapper hides
// io.Seeker and io.WriterTo, which the SDKs and io.Copy use for rewindable
// bodies.
func (a *writeAttempt) track(r io.Reader) io.Reader {
	a.src = &sourceReader{r: r}
	return a.src
}

// blameCaller marks the write as failed by the caller, so done records
// nothing.
func (a *writeAttempt) blameCaller() {
	if a != nil {
		a.skip = true
	}
}

// diskError reports whether a copy into the file at path failed on that file:
// *os.File reports its own failures as a *fs.PathError naming it, and a
// source that is not a file or socket (an io.Pipe, an HTTP body: every
// streamed caller today) returns its errors unwrapped. On Linux, a copy from
// a file or socket goes through copy_file_range or splice and a failure on
// the SOURCE side comes back as the same PathError; today's file sources are
// local files on the node's own disks, so their read errors count against
// local storage.
func diskError(err error, path string) bool {
	var pe *fs.PathError
	return errors.As(err, &pe) && pe.Path == path
}

// done records the write's outcome. err is what the store call returned.
func (a *writeAttempt) done(err error) {
	if a == nil || a.skip {
		return
	}
	a.skip = true
	if err == nil {
		a.w.succeeded()
		return
	}
	if a.src != nil && a.src.failed.Load() {
		return
	}
	if errors.Is(err, context.Canceled) || errors.Is(a.ctx.Err(), context.Canceled) {
		return
	}
	// The caller's deadline fired. A transport timeout with the context
	// still live (errors.Is(err, context.DeadlineExceeded) holds for a dial
	// timeout too) falls through and counts.
	if errors.Is(a.ctx.Err(), context.DeadlineExceeded) &&
		(!a.inHand || time.Since(a.start) < writeDeadlineFloor) {
		return
	}
	a.w.failed()
}

// sourceReader notes whether the caller's body failed. A flag rather than
// the error: an SDK may read the body from its own goroutine.
type sourceReader struct {
	r      io.Reader
	failed atomic.Bool
}

func (s *sourceReader) Read(p []byte) (int, error) {
	n, err := s.r.Read(p)
	if err != nil && err != io.EOF {
		s.failed.Store(true)
	}
	return n, err
}

// WriteHealth reports the backend's write outcomes since the process started.
func (b *S3Backend) WriteHealth() WriteHealth { return b.writes.snapshot() }

// WriteHealth reports the backend's write outcomes since the process started.
func (b *AzureBlobBackend) WriteHealth() WriteHealth { return b.writes.snapshot() }

// WriteHealth reports the backend's write outcomes since the process started.
func (b *GCSBackend) WriteHealth() WriteHealth { return b.writes.snapshot() }

// WriteHealth reports the backend's write outcomes since the process started.
func (b *LocalBackend) WriteHealth() WriteHealth { return b.writes.snapshot() }

var (
	_ WriteHealthReporter = (*S3Backend)(nil)
	_ WriteHealthReporter = (*AzureBlobBackend)(nil)
	_ WriteHealthReporter = (*GCSBackend)(nil)
	_ WriteHealthReporter = (*LocalBackend)(nil)
)
