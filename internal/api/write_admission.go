package api

import (
	"container/list"
	"context"
	"encoding/binary"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/basekick-labs/arc/internal/ingest"
	"github.com/basekick-labs/arc/internal/metrics"
	"github.com/gofiber/fiber/v2"
	"github.com/klauspost/compress/snappy"
	"github.com/klauspost/compress/zstd"
)

// Write bytes in flight (#2031). A live HTTP write's body is decompressed and
// parsed in full before the ingest accounting (ingest.max_buffered_bytes,
// AdmitRequest) sees any of it, so with nothing else in the way the heap
// grows with the number of writes at once times their size times the parse's
// expansion: 8 line-protocol bodies of 15 MiB took a 1 GiB node's Go heap to
// 721 MiB. ingest.max_write_bytes_in_flight bounds the decoded body bytes
// being parsed and buffered on the node at once. A write that would pass it
// waits, first come first served, up to ingest.write_admission_wait_ms and is
// then refused with a retryable 503 (ingest.ErrWriteBytesInFlight), before
// any of it is parsed: nothing is written. The decode itself is bounded too
// when the body states its decoded size (estimateDecodedSize); one that does
// not (a streamed zstd frame, a gzip body of several members) is decoded
// under its compressed size's charge, then settled before its parse.
//
// It is a limit on writes at once, not on one write: a body larger than the
// whole budget is admitted alone, once nothing else holds any, and costs what
// it costs; server.max_payload_size and the decoders' caps still bound that.
// It does not bound the raw bodies themselves: the HTTP server reads each
// body whole before any handler runs, including a write that then waits here.
// server.max_unauthenticated_payload_size bounds them only for requests
// without a valid credential (unauth_body_limit.go).
//
// One budget for every live write route (line protocol, MessagePack,
// Prometheus remote write, TLE), taken after the decision to forward the
// write to another node, which parses nothing here. Bulk imports keep their
// own write slots (importPacer); MQTT, continuous queries and WAL replay
// write through the buffer and are not counted.

// writeAutoDivisor is the share of the detected memory limit "auto" resolves
// to: a 32nd. The budget counts decoded body bytes; the heap around them is
// several times that: 30 MiB of line protocol in flight went with 350-420 MiB
// of heap in the #2031 runs, counting the raw bodies of waiting writes and
// the buffered rows, which the budget does not. Next to
// ingest.max_buffered_bytes ("auto": half the limit).
const writeAutoDivisor = 32

// minWriteBudget is the smallest budget "auto" resolves to, the floor of an
// explicit value (config's minMaxBufferedBytes).
const minWriteBudget = 1 << 20

// maxGzipRatio caps a gzip body's claimed decoded size at this multiple of
// its compressed size: deflate's own limit is about 1032:1.
const maxGzipRatio = 1032

// writeBudgetCurrent is the node's budget, nil while the limit is off: a
// write then pays one atomic load.
var writeBudgetCurrent atomic.Pointer[writeBudget]

// writeAdmittedHook, when set (tests only), runs right after a write is
// admitted, inside the window it holds its room: a test holds writes there.
var writeAdmittedHook func()

// ConfigureWriteAdmission sets the node's budget from
// ingest.max_write_bytes_in_flight and ingest.write_admission_wait_ms. auto
// resolves against memoryLimit (a 32nd of it, off when it is unknown). Call
// once at startup, before the write routes serve. Returns the budget in
// bytes, 0 when off.
func ConfigureWriteAdmission(limit int64, auto bool, wait time.Duration, memoryLimit uint64) int64 {
	if auto {
		limit = 0
		if memoryLimit > 0 {
			limit = int64(min(memoryLimit/writeAutoDivisor, math.MaxInt64))
			limit = max(limit, minWriteBudget)
		}
	}
	if limit <= 0 {
		writeBudgetCurrent.Store(nil)
		return 0
	}
	writeBudgetCurrent.Store(newWriteBudget(limit, wait))
	return limit
}

// writeBudget is a first-come-first-served byte semaphore. A holder settles
// its room to what its body decoded to (writeTicket.settle): the estimate
// read before decoding can be wrong either way.
type writeBudget struct {
	capacity int64
	wait     time.Duration

	mu    sync.Mutex
	used  int64
	queue list.List // of *writeWaiter, oldest first
}

type writeWaiter struct {
	n     int64
	ready chan struct{} // closed once granted
}

func newWriteBudget(capacity int64, wait time.Duration) *writeBudget {
	return &writeBudget{capacity: capacity, wait: wait}
}

// writeTicket is one admitted write's room. Its methods do nothing on a nil
// ticket (the limit is off). Used by the request's own goroutine only.
type writeTicket struct {
	b        *writeBudget
	n        int64
	released bool
}

// acquire takes n bytes of room, waiting first come first served for at most
// the budget's wait, or until ctx ends (a request context ends only at
// server shutdown). n is clamped to [1, capacity], so a body larger than the
// whole budget waits until nothing else holds any, never forever.
func (b *writeBudget) acquire(ctx context.Context, n int64) (*writeTicket, error) {
	n = min(max(n, 1), b.capacity)
	b.mu.Lock()
	if b.queue.Len() == 0 && b.used+n <= b.capacity {
		b.used += n
		b.mu.Unlock()
		metrics.Get().AddWriteBytesInFlight(n)
		return &writeTicket{b: b, n: n}, nil
	}
	if b.wait <= 0 {
		b.mu.Unlock()
		metrics.Get().IncWriteAdmissionRejections()
		return nil, ingest.ErrWriteBytesInFlight
	}
	w := &writeWaiter{n: n, ready: make(chan struct{})}
	el := b.queue.PushBack(w)
	b.mu.Unlock()
	metrics.Get().IncWriteAdmissionWaits()

	t := time.NewTimer(b.wait)
	defer t.Stop()
	select {
	case <-w.ready:
		return &writeTicket{b: b, n: n}, nil
	case <-t.C:
	case <-ctx.Done():
	}
	b.mu.Lock()
	select {
	case <-w.ready: // granted as the wait ended: admitted
		b.mu.Unlock()
		return &writeTicket{b: b, n: n}, nil
	default:
	}
	b.queue.Remove(el)
	// It may have been the head that held the others back.
	b.grantLocked()
	b.mu.Unlock()
	metrics.Get().IncWriteAdmissionRejections()
	return nil, ingest.ErrWriteBytesInFlight
}

// grantLocked admits queued writes, oldest first, while they fit. b.mu held.
func (b *writeBudget) grantLocked() {
	for {
		front := b.queue.Front()
		if front == nil {
			return
		}
		w := front.Value.(*writeWaiter)
		if b.used+w.n > b.capacity {
			return
		}
		b.used += w.n
		b.queue.Remove(front)
		metrics.Get().AddWriteBytesInFlight(w.n)
		close(w.ready)
	}
}

// settle sets the ticket's room to n bytes (at least 1), the size its body
// decoded to, before the body is parsed. Less gives the difference back at
// once. More is taken at once when it fits, or when this write holds the
// only room taken (a body larger than the budget is admitted alone, see
// acquire). Otherwise the ticket gives its room back and queues again for
// the whole of n, first come first served, under the same wait: a body
// whose header understated its size (a zstd frame without a content size, a
// gzip body of several members) cannot take the parse past the budget. It
// never waits while holding room, so two such writes cannot deadlock. An
// error is ingest.ErrWriteBytesInFlight; the ticket then holds nothing.
func (t *writeTicket) settle(ctx context.Context, n int64) error {
	if t == nil || t.released {
		return nil
	}
	n = max(n, 1)
	if n == t.n {
		return nil
	}
	b := t.b
	b.mu.Lock()
	if n < t.n || b.used == t.n || (b.queue.Len() == 0 && b.used-t.n+n <= b.capacity) {
		b.used += n - t.n
		if n < t.n {
			b.grantLocked()
		}
		b.mu.Unlock()
		metrics.Get().AddWriteBytesInFlight(n - t.n)
		t.n = n
		return nil
	}
	b.mu.Unlock()
	t.release()
	again, err := b.acquire(ctx, n)
	if err != nil {
		return err
	}
	// Granted at most the capacity: a larger n is admitted alone, as in
	// acquire, and holds its whole size.
	if again.n < n {
		b.mu.Lock()
		b.used += n - again.n
		b.mu.Unlock()
		metrics.Get().AddWriteBytesInFlight(n - again.n)
		again.n = n
	}
	*t = *again
	return nil
}

// release gives the room back. Idempotent.
func (t *writeTicket) release() {
	if t == nil || t.released {
		return
	}
	t.released = true
	b := t.b
	b.mu.Lock()
	b.used -= t.n
	b.grantLocked()
	b.mu.Unlock()
	metrics.Get().AddWriteBytesInFlight(-t.n)
}

// admitWrite takes room for a write whose raw body is raw, estimated to
// decode to estimateDecodedSize(raw, limit, snappyBlock) bytes. It returns a
// nil ticket and no error while the limit is off, at the cost of one atomic
// load. With the limit on it first runs the buffer's own request checks
// (license, fence, max_buffered_bytes), so a write those refuse anyway does
// not wait for room and get decoded first. An error is a write refusal:
// answer it with respondWriteRefused.
func admitWrite(c *fiber.Ctx, buf *ingest.ArrowBuffer, raw []byte, limit int, snappyBlock bool) (*writeTicket, error) {
	b := writeBudgetCurrent.Load()
	if b == nil {
		return nil, nil
	}
	if buf != nil {
		if err := buf.PrecheckRequest(c.Context()); err != nil {
			return nil, err
		}
	}
	t, err := b.acquire(c.Context(), estimateDecodedSize(raw, limit, snappyBlock))
	if err != nil {
		return nil, err
	}
	if writeAdmittedHook != nil {
		writeAdmittedHook()
	}
	return t, nil
}

// estimateDecodedSize is what raw is expected to decode to, read from the
// body's own header or trailer without decoding it: a gzip member's ISIZE
// trailer, a zstd frame's content size when its header carries one, a snappy
// block's length (snappyBlock: Prometheus remote write); otherwise raw's own
// length. Never below len(raw), and never above limit (the decoder's cap)
// when that is set and at least len(raw). A client can understate or
// overstate it, and a zstd frame need not state it at all: the ticket is
// settled to the real size once decoded, before the parse.
func estimateDecodedSize(raw []byte, limit int, snappyBlock bool) int64 {
	n := int64(len(raw))
	est := n
	switch {
	case snappyBlock:
		// decodePrometheusRemoteWrite refuses a block declaring more than
		// maxSnappyRatio times its size: such a body is not charged more.
		if d, err := snappy.DecodedLen(raw); err == nil {
			est = min(int64(d), int64(maxSnappyRatio)*n+1024)
		}
	case len(raw) >= 18 && raw[0] == 0x1f && raw[1] == 0x8b:
		est = int64(binary.LittleEndian.Uint32(raw[len(raw)-4:]))
		// A small body claiming a huge size would queue for the whole budget
		// and hold the queue behind it until decoded. Deflate cannot expand
		// past about 1032:1: a body claiming more is charged that, and
		// settled to its real size once decoded. (zstd can legitimately
		// expand far more, so its stated size is taken as is.)
		est = min(est, maxGzipRatio*n)
	case len(raw) >= 4 && raw[0] == 0x28 && raw[1] == 0xB5 && raw[2] == 0x2F && raw[3] == 0xFD:
		var h zstd.Header
		if h.Decode(raw) == nil && h.HasFCS {
			est = int64(min(h.FrameContentSize, math.MaxInt64/2))
		}
	}

	if limit > 0 && int64(limit) >= n {
		est = min(est, int64(limit))
	}
	return max(est, n)
}
