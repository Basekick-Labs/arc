package ingest

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/basekick-labs/arc/internal/logger"
	"github.com/basekick-labs/arc/internal/metrics"
	"github.com/rs/zerolog"
)

// Reasons a live write is refused (#1268): the label of
// arc_cluster_ingest_fenced_writes_total and the key refusals are logged by.
const (
	RefusalContact       = "contact"        // this writer lost steady contact with the Raft leader
	RefusalStandby       = "standby"        // another writer is the designated primary
	RefusalClaimed       = "claimed"        // a stream takeover claimed this writer process
	RefusalAnnouncing    = "announcing"     // announcing this writer instance (stream takeover)
	RefusalNotDesignated = "not_designated" // stream takeover: not the designated primary
	RefusalDeleteAck     = "delete_ack"     // acknowledging a DELETE record
	RefusalOther         = "other"          // an ErrIngestFenced without a reason
	// RefusalForwardUnreachable: a standby writer could not reach the primary
	// it forwards writes to (#1270); counted in
	// arc_cluster_writes_forwarded_total, not in the fenced-writes counter.
	RefusalForwardUnreachable = "forward_unreachable"
	// RefusalWALDisk: the WAL volume is low on free space, or the WAL
	// directory is at wal.max_directory_mb (#676); counted in
	// arc_wal_disk_pressure_rejections_total.
	RefusalWALDisk = "wal_disk"
	// RefusalWALNotDurable: with wal.ack_mode = "durable" (the resolved
	// default with the WAL on, #1499), the write's WAL entry could not be
	// made durable (write or sync failure, shutdown); counted in
	// arc_wal_not_durable_rejections_total.
	RefusalWALNotDurable = "wal_not_durable"
	// RefusalImportQueue: a bulk import waited ingest.import_queue_timeout_ms
	// for one of the node's import write slots (#1429).
	RefusalImportQueue = "import_queue"
	// RefusalBufferFull: the rows held for flushing reached
	// ingest.max_buffered_bytes, because storage is not keeping up (#1468);
	// counted in arc_ingest_buffer_full_rejections_total.
	RefusalBufferFull = "buffer_full"
	// RefusalLicenseGrace: the license expired and is on grace days 7-14,
	// when live ingestion is refused until it is renewed; counted in
	// arc_license_write_refusals_total.
	RefusalLicenseGrace = "license_grace"
	// RefusalWaitVisibleBusy: the request asked to wait until its rows are
	// visible (x-arc-wait: visible, #1759) and the node already has its
	// limit of such writes waiting; counted in
	// arc_ingest_wait_visible_total{outcome="busy"}.
	RefusalWaitVisibleBusy = "wait_visible_busy"
	// RefusalWriteBytesInFlight: the write waited ingest.write_admission_wait_ms
	// for room under ingest.max_write_bytes_in_flight (#2031); counted in
	// arc_ingest_write_admission_rejections_total.
	RefusalWriteBytesInFlight = "write_bytes_in_flight"
)

// ErrLicenseWritesStopped refuses a live write on grace days 7-14 of an
// expired paid license. Nothing was written. It clears when the license is
// renewed, or at the end of the grace period, when the node runs without
// Enterprise features and accepts writes again.
var ErrLicenseWritesStopped error = &WriteRefusal{
	Reason: RefusalLicenseGrace,
	Text:   "write refused: the Enterprise license expired and its grace period has stopped ingestion; renew the license to resume writes (see /health license.cutoff); nothing was written",
}

// WriteRefusal is a live write this node refuses for a local, transient
// condition: the write was not accepted and the client should retry (#676).
// For every reason but RefusalWALNotDurable nothing was written, the WAL
// included, because those refusals come before any part of the request is
// applied. A not-durable refusal comes from the part that failed: earlier
// parts of the same request (other measurements or records) may already be
// buffered, and the failed part's WAL entry may have reached the file and
// replay after a restart. A retry can therefore duplicate rows. Unlike ErrIngestFenced, retrying against this same node is
// right. Reason is a Refusal constant: the HTTP answer carries it in the
// X-Arc-Ingest-Refused header, and refusals are logged by it. Compare with
// errors.Is against the package's Err values (same reason matches).
type WriteRefusal struct {
	Reason string
	Text   string
}

func (e *WriteRefusal) Error() string { return e.Text }

// Is matches another WriteRefusal with the same reason.
func (e *WriteRefusal) Is(target error) bool {
	t, ok := target.(*WriteRefusal)
	return ok && t.Reason == e.Reason
}

// ErrWALDiskPressure refuses a live write while the WAL volume is under disk
// pressure (#676). Retryable: the gate clears once free space returns.
var ErrWALDiskPressure error = &WriteRefusal{
	Reason: RefusalWALDisk,
	Text:   "write refused: the WAL volume is low on free space (WAL volume disk pressure); nothing was written, retry",
}

// ErrImportQueueTimeout refuses a bulk import that waited
// ingest.import_queue_timeout_ms for an import write slot (#1429). Nothing of
// it was written: the wait comes before its write pass. Retryable.
var ErrImportQueueTimeout error = &WriteRefusal{
	Reason: RefusalImportQueue,
	Text:   "import refused: every import write slot on this node stayed busy for ingest.import_queue_timeout_ms; nothing was written, retry",
}

// ErrBufferFull refuses a write request while the rows held for flushing are
// at ingest.max_buffered_bytes (#1468): flushes are not keeping up, and taking
// more would grow memory without bound. Retryable: it clears as flushes
// complete. Checked once per request, before any of it is written.
var ErrBufferFull error = &WriteRefusal{
	Reason: RefusalBufferFull,
	Text:   "write refused: rows waiting to be flushed reached ingest.max_buffered_bytes (storage is not keeping up, see arc_buffer_bytes_buffered); nothing was written, retry",
}

// ErrWaitVisibleBusy refuses a write that asked to wait until its rows are
// visible while the node's limit of such waiting writes is reached (#1759).
// Checked before admission: nothing was written. Retryable, with or without
// the header.
var ErrWaitVisibleBusy error = &WriteRefusal{
	Reason: RefusalWaitVisibleBusy,
	Text:   "write refused: too many writes on this node are waiting until their rows are visible (x-arc-wait: visible); nothing was written, retry",
}

// ErrWriteBytesInFlight refuses a live write that waited
// ingest.write_admission_wait_ms for room under
// ingest.max_write_bytes_in_flight (#2031): the bodies of other writes being
// decoded and parsed on this node filled it. Checked before the body is
// decoded: nothing was written. Retryable; it clears as those writes finish.
var ErrWriteBytesInFlight error = &WriteRefusal{
	Reason: RefusalWriteBytesInFlight,
	Text:   "write refused: the write bodies being parsed on this node reached ingest.max_write_bytes_in_flight and stayed there for ingest.write_admission_wait_ms; nothing was written, retry",
}

// ErrWALNotDurable refuses a live write whose WAL entry could not be made
// durable in wal.ack_mode = "durable". Retryable.
var ErrWALNotDurable error = &WriteRefusal{
	Reason: RefusalWALNotDurable,
	Text:   "write refused: the WAL entry could not be made durable; if it reached the WAL file it may still be replayed at the next start, so a retry can duplicate it",
}

// walNotDurable wraps a WAL ErrNotDurable as a not-durable refusal, keeping
// the cause in the text.
// walNotDurable is the refusal of a write whose WAL entry could not be made
// durable, counted once per write: a retry of the same message under
// WithRefusalCounted (MQTT) is not counted again, as for the other refusals.
func walNotDurable(ctx context.Context, err error) error {
	if counted, _ := ctx.Value(refusalCountedKey{}).(bool); !counted {
		metrics.Get().IncWALNotDurableRejections()
	}
	return &WriteRefusal{
		Reason: RefusalWALNotDurable,
		Text:   "write refused: the WAL entry could not be made durable (" + err.Error() + "); if it reached the WAL file it may still be replayed at the next start, so a retry can duplicate it",
	}
}

// IsWriteRefusal reports any retryable refusal of a live write: a fence
// (ErrIngestFenced) or a WriteRefusal. Every place that treats a refused
// write as expected rather than as an ingest error tests this, so a new
// refusal reason needs no sweep of the call sites.
func IsWriteRefusal(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, ErrIngestFenced) {
		return true
	}
	var r *WriteRefusal
	return errors.As(err, &r)
}

// RefusalError is the reason inside an ErrIngestFenced error: the cluster gate
// wraps one, so callers can count and log refusals by reason.
type RefusalError struct {
	Reason string
	Text   string
}

func (e *RefusalError) Error() string { return e.Text }

// RefusalReason returns the reason of a refused live write: a Refusal
// constant, RefusalOther for an ErrIngestFenced without one, and "" for an
// error that is not an ingest refusal.
func RefusalReason(err error) string {
	var w *WriteRefusal
	if errors.As(err, &w) {
		return w.Reason
	}
	var r *RefusalError
	if errors.As(err, &r) {
		return r.Reason
	}
	if errors.Is(err, ErrIngestFenced) {
		return RefusalOther
	}
	return ""
}

// RefusalLogEvery is how often a refusal reason is logged again while writes
// keep being refused for it (#1268).
const RefusalLogEvery = 30 * time.Second

// refusalLog throttles the ingest refusal log per reason: the first refusal of
// a reason not logged within RefusalLogEvery logs at once, later ones are
// counted and reported on the next line for that reason. Per reason, so a
// standby's routine refusals never hide a primary that fences itself. During
// a failover every client write is refused; one line per request rotated away
// the logs that explain the failover.
type refusalLog struct {
	mu     sync.Mutex
	now    func() time.Time
	last   map[string]time.Time
	quiet  map[string]int64
	logger func() zerolog.Logger
}

func newRefusalLog(now func() time.Time, lg func() zerolog.Logger) *refusalLog {
	return &refusalLog{now: now, last: map[string]time.Time{}, quiet: map[string]int64{}, logger: lg}
}

var (
	refusalsMu sync.Mutex
	refusals   = newRefusalLog(time.Now, func() zerolog.Logger { return logger.Get("ingest") })
)

// LogRefusal records one refused write. source names where it arrived (an
// HTTP path, an MQTT topic, "forwarded").
func LogRefusal(source string, err error) {
	refusalsMu.Lock()
	l := refusals
	refusalsMu.Unlock()
	l.record(RefusalReason(err), source, err)
}

// CaptureRefusalLog points the refusal log at lg and the clock at now until
// the returned restore runs. For tests.
func CaptureRefusalLog(lg zerolog.Logger, now func() time.Time) (restore func()) {
	refusalsMu.Lock()
	prev := refusals
	refusals = newRefusalLog(now, func() zerolog.Logger { return lg })
	refusalsMu.Unlock()
	return func() {
		refusalsMu.Lock()
		refusals = prev
		refusalsMu.Unlock()
	}
}

func (l *refusalLog) record(reason, source string, err error) {
	l.mu.Lock()
	now := l.now()
	if last, ok := l.last[reason]; ok && now.Sub(last) < RefusalLogEvery {
		l.quiet[reason]++
		l.mu.Unlock()
		return
	}
	suppressed := l.quiet[reason]
	l.last[reason] = now
	l.quiet[reason] = 0
	l.mu.Unlock()
	lg := l.logger()
	lg.Warn().
		Str("reason", reason).
		Str("source", source).
		Int64("suppressed", suppressed).
		Err(err).
		Msg(refusalLogMessage(reason))
}

// refusalLogMessage names the metric that counts refusals of reason.
func refusalLogMessage(reason string) string {
	if reason == RefusalWALDisk || reason == "forwarded_"+RefusalWALDisk {
		return "Writes refused on this node (retryable): WAL volume disk pressure; logged once per reason every 30s, see arc_wal_disk_pressure and arc_wal_disk_pressure_rejections_total"
	}
	if reason == RefusalLicenseGrace || reason == "forwarded_"+RefusalLicenseGrace {
		return "Writes refused on this node: the license expired and its grace period stops ingestion until it is renewed; logged once per reason every 30s, see /health license and arc_license_write_refusals_total"
	}
	if reason == RefusalBufferFull || reason == "forwarded_"+RefusalBufferFull {
		return "Writes refused on this node (retryable): rows waiting to be flushed reached ingest.max_buffered_bytes; logged once per reason every 30s, see arc_buffer_bytes_buffered and arc_ingest_buffer_full_rejections_total"
	}
	if reason == RefusalWaitVisibleBusy || reason == "forwarded_"+RefusalWaitVisibleBusy {
		return "Writes refused on this node (retryable): too many writes waiting until their rows are visible (x-arc-wait: visible); logged once per reason every 30s, see arc_ingest_wait_visible_waiters and arc_ingest_wait_visible_total{outcome=\"busy\"}"
	}
	if reason == RefusalWriteBytesInFlight || reason == "forwarded_"+RefusalWriteBytesInFlight {
		return "Writes refused on this node (retryable): write bodies being parsed reached ingest.max_write_bytes_in_flight for ingest.write_admission_wait_ms; logged once per reason every 30s, see arc_ingest_write_bytes_in_flight and arc_ingest_write_admission_rejections_total"
	}
	return "Writes refused on this node (retryable); logged once per reason every 30s, see arc_cluster_ingest_fenced_writes_total"
}
