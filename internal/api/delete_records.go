package api

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	duckdb "github.com/duckdb/duckdb-go/v2"

	"github.com/basekick-labs/arc/internal/cluster"
	sqlutil "github.com/basekick-labs/arc/internal/sql"
)

// DELETE records (#1207 d1): with stream takeover on, a DELETE is recorded in
// the cluster before it runs, and rows acknowledged before it that are not
// in a file yet (in a standby's stream store, a writer's WAL or outbox) are
// rewritten without the matching rows before they register.

// DeleteFlusher flushes the ingest buffers of a database so a DELETE sees
// every row acknowledged before it in a file.
type DeleteFlusher interface {
	// FlushScopeAndWait returns, per buffer key, the last batch it handed
	// to the flush: the marks a DELETE record carries.
	FlushScopeAndWait(ctx context.Context, database, measurement string) (map[string]uint64, error)
	// FlushFailureState reads the WAL recovery latch once: its two reasons
	// and the generation FlushScopeAndWaitSince then holds the flush to.
	FlushFailureState() (flushFailed, recoveryPending bool, generation uint64)
	// FlushScopeAndWaitSince is FlushScopeAndWait that also fails if a flush
	// failed since baseline was read (#1938).
	FlushScopeAndWaitSince(ctx context.Context, database, measurement string, baseline uint64) (map[string]uint64, error)
}

// SetFlusher installs the ingest buffer (nil on nodes that do not ingest).
func (h *DeleteHandler) SetFlusher(f DeleteFlusher) { h.flusher = f }

// deleteRecorder is the coordinator's side of DELETE records.
type deleteRecorder interface {
	DeleteRecordsActive() bool
	RecordDelete(ctx context.Context, database, measurement, where string, marks map[string]uint64) (uint64, error)
	WaitLocalFiles(ctx context.Context, database, measurement string, budget time.Duration, keep func(path string) bool) ([]string, error)
}

func recorderOf(coord any) deleteRecorder {
	r, ok := coord.(deleteRecorder)
	if !ok || !r.DeleteRecordsActive() {
		return nil
	}
	return r
}

// deleteLocalWait bounds how long a DELETE waits for files the manifest lists
// to reach this node before it records or runs.
var deleteLocalWait = 30 * time.Second

// deleteNow is the clock a DELETE fixes its time functions to (a test seam).
var deleteNow = time.Now

// errFlushBeforeDelete: the rows acknowledged before the DELETE could not be
// flushed, so it would not see them.
var errFlushBeforeDelete = errors.New("buffered rows could not be flushed before the delete")

// flushBeforeDelete flushes the database's buffered rows (measurement "" =
// all of them), so a DELETE removes rows acknowledged before it that were
// not in a file yet. Refused while a flush failure is outstanding: those
// rows are only in the WAL, and its recovery would bring them back. Refused
// too while a recovery pass left WAL files to replay, with its own message:
// that is not a flush failure (#1170).
//
// The latch is read once, and its generation is the flush's baseline: a
// flush that fails after the read, before the flush starts, refuses the
// DELETE too (#1938). A second read would already count that failure.
func (h *DeleteHandler) flushBeforeDelete(ctx context.Context, database, measurement string) (map[string]uint64, error) {
	return flushBeforeDelete(ctx, h.flusher, database, measurement)
}

func flushBeforeDelete(ctx context.Context, f DeleteFlusher, database, measurement string) (map[string]uint64, error) {
	if f == nil {
		return nil, nil
	}
	flushFailed, recoveryPending, generation := f.FlushFailureState()
	switch {
	case flushFailed:
		return nil, fmt.Errorf("%w: an earlier flush failed and its rows wait for WAL recovery", errFlushBeforeDelete)
	case recoveryPending:
		return nil, fmt.Errorf("%w: a WAL recovery pass left files to replay; retry after the next pass (wal.recovery_interval_seconds)", errFlushBeforeDelete)
	}
	if flushBeforeDeleteAfterState != nil {
		flushBeforeDeleteAfterState()
	}
	marks, err := f.FlushScopeAndWaitSince(ctx, database, measurement, generation)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", errFlushBeforeDelete, err)
	}
	return marks, nil
}

// flushBeforeDeleteAfterState, when set (tests only), runs between the latch
// read and the flush (#1938).
var flushBeforeDeleteAfterState func()

// PeerFlusher is the coordinator's side of the flush a DELETE asks of the
// other nodes in shared storage (#1265).
type PeerFlusher interface {
	PeerFlushActive() bool
	FlushPeersForDelete(ctx context.Context, database, measurement string) ([]string, error)
}

// peerFlushOn reports a coordinator of a shared-storage cluster, where
// other nodes take writes too.
func peerFlushOn(coord any) bool {
	pf, ok := coord.(PeerFlusher)
	return ok && pf.PeerFlushActive()
}

// flushPeersBeforeDelete flushes the rows of the scope the other nodes of a
// shared-storage cluster buffer, so a DELETE removes those acknowledged
// before it. unflushed names the nodes that could not; the DELETE is refused
// for them unless allowUnreachable.
func flushPeersBeforeDelete(ctx context.Context, coord any, database, measurement string, allowUnreachable bool) (unflushed []string, err error) {
	if !peerFlushOn(coord) {
		return nil, nil
	}
	pf := coord.(PeerFlusher)
	if unflushed, err = pf.FlushPeersForDelete(ctx, database, measurement); err != nil {
		return nil, fmt.Errorf("could not flush the rows other nodes buffer (%v); retry shortly", err)
	}
	if len(unflushed) > 0 && !allowUnreachable {
		return unflushed, fmt.Errorf("%d other node(s) could not flush their buffered rows of this scope first, so the delete would not see them; retry, or set allow_unreachable=true to leave the rows they hold", len(unflushed))
	}
	return unflushed, nil
}

// Time functions DuckDB evaluates per statement. A DELETE record is applied
// again later (to rows replayed after a failover), so each is fixed to the
// DELETE's own time first, in UTC (the engine's time zone).
//
// Call forms only. A bare keyword (current_timestamp, current_date, …) is a
// column when the measurement has one (pr-ct), which a pattern cannot know:
// applyTimeKeywords decides those, in every mode. current_timestamp() and
// the other keyword call forms are a Catalog Error in DuckDB; pinning them
// turns that error into a working DELETE, which is kept.
var (
	pinTimestampTZ = regexp.MustCompile(`(?i)\b(?:now|get_current_timestamp|transaction_timestamp|current_timestamp)\s*\(\s*\)`)
	pinTimestamp   = regexp.MustCompile(`(?i)\b(?:current_)?localtimestamp\s*\(\s*\)`)
	pinDate        = regexp.MustCompile(`(?i)\b(?:today|current_date)\s*\(\s*\)`)
	pinTime        = regexp.MustCompile(`(?i)\b(?:current_time|(?:current_)?localtime)\s*\(\s*\)`)
	// Functions whose value no later evaluation can reproduce.
	volatileFunction = regexp.MustCompile(`(?i)\b(random|uuid|uuidv4|uuidv7|gen_random_uuid|setseed|nextval|currval)\s*\(`)
)

// pinDeleteTime returns where with every per-statement time function
// replaced by a literal of now, and refuses functions with a value no later
// evaluation reproduces. String literals and quoted identifiers are left
// alone.
//
// The clause is masked as written. It runs after validateWhereClause, which
// refuses an unquoted backtick; mapping backticks to double quotes here, as
// this once did, rewrote a backtick inside a literal into the SQL that ran
// whenever the clause also had a time function to pin (`msg = 'a`b' AND time
// < now()` deleted the rows where msg = 'a"b'), and could hide a time function
// from the pin (#1480).
func pinDeleteTime(where string, now time.Time) (string, error) {
	masked, masks := sqlutil.MaskStringLiterals(where, sqlutil.HasQuotes(where))
	if m := volatileFunction.FindStringSubmatch(masked); m != nil {
		return "", fmt.Errorf("WHERE clause may not use %s() while stream takeover is on: a DELETE is applied again to rows replayed after a failover, and must match the same rows", strings.ToLower(m[1]))
	}
	out := pinCalls(masked, pinTimestampTZ, pinnedTimeLiteral(keywordTimestampTZ, now))
	out = pinCalls(out, pinTimestamp, pinnedTimeLiteral(keywordTimestamp, now))
	out = pinCalls(out, pinDate, pinnedTimeLiteral(keywordDate, now))
	out = pinCalls(out, pinTime, pinnedTimeLiteral(keywordTime, now))
	if out == masked {
		return where, nil
	}
	// One left-to-right restore, each placeholder at the place the masker
	// left it. Replacing every occurrence of each placeholder text also
	// rewrote copies the caller wrote and text inside literals already
	// restored, after the clause had been validated.
	return sqlutil.UnmaskStringLiterals(out, masks), nil
}

// pinCalls replaces re's matches in masked with lit, except a qualified one
// (x.now(), a method call on x): that is not the time function.
func pinCalls(masked string, re *regexp.Regexp, lit string) string {
	locs := re.FindAllStringIndex(masked, -1)
	if len(locs) == 0 {
		return masked
	}
	var b strings.Builder
	last := 0
	for _, l := range locs {
		if precededByDot(masked, l[0]) {
			continue
		}
		b.WriteString(masked[last:l[0]])
		b.WriteString(lit)
		last = l[1]
	}
	b.WriteString(masked[last:])
	return b.String()
}

// RewriteForRecords applies DELETE records to a pending local file (the
// outbox's cluster.DeleteRewriter): the rows any of wheres matches are
// removed, exactly as the DELETE removes them from the files it rewrites.
// A WHERE the file cannot bind (a column it lacks) matches nothing in it, as
// a DELETE skips such a file; a time keyword the DELETE decided is a column
// never fails to bind (bindKeywordColumns), so it never takes that skip.
func (h *DeleteHandler) RewriteForRecords(ctx context.Context, relativePath string, wheres []string) (cluster.DeleteRewriteResult, error) {
	if !h.rewriteMu.TryLock() {
		return cluster.DeleteRewriteResult{}, cluster.ErrDeleteRewriteBusy
	}
	defer h.rewriteMu.Unlock()
	if h.isRemoteBackend() {
		return cluster.DeleteRewriteResult{}, errors.New("delete records apply to local storage only")
	}
	queryPath, err := readParquetPath(h.storage, relativePath)
	if err != nil {
		return cluster.DeleteRewriteResult{}, err
	}
	// Each record on its own, as each DELETE ran: one whose WHERE this file
	// cannot bind (a column it lacks) matches nothing here, and must not
	// keep the others from applying.
	source := sqlutil.ReadParquet(sqlutil.QuoteStringLiteral(queryPath))
	var bound []string
	for _, w := range wheres {
		if strings.TrimSpace(w) == "" {
			bound = append(bound, w)
			continue
		}
		// A record is SQL from the cluster log, interpolated below as it was
		// stored. One stored before the validator was tightened is checked
		// again here, as a stored continuous query is before it runs (#1480).
		// One it refuses is not run, so the rows that DELETE removed elsewhere
		// stay in this file; returning an error instead would hold the file
		// back for good. The log carries the clause so the DELETE can be
		// issued again.
		canonicalWhere, _, err := h.validateWhereClause(w)
		if err != nil {
			h.logger.Error().Err(err).Str("file", relativePath).Str("where", sqlutil.ForLog(w)).
				Msg("DELETE record refused by WHERE validation; not applied, so its rows remain in this file; issue the DELETE again")
			continue
		}
		// A keyword column the DELETE decided the measurement has, and this
		// file lacks, is NULL here (delete_time_keywords.go): never a
		// Binder Error, so never the skip below.
		if w, err = bindKeywordColumns(ctx, h.db.DB(), source, canonicalWhere); err != nil {
			return cluster.DeleteRewriteResult{}, fmt.Errorf("apply a DELETE record: %w", err)
		}
		var n int64
		err = h.db.DB().QueryRowContext(ctx, fmt.Sprintf(`SELECT COUNT(*) FROM %s WHERE %s`, source, w)).Scan(&n)
		var de *duckdb.Error
		switch {
		case err == nil:
			if n > 0 {
				bound = append(bound, w)
			}
		case errors.As(err, &de) && de.Type == duckdb.ErrorTypeBinder:
		case errors.As(err, &de) && de.Type == duckdb.ErrorTypeCatalog:
			// The node that ran the DELETE had a function this one does not:
			// a DuckDB extension in its database.extensions that is not in
			// this node's (#440). The record cannot be applied here, and the
			// file cannot be registered without it, so it waits; say why.
			return cluster.DeleteRewriteResult{}, fmt.Errorf("a DELETE record uses a function this node does not have; set database.extensions as on the node that ran the DELETE, and restart: %w", err)
		default:
			return cluster.DeleteRewriteResult{}, fmt.Errorf("count rows matching a DELETE record: %w", err)
		}
	}
	var before, after int64
	if len(bound) == 0 {
		if err := h.db.DB().QueryRowContext(ctx, fmt.Sprintf(`SELECT COUNT(*) FROM %s`, source)).Scan(&before); err != nil {
			return cluster.DeleteRewriteResult{}, fmt.Errorf("count rows: %w", err)
		}
		return cluster.DeleteRewriteResult{Left: before}, nil
	}
	where := cluster.CombineDeleteWheres(bound)
	count := fmt.Sprintf(`SELECT COUNT(*), COUNT(*) FILTER (WHERE NOT COALESCE((%s), false)) FROM %s`, where, source)
	if err := h.db.DB().QueryRowContext(ctx, count).Scan(&before, &after); err != nil {
		return cluster.DeleteRewriteResult{}, fmt.Errorf("count rows matching DELETE records: %w", err)
	}
	res := cluster.DeleteRewriteResult{Matched: before - after, Left: after}
	if res.Matched == 0 || after == 0 {
		return res, nil
	}
	_, newRel, err := h.rewriteLocalFile(ctx, queryPath, relativePath, where, before, after)
	if err != nil {
		return cluster.DeleteRewriteResult{}, err
	}
	size, sha, err := fileMetadata(filepath.Join(filepath.Dir(queryPath), filepath.Base(newRel)))
	if err != nil {
		return cluster.DeleteRewriteResult{}, err
	}
	res.NewPath, res.Size, res.SHA256 = newRel, size, sha
	return res, nil
}

// waitLocalFiles waits for the files the manifest lists of the measurement to
// be on this node, where the DELETE scans. It returns the ones still missing
// when the caller allowed them (their rows are not deleted), or
// errUnreachableFiles.
// localFileWaiter waits until the manifest files of a measurement are on
// this node: the DELETE recorder (stream takeover) or the compaction commit
// side of the coordinator.
type localFileWaiter interface {
	WaitLocalFiles(ctx context.Context, database, measurement string, budget time.Duration, keep func(path string) bool) ([]string, error)
}

func (h *DeleteHandler) waitLocalFiles(ctx context.Context, w localFileWaiter, database, measurement string, allowUnreachable bool, window *deleteWindow, track *missingTracker) (missing []string, err error) {
	var keep func(string) bool
	if window != nil {
		keep = window.keeps
	}
	if !allowUnreachable || track == nil {
		missing, err = w.WaitLocalFiles(ctx, database, measurement, deleteLocalWait, keep)
		if err != nil {
			return nil, err
		}
		if len(missing) > 0 && !allowUnreachable {
			return missing, errUnreachableFiles
		}
		return missing, nil
	}
	// With allow_unreachable: one check at a time, so a file nothing is
	// delivering is given up after deleteGiveUpAfter instead of holding the
	// whole budget (#1426). A file given up earlier in the request ends no
	// wait of its own.
	deadline := time.Now().Add(deleteLocalWait)
	for {
		missing, err = w.WaitLocalFiles(ctx, database, measurement, 0, keep)
		if err != nil {
			return nil, err
		}
		if len(track.waitFor(missing, time.Now())) == 0 || !time.Now().Before(deadline) {
			return track.withGivenUp(missing, keep), nil
		}
		select {
		case <-ctx.Done():
			return track.withGivenUp(missing, keep), ctx.Err()
		case <-time.After(250 * time.Millisecond):
		}
	}
}

var errUnreachableFiles = errors.New("files the cluster manifest lists are not on this node yet")

// deleteSeenStamper and deleteWithdrawer are the registration outbox's
// DELETE-record side (#1207 d1).
type deleteSeenStamper interface {
	SetDeleteSeen(path string, record uint64)
}

type deleteWithdrawer interface {
	WithdrawForDelete(ctx context.Context, path string, record uint64) (bool, cluster.ReplaceOutcome, error)
}
