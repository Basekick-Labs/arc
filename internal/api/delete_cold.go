package api

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"slices"
	"sort"
	"strings"

	"github.com/basekick-labs/arc/internal/cluster/raft"
	sqlutil "github.com/basekick-labs/arc/internal/sql"
	"github.com/basekick-labs/arc/internal/storage"
	"github.com/basekick-labs/arc/internal/tiering"
)

// A row DELETE and the cold tier (#1350). Files tiering moved to cold storage
// keep their hot path, are no longer in the hot listing nor (on a cluster) in
// the manifest, and queries read them through the cold glob. A DELETE reaches
// them this far:
//
//   - a cold file whose rows ALL match is deleted, object first and then this
//     node's row, as retention deletes cold files (retention_cold.go);
//   - a cold file with only SOME matching rows is left as it is and reported
//     (207, cold_files): rewriting part of a cold file is not supported. Cold
//     storage has none of what makes a hot rewrite safe (the read exclusion of
//     the old file, the journal, the manifest swap), so every node would count
//     the kept rows twice while it ran.
//
// Candidates come from listing the cold prefix, not from tier rows: queries
// read every object under the cold glob once a node has any cold row for the
// measurement, so an object without a row here is still read.

// coldPartialWhy says why a cold file with matching rows was left.
const coldPartialWhy = "are in cold storage and only some of their rows match; a DELETE removes a cold file only when every row in it matches, and does not rewrite part of one"

// coldHotCopyWhy says why a cold file with matching rows was left because its
// hot copy is still there.
const coldHotCopyWhy = "are in cold storage while a copy is still in hot storage and were left as they are; a retry handles them once the move completes (a copy a policy change left in cold storage stays until the hot-only cleanup removes it, or until the file is moved again under the new policy)"

// deleteColdTier is what a DELETE needs from tiering. *tiering.Manager.
type deleteColdTier interface {
	// ColdBackend is nil when this node has no usable cold tier.
	ColdBackend() storage.Backend
	// ColdConfigured: cold storage is enabled in this node's configuration,
	// whether or not its backend could be built.
	ColdConfigured() bool
	ColdFilesForMeasurement(ctx context.Context, database, measurement string) ([]tiering.FileMetadata, error)
	RetireColdRows(ctx context.Context, paths []string) (int, error)
	RevertColdRowToHot(ctx context.Context, path string) error
	// NotifyColdFilesRemoved tells tiering's listeners (query caches, the Iceberg export's
	// cold listing, #939) that cold objects are gone.
	NotifyColdFilesRemoved(paths []string)
}

// coldRemovalGuard is implemented by *tiering.Manager: a run that deletes
// cold objects before retiring their rows brackets itself, so the cold
// sync's missing-object check does not count rows it is about to retire
// (#1551).
type coldRemovalGuard interface {
	BeginColdRemoval()
	EndColdRemoval()
}

// beginColdRemoval begins a bracket on tier when it supports one and returns
// its end.
func beginColdRemoval(tier any) func() {
	g, ok := tier.(coldRemovalGuard)
	if !ok {
		return func() {}
	}
	g.BeginColdRemoval()
	return g.EndColdRemoval
}

// coldFile is one cold object a DELETE counted.
type coldFile struct {
	path      string // storage key (the hot path the file had)
	queryPath string
	size      int64
	total     int64
	remaining int64 // rows the clause does not match (NULL included)
}

func (f coldFile) matched() int64 { return f.total - f.remaining }

// coldPass is what a DELETE found in cold storage for one measurement.
type coldPass struct {
	backend storage.Backend
	// whole: every row matches. Deleted by run (not in a dry run).
	whole []coldFile
	// partial: some rows match; left and reported.
	partial []coldFile
	// hotCopy: matching rows, but a hot copy of the file exists (a move not
	// finished, or a leftover): the hot side decides, the cold copy is left.
	hotCopy []coldFile
	// donor is the files a file that cannot bind the clause alone is counted
	// with (countInChunks).
	donor []coldFile
	// failed: objects whose rows could not be counted, or deleted.
	failed []string
	// missingRows: tier rows of this measurement whose object the listing
	// does not show (checked again before anything is done with them).
	missingRows []string
	// notExamined says why cold storage was not looked at, "" when it was or
	// when this node has no cold storage configured.
	notExamined string
	// After run:
	deleted     []string
	deletedRows int64
	// rehomed counts the failed files a re-home job in flight owns (#1825).
	rehomed int
}

// liveDonor is the donor less the files this run deleted.
func (c *coldPass) liveDonor() []coldFile {
	gone := make(map[string]bool, len(c.deleted))
	for _, p := range c.deleted {
		gone[p] = true
	}
	out := make([]coldFile, 0, len(c.donor))
	for _, f := range c.donor {
		if !gone[f.path] {
			out = append(out, f)
		}
	}
	return out
}

// wholeRows is the rows a run would delete from cold storage.
func (c *coldPass) wholeRows() int64 {
	if c == nil {
		return 0
	}
	var n int64
	for _, f := range c.whole {
		n += f.matched()
	}
	return n
}

// partialRows is the matching rows a DELETE leaves in cold storage.
func (c *coldPass) partialRows() int64 {
	if c == nil {
		return 0
	}
	var n int64
	for _, f := range c.partial {
		n += f.matched()
	}
	return n
}

// matters reports anything the response must carry.
func (c *coldPass) matters() bool {
	return c != nil && (len(c.whole) > 0 || len(c.partial) > 0 || len(c.hotCopy) > 0 ||
		len(c.failed) > 0 || len(c.missingRows) > 0 || c.notExamined != "")
}

// scanCold finds the cold files of database/measurement holding rows that
// match where. nil when this node has no cold storage configured. Errors that
// make cold storage unreadable are reported in notExamined, never as "no
// match": the caller answers 207 rather than 200 for them.
//
// window limits the count to the files the WHERE's time range can touch
// (delete_window.go); nil counts them all.
func (h *DeleteHandler) scanCold(ctx context.Context, database, measurement, where string, window *deleteWindow) *coldPass {
	tier := h.coldTier
	if tier == nil || !tier.ColdConfigured() {
		return nil
	}
	c := &coldPass{backend: tier.ColdBackend()}
	if c.backend == nil {
		c.notExamined = "cold storage is enabled but not usable on this node"
		return c
	}
	lister, ok := c.backend.(storage.ObjectLister)
	if !ok {
		c.notExamined = "the cold storage backend cannot list its objects"
		return c
	}
	prefix := database + "/" + measurement + "/"
	objects, err := lister.ListObjects(ctx, prefix)
	if err != nil {
		c.notExamined = "listing cold storage failed: " + err.Error()
		return c
	}
	// The raw hot listing, not the scan set: a file still in hot storage is
	// the hot side's, whatever the scan made of it (#1350 review B2).
	hotList, err := h.storage.List(ctx, prefix)
	if err != nil {
		c.notExamined = "listing hot storage to compare failed: " + err.Error()
		return c
	}
	inHot := make(map[string]bool, len(hotList))
	for _, p := range hotList {
		inHot[p] = true
	}

	listed := make(map[string]bool, len(objects))
	var files []coldFile
	for _, o := range objects {
		if !strings.HasSuffix(strings.ToLower(o.Path), ".parquet") {
			continue
		}
		if first, _, _ := strings.Cut(o.Path, "/"); storage.IsReservedRootDir(first) {
			continue
		}
		// Listed whatever the window: missingRows below is the cold rows
		// whose object is not here, and an object outside the window is.
		listed[o.Path] = true
		if !window.keeps(o.Path) {
			continue
		}
		qp, err := readParquetPath(c.backend, o.Path)
		if err != nil {
			c.failed = append(c.failed, o.Path)
			continue
		}
		files = append(files, coldFile{path: o.Path, queryPath: qp, size: o.Size})
	}

	counted, donor, failed, err := h.countCold(ctx, files, where)
	if err != nil {
		c.notExamined = "counting cold files failed: " + err.Error()
		return c
	}
	c.donor = donor
	c.failed = append(c.failed, failed...)
	for _, f := range counted {
		if f.matched() <= 0 {
			continue
		}
		hot := inHot[f.path]
		if !hot && h.coordinator != nil {
			// A manifest entry is a hot file the cluster still lists, here
			// or on a peer that may pull it back.
			if e, ok := h.coordinator.GetFileEntry(f.path); ok && e != nil {
				hot = raft.HotTier(e.Tier)
			}
		}
		switch {
		case hot:
			c.hotCopy = append(c.hotCopy, f)
		case f.remaining == 0:
			c.whole = append(c.whole, f)
		default:
			c.partial = append(c.partial, f)
		}
	}

	// Rows whose object is gone (#1350 review M2): on the primary the cold
	// sync never retires them (only a reader's does, #1563), so a DELETE that
	// looked would otherwise stat them on every run.
	rows, err := tier.ColdFilesForMeasurement(ctx, database, measurement)
	if err != nil {
		h.logger.Debug().Err(err).Msg("Could not read cold rows to find ones whose object is gone")
	}
	for _, r := range rows {
		if !listed[r.Path] {
			c.missingRows = append(c.missingRows, r.Path)
		}
	}
	return c
}

// countCold counts each file's rows and the rows where does not match, in
// chunks (countInChunks), with union_by_name. A file that cannot bind the
// clause on its own (an older file without a column it names, or with the
// column at another type) is counted with a schema donor, as one query over
// every file would have read it. It returns the donor, for the recount
// before a delete. A file that fails otherwise is returned in failed, never
// skipped as "no match"; err is a count that could not run at all.
func (h *DeleteHandler) countCold(ctx context.Context, files []coldFile, where string) ([]coldFile, []coldFile, []string, error) {
	var failed []string
	db, release, err := h.countConn(ctx)
	if err != nil {
		return nil, nil, nil, err
	}
	defer release()
	count := func(ctx context.Context, idx []int) (map[int]coldFile, error) {
		chunk := make([]coldFile, len(idx))
		for n, i := range idx {
			chunk[n] = files[i]
		}
		got, err := countColdChunk(ctx, db, chunk, where)
		if err != nil {
			return nil, err
		}
		out := make(map[int]coldFile, len(got))
		for _, g := range got {
			for _, i := range idx {
				if files[i].path == g.path {
					out[i] = g
					break
				}
			}
		}
		return out, nil
	}
	fail := func(i int, err error) error {
		h.logger.Warn().Err(err).Str("file", files[i].path).Msg("Could not count the rows of a cold file; it is reported as failed")
		failed = append(failed, files[i].path)
		return nil
	}
	got, donorIdx, err := countInChunks(ctx, len(files), func(i int) string { return files[i].path }, count, fail)
	if err != nil {
		return nil, nil, failed, err
	}
	donor := make([]coldFile, len(donorIdx))
	for n, i := range donorIdx {
		donor[n] = files[i]
	}
	out := make([]coldFile, 0, len(got))
	for i := range files {
		if g, ok := got[i]; ok {
			out = append(out, g)
		}
	}
	return out, donor, failed, nil
}

// coldQueryer is what countColdChunk reads with: the DELETE's counting
// connection (countConn), or the pool.
type coldQueryer interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

func countColdChunk(ctx context.Context, db coldQueryer, files []coldFile, where string) ([]coldFile, error) {
	if len(files) == 0 {
		return nil, nil
	}
	var list strings.Builder
	list.WriteString("[")
	byQuery := make(map[string]int, len(files))
	for i, f := range files {
		if i > 0 {
			list.WriteString(", ")
		}
		list.WriteString(sqlutil.QuoteStringLiteral(f.queryPath))
		byQuery[f.queryPath] = i
	}
	list.WriteString("]")
	// The same shape as the hot rewrite's count: a row the clause cannot
	// decide is not matched, so it is kept.
	source := sqlutil.ReadParquet(list.String(), "filename=true", "union_by_name=true")
	where, err := bindKeywordColumns(ctx, db, source, where)
	if err != nil {
		return nil, err
	}
	query := fmt.Sprintf(`
		SELECT filename, COUNT(*) AS total, COUNT(*) FILTER (WHERE NOT COALESCE((%s), false)) AS remaining
		FROM %s
		GROUP BY filename`,
		where, source)
	rows, err := db.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]coldFile, 0, len(files))
	for rows.Next() {
		var name string
		var total, remaining int64
		if err := rows.Scan(&name, &total, &remaining); err != nil {
			return nil, err
		}
		i, ok := byQuery[name]
		if !ok {
			// DuckDB may hand back another spelling of the path.
			for qp, j := range byQuery {
				if strings.HasSuffix(name, filepath.Base(qp)) {
					i, ok = j, true
					break
				}
			}
		}
		if !ok {
			return nil, fmt.Errorf("cold count returned an unknown file %q", name)
		}
		f := files[i]
		f.total, f.remaining = total, remaining
		out = append(out, f)
	}
	return out, rows.Err()
}

// run deletes the cold files whose rows all match, under the caller's
// rewriteMu. Each is counted again and checked at its listed size first (the
// count and the delete are not atomic, and an object at the same key could
// have been replaced, by a restore say): one that no longer matches whole is
// reported instead. Object first, then the row: a failure in between leaves a
// row for a missing object, which the next DELETE or retention run retires.
func (h *DeleteHandler) runCold(ctx context.Context, c *coldPass, where string) {
	if c == nil || c.backend == nil {
		return
	}
	defer beginColdRemoval(h.coldTier)()
	var retire []string
	for _, f := range c.whole {
		if ctx.Err() != nil {
			c.failed = append(c.failed, f.path)
			continue
		}
		// Asked now, under the rewrite lock this runs in, not at the scan:
		// a re-home job (#1825) takes ownership first and then checks its
		// file under the same lock, so one of the two sees the other.
		if h.rehomeOwns != nil && h.rehomeOwns(f.path) {
			h.logger.Info().Str("file", f.path).Msg("DELETE leaves a cold file a re-home job in flight owns; retry once the job has ended (GET /api/v1/rehome)")
			c.failed = append(c.failed, f.path)
			c.rehomed++
			continue
		}
		size, err := c.backend.StatFile(ctx, f.path)
		switch {
		case err != nil:
			c.failed = append(c.failed, f.path)
			continue
		case size < 0:
			// Gone already (another DELETE, retention): not this run's rows.
			retire = append(retire, f.path)
			continue
		case size != f.size:
			h.logger.Warn().Str("file", f.path).Int64("listed", f.size).Int64("now", size).
				Msg("Cold file changed between the count and the delete; left as it is")
			c.failed = append(c.failed, f.path)
			continue
		}
		again, err := countColdChunk(ctx, h.db.DB(), []coldFile{f}, where)
		if isBinderErr(err) {
			// Counted with the donor at the scan: counted with it again,
			// less the donor files this run has deleted already.
			if donor := c.liveDonor(); len(donor) > 0 {
				again, err = countColdChunk(ctx, h.db.DB(), append([]coldFile{f}, donor...), where)
			}
		}
		var g coldFile
		found := false
		for _, a := range again {
			if a.path == f.path {
				g, found = a, true
			}
		}
		if err != nil || !found {
			c.failed = append(c.failed, f.path)
			continue
		}
		if g.remaining != 0 || g.total == 0 {
			if g.matched() > 0 {
				c.partial = append(c.partial, g)
			}
			continue
		}
		// Receipt first (#1666): a cold copy of a spoke file was marked
		// compacted when it migrated; with every row deleted nothing survives.
		if err := h.markReceipt(ctx, f.path, true); err != nil {
			h.logger.Error().Err(err).Str("file", f.path).Msg("Could not mark the edge-sync receipt of a cold file; left as it is")
			c.failed = append(c.failed, f.path)
			continue
		}
		if err := c.backend.Delete(ctx, f.path); err != nil {
			// A delete can fail after the object went (a timed-out response).
			if after, serr := c.backend.StatFile(ctx, f.path); serr != nil || after >= 0 {
				h.logger.Error().Err(err).Str("file", f.path).Msg("Failed to delete a cold file whose rows all match")
				c.failed = append(c.failed, f.path)
				continue
			}
		}
		h.logger.Info().Str("file", f.path).Int64("rows", f.total).Msg("Deleted a cold file whose rows all match the DELETE")
		c.deleted = append(c.deleted, f.path)
		c.deletedRows += f.total
		retire = append(retire, f.path)
	}
	// Rows whose object the listing did not show: checked again now, as
	// retention checks at the moment it acts (#1350 review H1). A migration
	// may have copied the object since the listing; its row must stay. Then
	// pointed back at a hot copy that still exists, or retired.
	var reverted []string
	for _, p := range c.missingRows {
		if ctx.Err() != nil {
			break
		}
		if h.rehomeOwns != nil && h.rehomeOwns(p) {
			continue // the job retires or keeps its own file's row
		}
		coldSize, err := c.backend.StatFile(ctx, p)
		if err != nil || coldSize >= 0 {
			continue
		}
		hotSize, err := h.storage.StatFile(ctx, p)
		switch {
		case err != nil:
			continue
		case hotSize >= 0:
			if err := h.coldTier.RevertColdRowToHot(context.WithoutCancel(ctx), p); err != nil {
				h.logger.Warn().Err(err).Str("file", p).Msg("Could not point a cold row whose object is gone back at its hot copy")
			} else {
				reverted = append(reverted, p)
			}
		default:
			retire = append(retire, p)
		}
	}
	if len(retire) > 0 {
		// Detached: the objects are gone whatever happens to the request.
		if n, err := h.coldTier.RetireColdRows(context.WithoutCancel(ctx), retire); err != nil {
			h.logger.Warn().Err(err).Int("removed", n).Int("rows", len(retire)).
				Msg("Failed to retire cold tier rows; the next DELETE or retention run retires them")
		}
	}
	// Every cold object now gone: deleted, already missing (retired), or
	// missing under a row pointed back at hot. A cached cold listing, here
	// or on a cluster's Iceberg exporter, can still name any of them (#1728).
	// retire holds the deleted ones too.
	if gone := append(append([]string(nil), retire...), reverted...); len(gone) > 0 {
		h.coldTier.NotifyColdFilesRemoved(gone)
	}
}

// coldBases is the base names of files, sorted.
func coldBases(files []coldFile) []string {
	out := make([]string, 0, len(files))
	for _, f := range files {
		out = append(out, filepath.Base(f.path))
	}
	sort.Strings(out)
	return out
}

func baseNames(paths []string) []string {
	out := make([]string, 0, len(paths))
	for _, p := range paths {
		out = append(out, filepath.Base(p))
	}
	sort.Strings(out)
	return out
}

// applyCold adds what the cold pass did (or, in a dry run, would do) to a
// response, and reports whether it must be a 207: a matching row that stays
// in cold storage, or cold storage that could not be looked at. Partial rows
// are never in deleted_count.
func (c *coldPass) applyCold(resp *DeleteResponse, dryRun bool) bool {
	if c == nil {
		return false
	}
	if dryRun {
		resp.DeletedCount += c.wholeRows()
		resp.ColdDeletedFiles = coldBases(c.whole)
	} else {
		resp.DeletedCount += c.deletedRows
		resp.ColdDeletedFiles = baseNames(c.deleted)
	}
	// A file with a hot copy is the hot side's: already counted (and, when
	// refused, reported) there.
	resp.AffectedFiles += len(resp.ColdDeletedFiles) + len(c.partial)
	resp.ColdFiles = coldBases(c.partial)
	resp.ColdRowsNotDeleted = c.partialRows()
	resp.ColdNotExamined = c.notExamined

	var why []string
	if n := len(c.partial); n > 0 {
		why = append(why, fmt.Sprintf("%d rows in %d files %s", c.partialRows(), n, coldPartialWhy))
	}
	if n := len(c.hotCopy); n > 0 {
		why = append(why, fmt.Sprintf("%d cold files %s", n, coldHotCopyWhy))
	}
	if n := len(c.failed) - c.rehomed; n > 0 {
		why = append(why, fmt.Sprintf("%d cold files could not be read or deleted and were left as they are", n))
	}
	if c.rehomed > 0 {
		why = append(why, fmt.Sprintf("%d cold files are being re-homed and were left as they are; retry for those once the job has ended, GET /api/v1/rehome", c.rehomed))
	}
	if c.notExamined != "" {
		why = append(why, "cold storage was not examined: "+c.notExamined+"; rows in it may still match")
	}
	if len(why) == 0 {
		return false
	}
	report := !dryRun || c.notExamined != "" || len(c.failed) > 0
	if !report {
		// A dry run's partial and hot-copy matches are in cold_files and
		// cold_rows_not_deleted; nothing failed.
		return false
	}
	if !dryRun {
		resp.FailedFiles = append(resp.FailedFiles, coldBases(c.partial)...)
		for _, b := range coldBases(c.hotCopy) {
			if !slices.Contains(resp.FailedFiles, b) {
				resp.FailedFiles = append(resp.FailedFiles, b)
			}
		}
		resp.FailedFiles = append(resp.FailedFiles, baseNames(c.failed)...)
	}
	resp.Success = false
	msg := "Cold storage: " + strings.Join(why, "; ")
	if resp.Error != "" {
		resp.Error += "; " + msg
	} else {
		resp.Error = msg
	}
	return true
}

var _ deleteColdTier = (*tiering.Manager)(nil)
