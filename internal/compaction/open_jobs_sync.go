package compaction

import (
	"context"
	"errors"
	"sort"
	"time"

	"github.com/basekick-labs/arc/internal/metrics"
	"github.com/basekick-labs/arc/internal/storage"
)

// openJobsPending is what a pass over the crash-recovery manifests could not
// read: manifest path -> the database its path names, and whether the
// listing itself failed.
type openJobsPending struct {
	paths      map[string]string
	listFailed bool
	lastErr    error
}

func (p openJobsPending) empty() bool { return !p.listFailed && len(p.paths) == 0 }

// count is the gauge value: the unreadable manifests, or 1 while the listing
// fails (how many it would name is unknown).
func (p openJobsPending) count() int64 {
	if p.listFailed {
		return 1
	}
	return int64(len(p.paths))
}

// Retry pacing; variables so tests can shorten them.
var (
	// openJobsAttemptTimeout bounds one pass in the background: a read that
	// never answers must not stall the resolver (the S3 client sets no
	// overall request timeout).
	openJobsAttemptTimeout = 30 * time.Second
	// openJobsStartupRetryBudget bounds the retries SyncOpenJobs makes after
	// its first pass. It delays startup (the HTTP server starts after it), so
	// it is short; what is still unreadable then is left to ResolveOpenJobs.
	openJobsStartupRetryBudget = 8 * time.Second
	openJobsStartupBackoff     = 250 * time.Millisecond
	openJobsStartupBackoffMax  = 2 * time.Second
	openJobsResolveBackoff     = 2 * time.Second
	openJobsResolveBackoffMax  = 60 * time.Second
)

// SyncOpenJobs seeds OpenJobs from the crash-recovery manifests in storage
// before queries are served: each one records a legacy job whose output and
// inputs may both be in storage, which reads must count once. Nothing else
// adds such a job later (each cycle's recovery completes it, but the first
// cycle can be an hour away, a day with only the daily tier, or never on a
// node that runs no cycles).
//
// A manifest that cannot be read is therefore not skipped (#2043): a missing
// one is a job that is over and an unparseable one names nothing to read, but
// any other failure (throttling, a timeout, expired credentials at boot) says
// nothing about the job. It is retried briefly here, and what is still
// unreadable is recorded: OpenJobs reports its database open, and
// ResolveOpenJobs keeps retrying it. SyncOpenJobs reports whether everything
// was read.
func (m *Manager) SyncOpenJobs(ctx context.Context) bool {
	if m == nil || m.ManifestManager == nil {
		return true
	}
	pending := m.openJobsPass(ctx, openJobsPending{listFailed: true})
	if !pending.empty() {
		retryCtx, cancel := context.WithTimeout(ctx, openJobsStartupRetryBudget)
		pending = m.retryOpenJobs(retryCtx, pending, openJobsStartupBackoff, openJobsStartupBackoffMax, nil)
		cancel()
	}
	m.setOpenJobsPending(pending)
	if pending.empty() {
		return true
	}
	paths := sortedKeys(pending.paths)
	shown := paths
	if len(shown) > 10 {
		shown = shown[:10]
	}
	m.logger.Error().Err(pending.lastErr).
		Bool("listing_failed", pending.listFailed).
		Int("unreadable_manifests", len(paths)).
		Strs("manifests", shown).
		Msg("Could not read every compaction crash-recovery manifest at startup. Each one records a compaction interrupted between writing its output and deleting its inputs; until it is read, queries over its database may count those rows twice, and a continuous query over them in that window stores the doubled result. Retrying in the background; arc_compaction_open_jobs_unresolved reports how many remain")
	return false
}

// ResolveOpenJobs retries what SyncOpenJobs could not read until all of it
// is read, ctx is cancelled, or compaction is shutting down. Start it in its
// own goroutine when SyncOpenJobs returns false.
func (m *Manager) ResolveOpenJobs(ctx context.Context) {
	if m == nil || m.ManifestManager == nil {
		return
	}
	pending := m.openJobsPending
	if pending.empty() {
		return
	}
	attempts := 0
	pending = m.retryOpenJobs(ctx, pending, openJobsResolveBackoff, openJobsResolveBackoffMax, func(p openJobsPending) {
		attempts++
		m.setOpenJobsPending(p)
		if !p.empty() && attempts%10 == 0 {
			m.logger.Warn().Err(p.lastErr).Int("attempts", attempts).
				Bool("listing_failed", p.listFailed).Int("unreadable_manifests", len(p.paths)).
				Msg("Compaction crash-recovery manifests are still unreadable; queries over their databases may count an interrupted compaction's rows twice until they are read")
		}
	})
	m.setOpenJobsPending(pending)
	if pending.empty() {
		m.logger.Info().Int("attempts", attempts).
			Msg("Read every compaction crash-recovery manifest; reads now count each interrupted compaction's rows once")
	}
}

// retryOpenJobs repeats openJobsPass over pending with exponential backoff
// until nothing is pending, ctx is done or compaction is stopping. after,
// when set, sees the result of each attempt.
func (m *Manager) retryOpenJobs(ctx context.Context, pending openJobsPending, backoff, maxBackoff time.Duration, after func(openJobsPending)) openJobsPending {
	for !pending.empty() && !m.Stopping() {
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return pending
		case <-timer.C:
		}
		attemptCtx, cancel := context.WithTimeout(ctx, openJobsAttemptTimeout)
		pending = m.openJobsPass(attemptCtx, pending)
		cancel()
		if after != nil {
			after(pending)
		}
		if backoff *= 2; backoff > maxBackoff {
			backoff = maxBackoff
		}
	}
	return pending
}

// openJobsPass reads the manifests pending names (all of them, after a
// listing, when the listing is what failed), adopts the jobs it can read and
// returns what is still unreadable. A manifest that is gone or unparseable is
// done with. A manifest not attempted because ctx ended stays pending.
func (m *Manager) openJobsPass(ctx context.Context, pending openJobsPending) openJobsPending {
	paths := sortedKeys(pending.paths)
	if pending.listFailed {
		listed, err := m.ManifestManager.ListManifests(ctx)
		if err != nil {
			return openJobsPending{paths: pending.paths, listFailed: true, lastErr: err}
		}
		paths = listed
	}
	next := openJobsPending{paths: map[string]string{}}
	found := map[string]*Manifest{}
	for _, p := range paths {
		if err := ctx.Err(); err != nil {
			next.paths[p] = manifestPathDatabase(p)
			next.lastErr = err
			continue
		}
		man, err := m.ManifestManager.ReadManifest(ctx, p)
		switch {
		case err == nil:
			found[p] = man
		case storage.IsNotFound(err), errors.Is(err, ErrManifestUnparseable):
			// Over, or nothing to read: recovery parks an unparseable one.
		default:
			next.paths[p] = manifestPathDatabase(p)
			next.lastErr = err
		}
	}
	for _, out := range m.OpenJobs.adopt(found) {
		// Read, then recovery completed the job before the adoption: drop
		// the entry now rather than at a prune this node may never run.
		m.OpenJobs.dropIfManifestGone(ctx, out)
	}
	return next
}

func (m *Manager) setOpenJobsPending(p openJobsPending) {
	m.openJobsPending = p
	m.OpenJobs.setUnresolved(p.paths, p.listFailed)
	metrics.Get().SetCompactionOpenJobsUnresolved(p.count())
}

func sortedKeys(m map[string]string) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
