# Arc v2027.04.1 Release Notes

> **Status:** Planned — April 2027 release.

## Change: in a container, DuckDB leaves more memory outside its budget ([#1367](https://github.com/Basekick-Labs/arc/issues/1367))

With `database.memory_limit` unset and a container (cgroup v1 or v2) memory
limit `L`, Arc now sets DuckDB's memory limit to `L` minus a reserve of
`max(1.5 GiB, 20% of L)`, never below half of `L`. Before, DuckDB took 80% of
`L` itself. On a cluster reader in a 3 GiB container on local storage, the
memory outside DuckDB's own accounting reached about 1.1 GiB (mostly native
memory DuckDB does not count; the Go runtime was under 0.2 GiB of it), while
80% left 0.6 GiB for it.

| Container limit | DuckDB before | DuckDB now |
|---|---|---|
| 1 GiB | 0.8 GiB | 0.5 GiB |
| 2 GiB | 1.6 GiB | 1.0 GiB |
| 3 GiB | 2.4 GiB | 1.5 GiB |
| 4 GiB | 3.2 GiB | 2.5 GiB |
| 6 GiB | 4.8 GiB | 4.5 GiB |
| 7.5 GiB and larger | 80% | 80% |

`L` is the limit Arc reads: `memory.high` when it is set below `memory.max`
(Kubernetes memory QoS), so such a pod can change even above 7.5 GiB.

- **It is headroom, not a bound.** DuckDB's limit is a budget for its buffer
  manager; the memory outside it kept growing slowly in our runs. Below 3 GiB
  the reserve is half the container, so under 1.5 GiB, and below about
  2.2 GiB it is less than the 1.1 GiB we measured outside DuckDB, so give
  readers at least 3 GiB or set the limit yourself. The
  example manifest in `deploy/kubernetes/` sets 2Gi. The reserve was measured
  at 3 GiB; the 3–7.5 GiB rows are extrapolated.
- **Object storage with the external file cache on is not fixed.** With
  `database.external_file_cache` on (the default on a node that can read S3,
  GCS or Azure), memory outside DuckDB's accounting kept growing in our runs,
  and a lower limit only delayed the kill. That stays open on #1367.
- **Not covered by the reserve:** compaction subprocesses on a node that runs
  compaction (their limits are unchanged), a writer's ingest buffer
  (`ingest.max_buffered_bytes`, half the container by default), the 1 GiB
  instance a re-home uses, and the private instance a wide-file delete
  rewrite uses (half of DuckDB's limit).
- **Without a container memory limit nothing changes:** DuckDB uses 80% of
  host memory.
- **An explicit `database.memory_limit` is used as is.** An empty value counts
  as unset. To keep the previous budgets in a container, set both keys in
  bytes: `database.memory_limit` to 80% of the limit (`2576980377B` for
  3 GiB; `GB` is 10^9 bytes in DuckDB, and percentages are rejected), and
  `compaction.memory_limit` to the value the "Compaction enabled" startup line
  now shows. An explicit `database.memory_limit` also changes compaction's
  automatic value: it becomes that limit divided by
  `compaction.max_concurrent`.
- **Performance:** containers under 7.5 GiB give DuckDB less memory (0.9 GiB
  less at 3 GiB, 0.7 at 4 GiB, 0.3 at 6 GiB), so large queries spill to disk
  sooner. A DELETE that rewrites a wide file compares its working set with
  half of DuckDB's limit, so more of those rewrites run in the slower
  single-threaded private instance, with a smaller budget.
- The "Initializing DuckDB" startup line has a new field,
  `memory_limit_from_cgroup_bytes`: the container limit when the memory limit
  is this default, 0 otherwise.

Contributed by [@efegokdemir](https://github.com/efegokdemir) in
[#1369](https://github.com/Basekick-Labs/arc/pull/1369), reworked from a
percentage to a fixed reserve after measurement.
