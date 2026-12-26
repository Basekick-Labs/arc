# Ingest: refuse NUL in tag and field names: plan (measurements first)

> **Status:** PLAN, adversarially reviewed: **BUILD WITH CHANGES** (verdict and resolutions in §11).
> Implemented on this branch.
> Sections below are revised to the resolved design. Branch `fix/ingest-nul-names`, based on
> `origin/main` @ `337885cd`.
> `docs/progress/` is gitignored. This file is force-added (`git add -f`) because the tech lead
> asked for the plan to be committed, following the precedent of `2026-09-12-duckdb-sandbox-scoping.md`.

## 0. Why

- A NUL byte in a Parquet column name crashes the arcx engine path. That is being fixed separately on
  the arcx side as **arcX nul-1**.
- **arcx ships nowhere yet.** No release builds the `arcx_engine` tag, so today the crash can only
  happen on dev builds. The ingest gap matters the moment arcx ships: any tenant with a write token
  could create a column that crashes the engine for everyone who queries that measurement. The
  registry anchor lists the column first in every query of the measurement.
- **Such names misbehave on DuckDB today, whatever happens to arcx.** DuckDB hands result column names
  out through C strings (the Arrow C Data Interface), so a name is cut at its first NUL. `a\0b` comes
  back as `a`, and `time\0x` comes back as a **second `time` column**. Measured below.
- A review found that `ingest.ColumnNameProblem` and the line-protocol lexer accept NUL. The probes
  below confirm it, and show that every live ingest path accepts it, not only line protocol.
- **Framing (adversarial M3): this slice is ingest hygiene, not arcx's safety boundary.** NUL names
  still reach engines after it ships, from four sources: existing files, replay of entries
  acknowledged before the upgrade (§4E), the file-borne paths (§4C), and writes accepted by a
  not-yet-upgraded writer. A reader forwards the raw request before any filter runs
  (`msgpack.go:211` forwards; the filter is at `:430`), so the refusal takes effect only once every
  writer runs this release. **arcX nul-1 is required before arcx ships, regardless of this slice.**

## 1. Method

- Stock binary: `go build -tags=duckdb_arrow ./cmd/arc` from this worktree. `make build` uses the same
  tag, and an untagged build refuses to start.
- Run from `scratchpad/arcrun3/run1` on a fresh data dir with `ARC_AUTH_ENABLED=false
  ARC_SERVER_PORT=18093 ARC_TELEMETRY_ENABLED=false ARC_DELETE_ENABLED=true
  ARC_INGEST_MAX_BUFFER_AGE_MS=200`. For the compaction run it was restarted with
  `ARC_COMPACTION_HOURLY_MIN_FILES=2`. Local storage, OSS standalone, `query.stable_schema=true` (the
  default).
- Queries used the bare measurement plus the `x-arc-database` header, on the JSON
  (`/api/v1/query`), msgpack (`/api/v1/query/msgpack`) and Arrow IPC (`/api/v1/query/arrow`) routes.
  Stored names were read from Parquet footers with pyarrow.
- Characters probed: NUL `\x00`, `\x01`, `\t`, `\n`, `\x1f`, DEL `\x7f`, each inside a name (`a<c>b`).
  Collision shapes were also probed: `time\0x`, `host\0x` (next to a `host` tag), and `f\0` (next to a
  field `f`).
- **Disclosures:**
  - The first ingest probe ran twice: a client-side header error on `\n` cut the first run short. That
    is why many probe measurements hold two files.
  - Compaction refuses any file created less than an hour ago. Its age comes from the timestamp in the
    file name, and `hourly_min_age_hours` is forced to be at least 1. To get candidates, I wrote rows
    3 hours in the past and then **renamed the files on disk** (`_20261226_07…` → `_20261226_03…`).
    File contents were unchanged. Standalone local storage has no manifest, so nothing else needed
    updating.
- Paths marked *by code* were traced in source, not run:
  - MQTT (it needs a broker);
  - continuous queries;
  - TLE: fixed column literals in `ingest/tle.go:509-572`;
  - edge-sync receive: `receiveFile` and `Receiver.Receive`, both read;
  - backup restore and bundle import. For these two, only a grep: no `ColumnNameProblem` or
    `FilterRecordNames` call in `internal/backup`, `internal/tiering` or `internal/iceberg`. Their
    copy code was not read.
- No timing was measured.

## 2. Measurements

### 2a. Which entries accept which names

`204`/`200` means accepted and stored. "verbatim" means the Parquet footer holds the exact bytes, and
so does the field-schema anchor `_schema/{db}/{m}.parquet`.

| Entry | db | measurement | tag | field | NUL | `\x01` | `\t` | `\n` | `\x1f` | `\x7f` |
|---|---|---|---|---|---|---|---|---|---|---|
| LP `/api/v1/write/line-protocol` | – | ✔ | | | **400** regex | 400 | 400 | not expressible (splits the line) | 400 | 400 |
| LP `/api/v1/write/line-protocol` | – | | ✔ | | **204, verbatim** | 204 | 204 | not expressible | 204 | 204 |
| LP `/api/v1/write/line-protocol` | – | | | ✔ | **204, verbatim** | 204 | 204 | not expressible | 204 | 204 |
| LP `/write?db=` (v1) | ✔ (`?db=pr%00obe`) | | | | **400** `isValidDatabaseName` | 400 | 400 | 400 | 400 | 400 |
| LP `/write` (v1) | | | | ✔ | **204, verbatim** | 204 | 204 | not expressible | 204 | 204 |
| LP `/api/v2/write` | | | | ✔ | **204, verbatim** | 204 | 204 | not expressible | 204 | 204 |
| msgpack row `/api/v1/write/msgpack` | header | | | | 400 from **fasthttp** (header parse) | fasthttp 400 | 400 `isValidDatabaseName` | client refuses to send | fasthttp 400 | fasthttp 400 |
| msgpack row | | ✔ | | | **400** regex | 400 | 400 | 400 | 400 | 400 |
| msgpack row | | | ✔ | | **204, verbatim** | 204 | 204 | **204, verbatim** | 204 | 204 |
| msgpack row | | | | ✔ | **204, verbatim** | 204 | 204 | **204, verbatim** | 204 | 204 |
| msgpack columnar | | | | ✔ | **204, verbatim** | 204 | 204 | **204, verbatim** | 204 | 204 |
| Prometheus RW `/api/v1/write/prometheus` | | | label | | **204, verbatim** | 204 | 204 | 204 | 204 | 204 |
| CSV import `/api/v1/import/csv` | | | | header | **200, verbatim** | 200 | 200 | 200 (quoted header) | 200 | 200 |
| Parquet import `/api/v1/import/parquet` | | | | column | **200, verbatim** | 200 | 200 | 200 | 200 | 200 |
| LP import `/api/v1/import/lp` | | | ✔ | ✔ | **200, verbatim** | 200 | 200 | not expressible | 200 | 200 |
| `POST /api/v1/databases` | ✔ | | | | **400** | 400 | 400 | – | – | 400 |
| MQTT payload key (*by code*) | | | | ✔ | accepted: `StripRecordNames` → `ColumnNameProblem` does not refuse NUL (`subscriber.go:659`) | same | same | same | same | same |
| MQTT topic-mapping `tag_name` (*by code*) | | | ✔ | | accepted at subscription create (`topic_mapping.go:263`) | same | same | same | same | same |
| MQTT db / measurement (*by code*) | ✔ | ✔ | | | refused: `isValidStorageSegment` / `isValidMeasurementSegment` | refused | refused | refused | refused | refused |
| Continuous query output (*adversarial probe*) | | | | ✔ | **Never reaches the filter as NUL.** DuckDB cuts result names at the NUL before Go sees them. A CQ over a source with fields `time\0x` and `a\0b`, and tag `host\0x` next to `host`, "completed" and wrote 3 records with output columns `[a, v, time, host]`. `time` held `time\0x`'s values, and `host` held `host\0x`'s value: **the real host values were lost** (the later duplicate overwrote the earlier one in `scanCQRecords`' map) | – | – | – | – | – |
| TLE `/api/v1/write/tle`, `/api/v1/import/tle` (*by code*) | – | regex | fixed schema | fixed schema | n/a | | | | | |
| Edge-sync `/api/v1/sync/file` (*by code*) | write token **plus** a registered spoke's HMAC secret | | file | file | **accepted**: `receiveFile` → `Receiver.Receive` checks path, size, offset and sha256, then streams the bytes to storage. I found no read of the Parquet schema in either function | same | same | same | same | same |
| Backup restore, bundle import (admin; *grep only*) | | | file | file | files restored or copied; no name check found by grep | | | | | |
| Edge-sync relay hub poll (`RelayPoller.Runner`, `relay_layout.go:91-104`; *by code*, scheduled) | | | file | file | imports relayed spoke files on a schedule; no name check | | | | | |
| Cluster file replication from an older writer (*by code*) | | | file | file | a reader pulls the writer's Parquet as is; an old writer still accepts NUL (M3) | | | | | |
| JSON ingest | – | – | – | – | **No such route.** The write routes are LP ×3, Prometheus, msgpack, TLE, the four imports, edge sync and bundle import (route grep over `internal/api`) | | | | | |
| Flight SQL DoPut | – | – | – | – | **Not an ingest path.** `DoPutPreparedStatementQuery` / `…Update` refuse every call (`flight_sql_prepared.go:260-264`) | | | | | |
| Schema rebuild `POST …/schema/rebuild` | | | | | Not an entry: it re-derives the anchor from footers. Over `time\0x` and NUL-tag measurements it answered `202 queued`, and the anchor was intact afterwards. No log line showed the rebuild finishing | | | | | |

**Takeaways:**
- **Database and measurement names are already safe everywhere.** Every path applies a
  letters/digits/`_`/`-` rule. Header-borne database names with control bytes are refused by fasthttp
  or the client before Arc's validator runs.
- **Tag and field names accept every control byte on every live path.** Of the NUL-bearing names
  stored during the probes, 24 are recorded in anchors across LP, msgpack, Prometheus and the imports.

### 2b. What the stored names do today (query, compaction, DELETE)

| Behaviour | NUL | `\x01` `\t` `\n` `\x1f` `\x7f` |
|---|---|---|
| Result header, JSON / msgpack / Arrow IPC | **Cut at the NUL**: `a\0b` → `a`. Collisions: `time\0x` → a **second `time`** (BIGINT) next to the real timestamp; `host\0x` → two `host`; `f\0` → two `f` | Verbatim. JSON escapes them (`\u0001`, `\t`, `\n`), msgpack keeps the bytes, Arrow keeps the bytes |
| Column order with `time\0x` | Real `time` first in both observed file orders, including a file where `time\0x` precedes `time`. The anchor is listed first and fixes the order. **With `stable_schema=false`, not measured** | – |
| Address the column in SQL | **Impossible.** Arc refuses NUL in SQL text ("SQL query must not contain a NUL byte"). The truncated spelling (`SELECT a`) is a Binder Error. Only reachable through `SELECT *` or a `COLUMNS(c -> …)` lambda | Works as a quoted identifier: `SELECT "a<TAB>b"`, `GROUP BY "a\x7fb"` |
| `DESCRIBE SELECT * FROM m` | Full name, with `\u0000` | Full name |
| `SELECT *` / aggregates on other columns | Work | Work |
| Hourly compaction | **Succeeds**, output names verbatim. **For a NUL tag**: "Failed to read tag metadata from parquet, skipping dedup", and exact-duplicate rows survive (`ctag_nul`: two identical rows in, two out) | Same dedup skip for a **tag** name with any of these bytes. Cause: `isValidIdentifier` (`compaction/dedup.go:157`) accepts only `[A-Za-z0-9_-]`, so a space or `.` in a tag skips dedup the same way. **Not specific to control bytes.** Field names: no effect |
| DELETE, file keeps survivors, **NUL tag**, uncompacted file | **Fails every time**: `207`, "Parser Error: unterminated quoted string". The row count is unchanged afterwards (3 before, 3 after), so the file is intact. `arc:tags` (`host,t\0g`) is interpolated into `KV_METADATA {…}` (`delete_rewrite_wide.go:216`), so the SQL is cut at the NUL. Isolated with a NUL-tag-only measurement (`deltag_nul`) | Works |
| DELETE, NUL tag, **compacted** file | Works: compacted output carries no `arc:tags` | Works |
| DELETE, NUL **field** only | Works. The survivors file keeps `a\0b` verbatim | Works, including `WHERE "a<TAB>b" = 2` |
| DELETE that removes every row of a file | Works (there is no survivors COPY) | Works |
| Field-schema anchor | Stored verbatim. `fieldschema.Clean` does not drop it. `GET …/schema` returns it escaped. No startup warning | Same |
| Daily compaction, `stable_schema=false`, cold tier, arcx | **Not measured** | Not measured |

**NUL as a delimiter inside Arc (by code).** `fieldschema.Fingerprint` (`merge.go:267`) hashes
`name 0x00 type 0x00` for each field, where the type is the Arrow type string (`int64`, `utf8`). With
NUL allowed in names, two different schemas can produce one fingerprint: one field named
`a\0int64\0b` of type `utf8` hashes the same as the two fields `a int64, b utf8`. The
fingerprint decides whether a stored anchor is stale (`registry.go:504`, `617`). The collision needs a
crafted name, but it is a second NUL-only defect in Arc's own code. `cluster/cq_policies.go:176` joins
CQ tag columns with `\x00` the same way.

## 3. Decision: refuse NUL only, not the other C0 bytes

**Every failure measured traces back to a C-string boundary, and only NUL is special at one.** The
boundaries are:
- DuckDB's result column names, exported through the Arrow C Data Interface;
- SQL text handed to DuckDB's C API: the DELETE `KV_METADATA` literal, and Arc's own refusal of NUL in
  SQL text;
- the arcx FFI;
- Arc's own `\x00`-delimited fingerprint.

`\x01`–`\x1f` and `\x7f` survived every boundary I measured:
- the JSON, msgpack and Arrow transcoders;
- DuckDB's binder, as quoted identifiers;
- DELETE, both the WHERE and the rewrite;
- hourly compaction;
- the schema endpoint.

The one shared effect, the compaction dedup skip on tag names, is caused by `isValidIdentifier`. It hits
spaces and dots just the same, so it is no argument specific to control bytes.

That puts NUL inside #1342's own principle ("a name Arc writes into a Parquet schema must be one it can
read back"). A NUL name cannot be read back under its own name. The other control bytes can.

**Rejected alternative: refuse all of C0 and DEL as hygiene.** It would match the database and
measurement rules, it would stop invisible look-alike names (`a\x01b` next to `ab`), and line-oriented
tools dislike `\t` and `\n`. It was rejected because it would turn writes that work today into
partial-write 400s with **no measured breakage** to justify them. Line protocol already cannot express
`\n`. If a later finding shows breakage, widening is a one-predicate change, and the tests pin today's
choice (§6) so that the widening is a deliberate edit.

*Open for the adversarial review:* arcx's behaviour with `\x01`–`\x1f` names is unmeasured. Its names
cross the FFI as Rust `String` or Arrow schema strings, where only NUL is special, but that is
reasoning, not a probe.

## 4. Design

### A. One rule, in the existing choke point (`internal/ingest/column_names.go`)

```go
ColumnNameNUL = "a tag or field name containing a NUL byte (U+0000)"

// ColumnNameProblem: what live ingest refuses.
func ColumnNameProblem(name string) string {
    if p := storedColumnNameProblem(name); p != "" { return p }
    if strings.IndexByte(name, 0) >= 0 { return ColumnNameNUL }
    return ""
}

// storedColumnNameProblem: what can never be stored (#1342: not UTF-8, time-alike).
// Replay and the buffer backstop use this narrower rule (§4E).
func storedColumnNameProblem(name string) string { /* today's ColumnNameProblem body */ }
```

Every live path that refuses #1342 names already calls `ColumnNameProblem`, directly or through the
record filters. Putting the rule there covers each of them with the answer that path already gives
for an unreadable name:

| Path | Call site | What the client gets |
|---|---|---|
| LP `/write`, `/api/v2/write`, `/api/v1/write/line-protocol` | `lp_typed.go:732` | Point dropped, others written. Partial-write **400** naming measurement, column (`%q` → `"a\x00b"`) and reason |
| msgpack row / columnar | `msgpack.go:430` → `FilterRecordNames` | Record or columnar item dropped. Partial-write **400** |
| Prometheus RW | `prometheus_remote_write.go:919` | Series dropped, others written. Partial-write **400** (`prometheus_remote_write.go:178`, `231`) |
| CSV / Parquet import | `import_inprocess.go:994` | **400** before any row is written |
| LP import | `import_lp_chunked.go:112` | **400** before any row is written |
| MQTT payload | `subscriber.go:659` → `StripRecordNames` | Key dropped, reading kept. Rate-limited warning |
| MQTT topic-mapping `tag_name` | `topic_mapping.go:263` | **400** on subscription create / update |
| Continuous query output | **not this predicate** (see §4F) | A NUL source column reaches the CQ already truncated; §4F makes a run with duplicate result column names fail |
| Buffer backstop, live writes | `arrow_writer.go:3829` (skipWAL=false), `4208` (always live) → `unstorableColumnError` | **Widened**: `ErrUnstorableColumnName` for a live path that skipped the filter (§4E) |
| WAL / stream replay | `arrow_writer.go:2954`, `replay_claimed.go:216` → `dropUnstorableColumns` | **Not widened** (§4E): a NUL column an older binary acknowledged is written as it was |

### B. Fixes that the wider predicate needs

1. **`lp_typed.go:742-744`.** The `default:` branch of `newColumnName` drops with `LPDropName`, which
   is the not-UTF-8 text. A NUL name would be reported as "not valid UTF-8". Switch on
   `p := ColumnNameProblem(key)` and drop with `p`.
2. **`colname.Quote`** today escapes only invalid UTF-8. Have it also Go-quote a name containing any
   byte below `0x20` or `0x7f`. This is display only: it reaches log fields through
   `quoteColumnNames` and a Prometheus message. Client answers already use `%q`.
3. The doc comment at the top of `column_names.go` ("Three kinds cannot") gains a fourth kind, naming
   the C-string reason.

### C. File-borne paths bypass the predicate (deferred)

Five paths put a Parquet file into storage without passing the ingest predicate:
1. edge-sync push, `POST /api/v1/sync/file`;
2. the scheduled relay hub poll, `RelayPoller.Runner` (`relay_layout.go:91-104`);
3. bundle import;
4. backup restore;
5. cluster file replication from a writer still on an older release.

All five are **deferred**. A spoke that is refused retries up to its cap, then marks the file failed
(adversarial M2), so a refusal would strand nothing silently. The rest of this subsection is the
analysis for path 1.

`POST /api/v1/sync/file` stores a pushed Parquet file without reading its schema. The caller needs a
write token **and** a registered spoke's HMAC secret. That is narrower than "any tenant", but it is
still not admin.

**Where a check could go:** not in the handler. A request can carry part of a file (`X-…-Offset`
resume), so the handler may never hold a whole footer. The check would go in `Receiver.Receive`, after
the sha256 matches and before commit. It would apply only the NUL rule: refusing legacy `Time` or
non-UTF-8 files on a hub would widen #1342 retroactively and needs its own decision.

**Open, not yet traced:**
- what a spoke's agent does with a 4xx on a staged file: give up, mark failed, or retry forever;
- whether staged bytes can be footer-read on every backend (local, S3, Azure);
- whether bundle import should share the check.

**Recommendation:** ship A, B and E first. Treat C as a follow-up with its own plan, and record the gap
in the release note. A spoke running this release produces no NUL names through its own ingest, so the
gap is a spoke on an older version, or a party holding a spoke secret. See §7's limits for spoke namespaces in the finder.

### E. Replay keeps the narrower rule; the live backstop is wide (decision, revised by M1)

Widening the single predicate would make WAL and stream replay drop a NUL column that an older binary
had already acknowledged with `204`. #1342 accepted that drop because its names broke the whole
measurement: `SELECT *` failed and compaction failed. NUL names do not: §2b shows `SELECT *`,
compaction and field-only DELETE all work. So the same argument that keeps them in `Clean` (§4D)
argues against dropping acknowledged data on replay. A shared predicate would also break, during a
rolling upgrade, the invariant "replay must write what every replica writes" (`column_names.go:112`):
old replicas keep the column and upgraded ones drop it.

**Choice:**
- `dropUnstorableColumns` (WAL and claimed-stream replay) uses `storedColumnNameProblem`, the #1342
  rule unchanged.
- The **backstop** stays **wide for live writes and narrow only for replay**:
  - The typed backstop (`writeTypedColumnarRaw`, `arrow_writer.go:4208`) is reached only with
    `skipWAL=false` (callers `:2790`, `:3013`), so it is always wide.
  - The columnar backstop (`writeColumnarInternalWithWALCopy`, `:3829`) uses the narrow rule only
    when `skipWAL=true`. Its only `skipWAL=true` caller is `writeColumnarDirectWithHashes` (`:2969`),
    reached from WAL replay (`WriteColumnarDirectReplay*`) and from `WriteColumnarDirectNoWAL`, which
    has no production caller.
- Claimed-stream replay flushes directly (`replay_claimed.go:397-408`) and never reaches either
  backstop.

So a live path that forgets the filter still fails the write. Only replay writes an acknowledged NUL
column.

### F. Continuous queries: fail a run whose result has duplicate column names (adversarial H1)

A NUL name never reaches the CQ's name filter as NUL. `scanCQRecords` (`continuous_query.go:2100`)
reads `rows.Columns()`, which DuckDB has already cut at the NUL, and builds a `map[string]any` per row,
so a later duplicate silently overwrites the earlier one. That is how the probe lost the real `host`
values.

**Fix:** after `rows.Columns()`, fail the run when two result columns share a name. The error names the
duplicate, and says that names are cut at a NUL byte and must be selected and aliased explicitly. This
also turns a genuine `SELECT a AS x, b AS x` from silent data loss into a failed run; release-noted.

### D. Deliberately unchanged

- **`fieldschema.Clean` keeps NUL names.** They do not break reads (`SELECT *` works), and dropping them
  would blind the finder below. Data files keep the columns either way. arcX nul-1 must therefore cope
  with a NUL name **in the anchor**, which is listed first in every query.
- `Fingerprint` keeps its delimiter. With ingest closed, new NUL names cannot arrive. Changing the
  encoding would rewrite every anchor once, for a collision that needs a crafted name.
- DELETE's `KV_METADATA` truncation on legacy NUL-tag files is left as is. It is a follow-up (§10); the
  workaround is compaction first (§7).
- Database and measurement rules are already strict everywhere. Tag values are out of scope.

## 5. Router impact

**No router change.** Ingest-only, so the shapes the arcx router accepts are unchanged.

## 6. Tests per path

Unit tests:

| Test | Package | Pins |
|---|---|---|
| `ColumnNameProblem` table: NUL at start, middle, end; `"\x00"`; `"time\x00"`; and `\x01` `\t` `\n` `\x1f` `\x7f` → `""` | `ingest` | The rule, **and the decision not to refuse other C0 bytes** |
| LP point with a NUL tag key, and another with a NUL field key: dropped with `ColumnNameNUL` (not `NotUTF8`); a clean point in the same body is written | `ingest` (`lp_typed`) | Rule plus the B1 reason fix. Mutation: revert B1 and the test fails on the reason |
| HTTP: `/api/v1/write/line-protocol`, `/write`, `/api/v2/write` with NUL tag and NUL field → 400, body contains `column "a\x00b"` and the NUL reason; `\t` field → 204 | `api` | Every LP route |
| msgpack row (tag, field), columnar → 400 partial; a mixed batch writes the clean records | `api` | msgpack |
| Prometheus series with a NUL label name → partial-write 400 with the reason; another series in the request is written | `api` | Prom |
| CSV header `"a\x00b"`, Parquet column `a\x00b`, LP-import NUL key → 400, nothing written | `api` | Imports |
| `StripRecordNames` removes a NUL key and keeps the reading; `validateTopicRule` refuses a NUL `tag_name`; a stored subscription with one fails to start with "invalid topic mapping" | `mqtt` / `ingest` | MQTT, including the upgrade behaviour |
| CQ over exactly the adversarial source (fields `time\0x`, `a\0b`; tag `host\0x` beside `host`) → the run fails naming the duplicate, and nothing is written; a clean CQ still runs | `api` | §4F |
| Live `WriteColumnarRecord` and `WriteTypedColumnarDirect` with a NUL column → `ErrUnstorableColumnName` | `ingest` | Decision E, live backstop wide |
| WAL replay of an entry with a NUL column → **column kept**, rows written; an entry with `Time` → still dropped | `ingest` | Decision E, replay |
| Every live write path in §4A refuses NUL | `api` | Per-path pins |
| `colname.Quote("a\x00b") == "\"a\\x00b\""`, `\x01` quoted, `"plain"` unchanged | `colname` | B2 |
| Finder script against a NUL fixture (live binary): prints the NUL names; prints `ERROR` rows for a failed query instead of reporting clean | script | §7 |

**Binary run:** rebuild, rerun `probe_ingest.py` (scratchpad) against the new binary. Expect NUL rows
→ 400 and every other control byte unchanged at 204.

## 7. Existing data

**Can it exist already? Yes.** Any release up to this one accepted NUL in tag and field names on every
path in §2a. The data is in three places:
- data-file footers;
- the field-schema anchor `_schema/{db}/{m}.parquet`, which ingest updates additively;
- WAL entries not yet flushed. Those are written on replay after the upgrade, as acknowledged (§4E).

**Finder (revised by adversarial H2): `scripts/find-nul-column-names.sh`, a read-only script over
existing APIs, based on the reviewer's tested `finder2.sh`.**
- It lists through `GET /api/v1/databases` and `GET /api/v1/databases/{db}/measurements`, which read
  the storage backend, so S3, Azure and GCS work too.
- For each measurement it runs
  `SELECT column_name FROM (DESCRIBE SELECT * FROM "<m>") WHERE contains(column_name, chr(0))`. The
  predicate is verified on both DuckDB pins (1.5.6 and 2.0.0). DESCRIBE reads every footer the query
  reads, so names that exist only in data files are found.
- **Every failure is printed** as an `ERROR` row. No `-f`, no `[]?`: a 404 or 503 is never "clean".
- Needs an **admin token** when auth is on. The listing routes take read auth, but they answer only
  for what the token may read, so a narrower token checks less without saying so.
- Costs one LIST plus one footer GET per file on object storage.

Why the first draft's finder was wrong (adversarial H2, each reproduced by the reviewer):
- `GET /api/v1/measurements` reads a local base path, which is `""` on S3, Azure and GCS, so it
  returned an empty success there.
- `curl -sf` plus `.fields[]?` turned a 404 or 503 into "clean".
- The schema route lists only registered names, and missed a data-file-only `side\0car`.
- A bare `FROM m` broke on hyphenated measurement names.

The field-schema route is kept only as a quick partial check, not as the finder.

**Limits.**
- Edge-sync spoke namespaces are pseudo-databases whose name contains `/`. Whether the database
  listing returns them in a form the query header accepts is untested.
- Cold-tier files are covered only as far as Arc's own query of the measurement covers them.

**Why not an admin endpoint or a startup scan.**
- An admin endpoint is new auth surface and new code for a one-time audit that two existing read
  routes already answer.
- A startup scan reads every footer on every boot. On S3 or Azure that is costly and delays startup,
  for data that ingest can no longer create.
- A registry-load warning would fire only when a measurement is first queried, so it is incomplete. It
  was considered and not adopted.

**What happens to existing NUL names today and after this change.** Reads are unchanged by this slice.
- **Queries:** `SELECT *` works, with the header cut at the NUL. To exclude such columns:
  `SELECT COLUMNS(c -> NOT contains(c, chr(0))) FROM m`. To read one under a new name:
  `SELECT COLUMNS(c -> c LIKE 'time_x') AS v FROM m`, because LIKE's `_` matches the NUL. Both were
  validated through `/api/v1/query`.
- **Compaction:** succeeds. A NUL tag disables dedup for the partition, with a warning, and duplicate
  rows are kept.
- **DELETE:** fails (`207`) on uncompacted hourly files with a NUL **tag**. **Workaround: let compaction
  run first**, or trigger it. Compacted output carries no `arc:tags`, and DELETE then succeeds
  (validated on `cmptag_nul`).
- **After the upgrade, live writes cannot add more such names.** A write that reuses an existing NUL
  name is refused like a new one: the LP check is per request (`lp_typed.go:681-695`).
- Two ways remain:
  - replay of WAL entries acknowledged before the upgrade (§4E), one time only;
  - edge-sync pushes from older spokes (§4C, deferred).

## 8. Release note (draft)

The final text is in `RELEASE_NOTES_2027.01.1.md` (the entry "Upgrade note: tag and field names
containing a NUL byte are refused"). It covers:
- every live path's answer; the 400 body starts with `partial write:`, consistent with #1342;
- MQTT, stated plainly: NUL-padded keys used to be visible under the truncated name, and are now
  dropped with a rate-limited warning;
- the CQ duplicate-name failure;
- replay unchanged;
- the five file-borne paths not checked;
- the mixed-version caveat (writers first);
- the finder script and its admin and cost note;
- the query and DELETE workarounds.

## 9. Configuration matrix and invariant delta

No config key is added or newly read.

| Configuration | Reaches new code? | Preconditions established? |
|---|---|---|
| OSS standalone (no cluster, no compaction) | Yes. Every live write path reaches `ColumnNameProblem`, a pure function with no pointer dereferences | The handlers already validate `h.buffer` / `h.arrowBuffer` before calling the filter (existing) |
| OSS + compaction | Same as above. Compaction does not call the predicate | Unchanged |
| Cluster, no compaction | Yes, on the writer for live ingest (a reader forwards writes to the writer, and the filter runs where the handler runs). Replay is deliberately unchanged (§4E) | `ColumnNameProblem` is pure. Mixed version: an old writer still accepts NUL; replicas replay it identically on every version (delta row 1) |
| Cluster + compaction + `server.tls_enabled` / `cluster.tls_enabled` | Same as cluster. TLS does not touch names | – |
| `mqtt.enabled=true` | Yes: `StripRecordNames`, and `compileTopicMapping` at subscriber construction | `topicMappingErr` is surfaced on start (`subscriber.go:187`): existing handling |
| Edge-sync hub | No: C is deferred | – |
| `query.stable_schema=false` | Ingest unaffected. Only the finder needs its fallback | – |

| Change | What the old form guaranteed | Who relied on it (file:line) | Still true? |
|---|---|---|---|
| 1. **Condition widened:** `ColumnNameProblem` refuses NUL | Replay drops exactly the names live ingest refuses. "replay must write what every replica of the entry writes" | `column_names.go:107-114` (`dropUnstorableColumns`), `arrow_writer.go:2954`, `replay_claimed.go:216` | **Deliberately split** (§4E): replay keeps `storedColumnNameProblem`, so every version replays an entry identically. New invariant: live refusals ⊇ replay drops. That is no longer equality. Reviewer: confirm no code assumes equality (for example, a test that feeds live-refused names into replay) |
| 2. Backstop split by `skipWAL` | The backstop refused everything live ingest refuses ("every ingest path drops or refuses such names first, so it means a path that does not", `column_names.go:140-142`), and the same set on replay | `arrow_writer.go:3829`, `4208` | **True for live writes** (wide). On replay (`skipWAL=true`, columnar only) it applies the stored rule, as `dropUnstorableColumns` does just before it (`:2954`). The comment is rewritten to say so |
| 3. Condition widened: topic-mapping compile | A stored subscription that was valid at create stays startable | `topic_mapping.go:168` via `subscriber.go:85` | **No**: a stored NUL `tag_name` now fails start. Documented upgrade behaviour (#1342 did the same for `Time`) |
| 4. **New refusal:** a CQ result with duplicate column names fails the run (§4F) | `scanCQRecords` built a map per row; a duplicate name silently overwrote the earlier column | `continuous_query.go:2100-2131` | **No** for such a CQ (NUL-truncated names, or a literal duplicate alias). Data loss turned into a failed run. Documented |
| 5. **Implicit invariant:** `newColumnName`'s `default:` meant "not UTF-8" | Only two non-empty problems existed besides time | `lp_typed.go:742-744` | No. Fixed by B1, pinned by a test |
| 6. Display: `colname.Quote` escapes more | Raw output for valid UTF-8 | `column_names.go:135` (log fields), `prometheus_remote_write.go:905`. No equality comparison on the output (grepped) | Display only. No control flow reads it |
| 7. Comment rewritten (`column_names.go` header) | Lists the kinds Arc refuses | Readers of #1342 reasoning | Kept, extended by one kind with the C-string reason |
| 8. Precedent cited: "as #1342" | The #1342 refusal table | `RELEASE_NOTES_2027.01.1.md:6472` | Grepped: the call sites in §4A are the ones #1342 lists, except continuous queries. #1342's CQ check is unchanged, but NUL never reaches it (§4F). The file-borne paths were **not** in #1342 either (§4C, deferred) |

## 10. Out of scope, follow-ups

- **File-borne NUL checks** (§4C): sync push, relay poll, bundle import, backup restore, cluster
  replication. Each needs its own plan.
- **`writableTagColumns`** (`ingest/tag_columns.go:23`) could leave NUL tag names out of `arc:tags`.
  Files written by replay (§4E) would then stay DELETE-able. Small, not in this slice.
- **DELETE `KV_METADATA` on legacy NUL-tag files** (`delete_rewrite_wide.go:216`). Rewrite without the
  `arc:tags` entry when it holds a NUL, or refuse up front with a clear message. Follow-up.
- **Compaction dedup skip** for tag names outside `[A-Za-z0-9_-]` (spaces, dots, control bytes).
  Pre-existing and silent apart from a warning. Separate issue.
- `Fingerprint` / `cq_policies` NUL-delimited keys. Moot once ingest is closed. Note only.
- Unmeasured: daily compaction, `stable_schema=false` column order, the cold tier, arcx with
  `\x01`–`\x1f`.

## 11. Plan-stage adversarial verdict (2026-12-26): BUILD WITH CHANGES

The reviewer could not break choice 1: NUL-only in `ColumnNameProblem`, with the other control bytes
left accepted. Its findings and how each was resolved:

| # | Finding | Resolution |
|---|---|---|
| H1 | The CQ row was false. DuckDB cuts result names before Go sees them: a CQ over `time\0x`, `a\0b` and `host\0x` beside `host` "completed", writing `[a, v, time, host]` with the real host values lost | CQs removed from the refusal table. §4F fails a run whose result has duplicate column names, naming the duplicate. Tested with exactly that source |
| H2 | The finder gave false "clean" answers. `/api/v1/measurements` is empty on object storage; `-sf` plus `[]?` swallow 404 and 503; the schema route misses data-file-only names; a bare `FROM m` breaks on hyphens | §7 rewritten: database and measurement listing routes, `DESCRIBE … "<m>"` with `contains(…, chr(0))`, every failure printed, admin token and cost stated. Committed as `scripts/find-nul-column-names.sh` |
| M1 | Keep the backstop wide for live writes; narrow only for replay | §4E revised. The typed backstop is always live and wide; the columnar backstop is narrow only at `skipWAL=true`. The "Cost" paragraph is gone |
| M2 | List every file-borne path | §2a, §4C and the release note list sync push, the relay hub poll, bundle import, backup restore and cluster replication. All deferred (a spoke retries to its cap, then marks the file failed) |
| M3 | This is hygiene, not arcx's safety boundary; readers forward before the filter | §0 framing; release note says the refusal is effective once every writer is upgraded, and that arcX nul-1 is required regardless |
| LOW | `arc:tags` comma follow-up already fixed (#1258, `writableTagColumns`); state the MQTT change plainly; note the `partial write:` 400 body | Follow-up dropped; both notes are in the release note |
