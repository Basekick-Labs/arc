# Ingest: refuse NUL in tag and field names: plan (measurements first)

> **Status:** PLAN, written before any code, for the plan-stage adversarial review.
> Branch `fix/ingest-nul-names`, based on `origin/main` @ `337885cd`. Nothing is implemented yet.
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
| Continuous query output (*by code*) | | | | ✔ | `FilterRecordNames` (`continuous_query.go:1720`) passes it. A NUL alias cannot be written: Arc refuses NUL in SQL text. A NUL column can still pass through from `SELECT *` over a NUL source | – | – | – | – | – |
| TLE `/api/v1/write/tle`, `/api/v1/import/tle` (*by code*) | – | regex | fixed schema | fixed schema | n/a | | | | | |
| Edge-sync `/api/v1/sync/file` (*by code*) | write token **plus** a registered spoke's HMAC secret | | file | file | **accepted**: `receiveFile` → `Receiver.Receive` checks path, size, offset and sha256, then streams the bytes to storage. I found no read of the Parquet schema in either function | same | same | same | same | same |
| Backup restore, bundle import (admin; *grep only*) | | | file | file | files restored or copied; no name check found by grep | | | | | |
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
| Continuous query output | `continuous_query.go:1720` | Run fails, naming the column |
| Buffer backstop | `arrow_writer.go:3829`, `4208` → `unstorableColumnError` | **Not widened** (§4E) |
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

### C. Edge-sync receive: a live entry that bypasses the predicate (open, separable)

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
gap is a spoke on an older version, or a party holding a spoke secret. **Caveat for the finder (§7):**
spoke namespaces are pseudo-databases whose name contains `/`, which the per-measurement schema URL
cannot carry, and I have not verified that synced files update anchors. On a hub, use the `DESCRIBE`
fallback for spoke namespaces.

### E. Replay and the buffer backstop keep the narrower rule (decision)

Widening the single predicate would make WAL and stream replay drop a NUL column that an older binary
had already acknowledged with `204`. #1342 accepted that drop because its names broke the whole
measurement: `SELECT *` failed and compaction failed. NUL names do not: §2b shows `SELECT *`,
compaction and field-only DELETE all work. So the same argument that keeps them in `Clean` (§4D)
argues against dropping acknowledged data on replay. A shared predicate would also break, during a
rolling upgrade, the invariant "replay must write what every replica writes" (`column_names.go:112`):
old replicas keep the column and upgraded ones drop it.

**Choice:** `dropUnstorableColumns` and `unstorableColumnError` use `storedColumnNameProblem`, the
#1342 rule unchanged. Replay reaches the backstop (`WriteColumnarDirect…Replay` →
`writeColumnarInternalWithWALCopy`, `arrow_writer.go:2969` → `3829`), so both must stay narrow
together.

**Cost:** the backstop no longer catches a NUL name from a future live path that forgets the filter.
The defense is the per-path tests in §6, and a reviewer trace that every live path calls a filter.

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
| CQ: a `ColumnarRecord` with a NUL column → `FilterRecordNames` drop, run error names it | `api` | CQ |
| `WriteColumnarDirect` with a NUL column → **accepted** (backstop stays on `storedColumnNameProblem`); with `Time` → still `ErrUnstorableColumnName` | `ingest` | Decision E, backstop |
| WAL replay of an entry with a NUL column → **column kept**, rows written; an entry with `Time` → still dropped | `ingest` | Decision E, replay |
| Every live write path in §4A refuses NUL (table-driven over the handlers) | `api` | The backstop no longer covers NUL, so this test replaces it |
| `colname.Quote("a\x00b") == "\"a\\x00b\""`, `\x01` quoted, `"plain"` unchanged | `colname` | B2 |
| (C, follow-up only) `Receiver.Receive` of a Parquet whose column is `a\x00b` → refused, nothing committed; a clean file → accepted | `edgesync` | Edge sync |

**Binary run:** rebuild, rerun `probe_ingest.py` (scratchpad) against the new binary. Expect NUL rows
→ 400 and every other control byte unchanged at 204.

## 7. Existing data

**Can it exist already? Yes.** Any release up to this one accepted NUL in tag and field names on every
path in §2a. The data is in three places:
- data-file footers;
- the field-schema anchor `_schema/{db}/{m}.parquet`, which ingest updates additively;
- WAL entries not yet flushed. Those are written on replay after the upgrade, as acknowledged (§4E).

**Finder: chosen, a documented read-only script over existing APIs (no new code).**
`GET /api/v1/measurements` lists every database and measurement. `GET
/api/v1/databases/{db}/measurements/{m}/schema` returns the registered names, with NUL escaped.
Validation:
- On the probe instance, an earlier variant of this loop that flagged every control byte found
  all 24 NUL names, and 75 other control-character names.
- The NUL-only jq filter shown here was then checked against a captured schema response: it printed
  `time\u0000x` and skipped `a\u0001b`.

```sh
ARC=http://localhost:8000   # with auth on, add -H "Authorization: Bearer $TOKEN" to both curls
curl -sf "$ARC/api/v1/measurements" | jq -r '.measurements[] | [.database, .measurement] | @tsv' |
while IFS="$(printf '\t')" read -r db m; do
  curl -sf "$ARC/api/v1/databases/$db/measurements/$m/schema" |
    jq -r --arg db "$db" --arg m "$m" '.fields[]? | (.name | explode) as $cp
      | select($cp | index([0]) != null)
      | [$db, $m, (.name | tojson)] | @tsv'
done
```

(Use `explode`, not a jq regex. A regex `[\u0000-…]` matched every column in testing.)

**Limits, and the authoritative fallback.**
- With `query.stable_schema=false` the schema route answers 404.
- Edge-sync spoke namespaces are pseudo-databases containing `/`, which the schema URL cannot carry.
  It is also unverified that synced files update anchors.
- The registry is **additive**: it still lists a name whose files were all deleted (`lp_timenul`).
- Measurements created before 26.09.2 were bootstrapped from at most `stable_schema_bootstrap_max_files`
  (500) footers, so older names can be missing.
- For any of those, run the same loop with the query route:
  `SELECT column_name FROM (DESCRIBE SELECT * FROM m) WHERE contains(column_name, chr(0))`. Validated:
  it returns `time\u0000x` and `t\u0000g`. It reads every footer Arc's query reads, which costs LIST
  plus footer GETs on object storage.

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

> ## Upgrade note: tag and field names containing a NUL byte are refused
>
> **Who is affected:** clients that send a tag key, field key, Prometheus label name, CSV or Parquet
> column name, or MQTT payload key containing a NUL byte (U+0000). Every build, standalone and cluster.
> Database and measurement names were already restricted and are unchanged.
>
> Arc accepted such names until now, on every write path. They could not be read back under their own
> name:
> - Query results cut a column name at the NUL (`a\0b` came back as `a`, `time\0x` as a second
>   `time`).
> - SQL cannot name the column, because Arc refuses NUL in query text.
> - The DELETE API failed on hourly files with such a tag (`Parser Error: unterminated quoted string`).
>
> Now they are refused the way names Arc cannot read back are refused since #1342:
>
> | Path | What happens |
> |---|---|
> | Line protocol, msgpack | The point (msgpack columnar: the item) is dropped and the rest are written. Partial-write `400` naming the measurement, the name (escaped, `"a\x00b"`) and the reason. |
> | Prometheus remote write | The series is dropped with that reason. |
> | CSV, Parquet and LP imports | The file is refused with a `400` before anything is written. |
> | MQTT | The key is dropped and the rest of the reading is kept, with a rate-limited warning. A subscription whose topic mapping has such a `tag_name` is refused on create, and **an existing one fails to start** until the mapping is fixed. |
> | Continuous queries | A run whose output has such a column (for example `SELECT *` over a measurement that has one) fails with an error naming it. |
> | WAL replay and standby or stream replay | Unchanged. A column an older binary accepted and acknowledged under such a name is still written, so every node, old or new, writes the same replayed data. |
> | Edge sync (hub receiving files from spokes) | Not checked in this release. A spoke on this release cannot create such names. A spoke on an older version can still push files that hold them. |
>
> Other control characters (`\x01`–`\x1f`, `\x7f`) are still accepted. Arc reads them back correctly.
>
> **Existing data is not changed.** To find such names, loop over `GET /api/v1/measurements` and each
> measurement's `GET …/schema`, and look for names containing U+0000 (script in the docs). Where the
> field schema is off or incomplete, use `DESCRIBE SELECT * FROM m` instead. `SELECT *` still returns
> such columns. `SELECT COLUMNS(c -> NOT contains(c, chr(0))) FROM m` leaves them out. A DELETE that
> fails on such a measurement's hourly files succeeds once compaction has run.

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
| 2. Backstop **not** widened | The backstop refused everything live ingest refuses ("every ingest path drops or refuses such names first, so it means a path that does not", `column_names.go:140-142`) | `arrow_writer.go:3829`, `4208` | **No longer true for NUL.** That comment must be rewritten to say the backstop covers only the stored rule. Reviewer: trace that every live path calls a filter (§4A table; TLE has fixed names) |
| 3. Condition widened: topic-mapping compile | A stored subscription that was valid at create stays startable | `topic_mapping.go:168` via `subscriber.go:85` | **No**: a stored NUL `tag_name` now fails start. Documented upgrade behaviour (#1342 did the same for `Time`) |
| 4. Condition widened: CQ output filter | A CQ that ran yesterday runs today | `continuous_query.go:1720` | **No** for a CQ whose output carries a NUL column. Documented |
| 5. **Implicit invariant:** `newColumnName`'s `default:` meant "not UTF-8" | Only two non-empty problems existed besides time | `lp_typed.go:742-744` | No. Fixed by B1, pinned by a test |
| 6. Display: `colname.Quote` escapes more | Raw output for valid UTF-8 | `column_names.go:135` (log fields), `prometheus_remote_write.go:905`. No equality comparison on the output (grepped) | Display only. No control flow reads it |
| 7. Comment rewritten (`column_names.go` header) | Lists the kinds Arc refuses | Readers of #1342 reasoning | Kept, extended by one kind with the C-string reason |
| 8. Precedent cited: "as #1342" | The #1342 refusal table | `RELEASE_NOTES_2027.01.1.md:6472` | Grepped: the call sites in §4A are the ones #1342 lists. Edge sync was **not** in #1342 either (C is a deferred follow-up) |

## 10. Out of scope, follow-ups

- **Edge-sync receive NUL check** (§4C): its own plan once the spoke's 4xx handling and staged-footer
  reads are traced.
- **DELETE `KV_METADATA` on legacy NUL-tag files** (`delete_rewrite_wide.go:216`). Rewrite without the
  `arc:tags` entry when it holds a NUL, or refuse up front with a clear message. Follow-up.
- **Compaction dedup skip** for tag names outside `[A-Za-z0-9_-]` (spaces, dots, control bytes).
  Pre-existing and silent apart from a warning. Separate issue.
- **`arc:tags` is comma-joined**, so a tag name containing `,` (possible through msgpack) splits
  wrongly. Pre-existing. Separate issue.
- `Fingerprint` / `cq_policies` NUL-delimited keys. Moot once ingest is closed. Note only.
- Unmeasured: daily compaction, `stable_schema=false` column order, the cold tier, arcx with
  `\x01`–`\x1f`.
