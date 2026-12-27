# arcx cf-1 (Arc half): a refused Parquet file is an error, never a DuckDB fallback

Status: plan and implementation record for the Arc companion of arcX cf-1 (engine PR
Basekick-Labs/arcX#165, merged as a95c798). The decisions are the engine doc's:
arcX `docs/2026-12-26-corrupt-class.md`, sections "Revised design" §8, "Decisions
(tech lead, 2026-12-26)", "Decisions after the engine build (2026-12-27)" and
"Implementation (engine)". This doc does not re-decide them; it maps them onto Arc.

## Why

Before this change, Arc's router fell back to in-process DuckDB on every arcx engine
error. In `serve` mode, a crafted Parquet file arcx had refused went straight to
DuckDB, and crafted files can exhaust memory or crash the process.

hd-1a, hd-1b, pg-1 and sd-1 protected only arcx. The engine now reports these refusals
as a class of their own (ARCX_CORRUPT = 3). This slice makes Arc honour that class.

## The engine contract (arcx.h at a95c798)

- **Eager.** `arcx_query` / `arcx_query_stream` return status 3. `out_err` is
  `"<kind>: <msg>\n<detail>"`:
  - `kind` ∈ {footer, page, limit}, non-exhaustive (`rows` was removed);
  - the first line is client-safe;
  - `detail` (path, row group, column, numbers, `created_by`) is for the log only.
- **Mid-stream.** `get_next` returns EIO, and `get_last_error` is
  `"Io error: arcx-corrupt:<kind>: <msg> (file <base name>)"`. arrow-go renders it as
  `"input/output error: Io error: arcx-corrupt:…"`, wrapping `syscall.EIO`.
- **Unknown status.** Treated as ARCX_ERROR (arcx.h).

## Design (as built)

1. **`internal/arcxengine`, untagged** (`corrupt.go`, `refusal_reader.go`), so the
   default build tests it:
   - `statusError(status, text)` decides ONLY by status:
     - 1 → `ErrUnsupported`;
     - 3 → `*ErrCorrupt{Kind, Msg, Detail}`, split at the first newline; an unknown
       kind token becomes `unknown`, and is still a refusal;
     - anything else (2, 4, …) → the plain `"arcx: <text>"` error, as before.
   - `streamRefusal(err)` requires BOTH `errors.Is(err, syscall.EIO)` AND the anchored
     prefix `EIO's text + ": " + ("Io error: " | "IO error: ") + "arcx-corrupt:"`.
   - `checkFirstBatch` reads the stream's first batch inside `QueryStream`. A refusal
     there returns as an eager `*ErrCorrupt` before any byte is written. Anything else
     is replayed unchanged.
   - The returned `refusalReader` converts the carrier from `Err()` at the innermost
     wrapper, before relabel, the vanish check or any `%w` prefix.
   - `ErrCorrupt.Error()` = the client line, then `"\n" + detail`:
     - every first-line sanitiser (`SanitizeErrText`: the log hook, the registry,
       `truncation_reason`, the IPC trailer) shows the client line only;
     - `vanishedPlanFile` still sees the path.
   - `ClientMessage()` = `arcx: corrupt or over-limit Parquet file (<kind>): <msg>`.
   - The tagged bridge pins `ARCX_OK/UNSUPPORTED/ERROR/CORRUPT` to the Go constants at
     compile time. A pre-cf-1 header no longer compiles, by design.
2. **Router serve** (`router.go`):
   - `serveQuery` returns `(reader, *ErrCorrupt)`, with three states:
     - a reader: served;
     - a refusal: terminal;
     - neither: fallback.
   - Order: decline → removed file (`logRemovedBeforeRead`) → refusal → plain error.
     A refusal is counted `corrupt` (footer/page/unknown) or `limit`, and logged at
     Error with `detail` as its own field. The global marshaller keeps only Err()'s
     first line.
   - `runServe`, `Run` and `RunArrow` all gain the refusal in their results, so every
     caller had to change to compile. `runServe` returns the refusal before the
     `ServeStream == nil` branch, so even an unwired streamer never falls back on one.
   - **Mid-stream:** `vanishChecked` (on every serve reader, all three wire formats)
     calls `onRefused` once:
     - it logs the refusal, resolving the base name against `plan.entries` (`files`);
     - it counts `stream_refused`.
3. **api hooks** (`arcx_hook.go`):
   - On a refusal, `tryArcxRouter` calls `respondArcxRefusal`, untagged in
     `arcx_refusal.go`. It:
     - calls `cancel()`;
     - records `RecordQueryFailure(arcx)`;
     - calls `onFail(client)`;
     - answers `respondError(500, ClientErrText(client))`, so JSON or msgpack by wire.
   - The hook then returns handled = true, so query.go's DuckDB dispatch never runs.
   - `tryArcxRouterArrow` does the same with the endpoint's JSON error
     (`respondArcxArrowRefusal`).
   - A 500 matches `storedFileFault`, which is DuckDB's own corrupt-file class.
   - **Mid-stream sinks keep their shapes:**
     - JSON truncated with `truncation_reason`;
     - the msgpack 500, through `respondArcxMsgPackDrainError`'s new refusal branch,
       which sends the client line only;
     - the IPC truncation trailer.
4. **Router shadow:** an `*ErrCorrupt` at the entry or in the drain goes to
   `shadowRefusal`:
   - it logs at Error with the detail;
   - it counts `error_corrupt`;
   - it skips `shadowEngineError`'s DuckDB re-run.
5. **Metrics (append-only):**
   - `arcx_serve`: `corrupt`, `limit`, `stream_refused`;
   - `arcx_shadow`: `error_corrupt`.
6. **Startup capability log: skipped.** `arcx_version()` returns the crate version
   constant (0.1.0, unchanged by cf-1). There is no capability call, and adding one is
   an engine ABI change.
7. **Release note:** an upgrade note at the top of RELEASE_NOTES_2027.01.1.md. The
   hd-1b and pg-1 lines that this change makes false are corrected: the
   serve-mode fallback, and "Bloom outside the file" is now ignored, not refused.

## Configuration matrix

Rows: router mode × where the outcome arises × class × engine build. "old engine" =
a libarcx.a before cf-1, which never returns 3 or the EIO carrier. This Arc does not
compile against a pre-cf-1 header (the compile-time pin), so "old engine" means this
Arc linked to an older *library* (unsupported, but it behaves as the column says), or
the stub build.

| Mode | Phase | Class | New engine (a95c798) | Old engine / stub build |
|---|---|---|---|---|
| off | any | any | Unchanged: `Decide` returns ineligible; no engine call (`router.go` `Decide` mode gate) | Unchanged |
| shadow | eager | corrupt (footer, page) | `shadowRefusal`: `error_corrupt`, Error log with detail, **no DuckDB re-run**; DuckDB answers the user (shadow contract) | n/a (never 3); stub: no engine |
| shadow | eager | limit | Same as corrupt | n/a |
| shadow | first batch | corrupt / limit | Same: `checkFirstBatch` makes it eager | n/a |
| shadow | mid-stream | corrupt / limit | Drain error is `*ErrCorrupt` → `shadowRefusal` | n/a |
| shadow | any | plain error | Unchanged: `shadowEngineError` (re-run, `error` / `error_agree`) | Unchanged |
| shadow | any | file removed | Unchanged (shadow has no removed-file class; plain-error path) | Unchanged |
| serve | eager | corrupt | 500 `arcx: corrupt or over-limit Parquet file (<kind>): <msg>`, `corrupt`, `RecordQueryFailure(arcx)`, registry failed, cancel called, **DuckDB not run** | Plain error → fallback (`error`) |
| serve | eager | limit | Same, counted `limit` | Plain error → fallback |
| serve | first batch | corrupt / limit | Same as eager (nothing written yet) | Mid-stream plain error: truncated JSON / msgpack 500 / IPC trailer |
| serve | mid-stream (after ≥1 batch) | corrupt / limit | JSON 200 truncated with `truncation_reason` = row prefix + client line; msgpack 500 with client line; IPC trailer; `stream_refused` once; Error log with `files` | Unchanged mid-stream plain error |
| serve | eager | plain error (missing/junk file, status 2, status 4, lookalike text) | Unchanged: fallback, `error` | Unchanged |
| serve | eager | file removed before read | Unchanged: fallback, `file_removed`. Checked AFTER the refusal (deep review M1): a refusal is terminal even if a plan file has since been removed, and its detail (file-controlled text) is never searched for removed paths | Unchanged |
| serve | mid-stream | file removed | Unchanged: `FileVanishedError` (503 msgpack / truncated JSON / trailer); the refusal hook is not called | Unchanged |
| serve, Arrow endpoint, `x-arc-decimal: exact` | — | — | Never reaches arcx (`decimalMode == decimalModeExact`), unchanged | Unchanged |
| stock build (no `arcx_engine` tag) | — | — | `arcx_hook_stub.go` never calls the router; the router stub's `Run`/`RunArrow` return no refusal (`stub_test.go`). Untagged code compiles and is tested: `corrupt.go`, `refusal_reader.go`, `arcx_refusal.go`, the metrics labels (all zero) | — |
| tagged, handler without DuckDB (`h.db == nil`, #1016) | — | — | Both hooks return before `Decide` (`arcx_hook.go`), unchanged | — |
| cluster: a node that forwards the query (`QueryForwardDecision`) | — | — | The serving node decides; the forwarding node relays the 500 / truncated body as for any query error | — |

There are no new config keys. `ARC_ROUTER` is unchanged: `serve` is the mode the new
code changes, and `shadow` is now the remedy that release note names.

**Preconditions.**
- `respondArcxRefusal` dereferences `c` and calls `cancel` and `onFail` only when they
  are non-nil.
- `c` is the live request (both hooks run synchronously in the handler).
- `cancel` is never nil in either caller: `query.go` and `query_arrow.go` always build
  one, and the hooks only run past `h.db == nil`.
- `refusal` is non-nil by the branch condition.
- In the router, `onRefused` reads `h` and `plan`, which the closure captures by value.
  `m` (Metrics) is the same value `serveQuery` uses.

## Invariant delta

| Change | What the old form guaranteed | Who relied on it | Still true? |
|---|---|---|---|
| `serveQuery`'s "on failure … returns ok=false: the caller falls back to DuckDB" widened to a third state | Every engine failure on a serve path ends in DuckDB answering the query | `runServe`, `RunArrow`, both api hooks, `query.go`'s `if h.tryArcxRouter(...) { return nil }` (the hook owning cancel when handled) | **Deliberately not**, for refusals only. The api hooks now treat a refusal as handled: they own and call cancel, give the registry its disposition, and write the response. The compile break forced each caller. |
| `arcx_serve` header: "every serve-mode engine call lands in exactly ONE bucket" | sum(buckets) = engine calls | Dashboards; `serve_outcome_tagged_test.go` | True for every bucket but `stream_refused`, which is documented as outside the sum: a sub-count of `served`. The task asked that `stream_refused` never be counted as `served`. That would mean counting `served` at the end of the stream instead of at hand-off, and that reorders when `served` is counted on all three async writers. **Tech-lead decision (2026-12-27): accepted as built** — `stream_refused` is a documented subset of `served`, outside the per-call sum. |
| `served` doc: "an engine failure DURING the stream is served + query_engine_executions{arcx,failure}, never `error`" | A mid-stream engine error is still `served` | Same | Still true. A first-batch refusal moves from "served + failure" to `corrupt`/`limit` (eager), because `checkFirstBatch` now detects it before the hand-off. |
| `QueryStream` now reads the first batch before returning | QueryStream returned without decoding (lazy scans) | `serveArcxArrowIPCResult`'s "streamCtx ended while the engine ran" check, TTFB, the shadow drain | Semantics unchanged: the first decode moves from the writer goroutine to the handler. A non-refusal first-batch outcome is replayed byte for byte. The removed-file path (#1357) still surfaces from `Err` (tested). |
| `arcxengine.Query`/`QueryStream` `default: // C.ARCX_ERROR` comment rewritten | Any non-OK, non-UNSUPPORTED status is a plain error | Every caller | Still true, except status 3. Statuses 2, 4 and others stay plain (tested). |
| `wrapVanishCheck` gains `onRefused` | — | vanished tests | The vanish classification is unchanged for every non-refusal error. A refusal is classified first and never searched for removed paths (deep review M1). |
| Refusal checked before the removed-file check (`serveFailure`, `vanishCheckReader.Err`), deep review M1 | `vanishedPlanFile` searched every engine error's whole text, and a hit fell back to DuckDB | #1357's removed-file fallback | Still true for every non-refusal error. A refusal's detail holds file-controlled text (a column name), so searching it let a crafted name plus a removed plan file turn a refusal into a DuckDB fallback; a refusal is now terminal even if a plan file has been removed. |
| shadow `shadowEngineError` skipped for refusals | Every shadow engine error re-ran DuckDB to compare error classes | `error_agree` (arcX ex-1) | ex-1's overflow errors are status 2, never 3, so `error_agree` is unaffected. |
| Precedent cited: "500, as `storedFileFault`" | — | — | Grepped: `internal/database/duckdb_arrow.go` `storedFileFault` returns `DuckDBQueryErrorUnknown` → `queryFailureStatusCode` 500. |
| Precedent cited: "interface like `vanishedPathError`" | — | — | `internal/api/arcx_vanished.go` `vanishedPathError` / `VanishedPath()`: same pattern. |

Observability rule: the refusal log and the counter run only on paths that were
already failing (`serveQuery`'s error branch, the stream's `Err()` once). Neither
adds a way to fail.

## Tests

**Engine.** Built from arcX main a95c798, the merge of #165; same tree as
feat/corrupt-class 3928085. The build was
`cargo build --release --target-dir <scratch>`, giving libarcx.a with md5
e23f3deead4e91c04e6cd741edde124c. Arc linked it with
`CGO_LDFLAGS="-L<scratch>/release -L/tmp/arcx-relink-nonce-<ts>"` and
`CGO_CFLAGS=-I<arcx>/include`. An `-extldflags=-Wl,-t` trace confirmed the scratch
archive, not the main checkout's, is the one linked.

**Standing rule: crafted, adversarial or crash-reproducing files never go into the
public Arc repo, not even on a branch.** They live in the private arcX repo, under
`tests/fixtures/cf1-arc` (arcX main, #168, with a provenance README). The tagged
tests load them from `ARCX_FIXTURES`, or by default from
`<arc>/../arcx/tests/fixtures/cf1-arc`, the sibling checkout the cgo build already
assumes. Absent, the tagged tests FAIL with the missing path and the fix (a skip would
leave a plain `go test` reading `ok` with the coverage gone);
`ARCX_CF1_FIXTURES_OPTIONAL=1` turns that into a skip with the same message.
`TestCF1FixturesAbsentFailLoudly` and `TestArcxCF1FixturesAbsentFailLoudly` pin both.
Arc CI never builds the `arcx_engine` tag, so it needs none of them.

**Fixtures** (by role; tests and their output use only the role names):
- `footer`: a footer whose column chunks overlap (pg-1), written by the engine's own
  test helpers;
- `page`: a page whose header contradicts its codec (hd-1b);
- `delta-cap`: a delta page over arcx's 2^24-value cap (hd-1b);
- `schema-depth`: a schema nested past arcx's 128-level cap (sd-1).

**Untagged** (the default build and CI):
- `arcxengine/corrupt_test.go`:
  - status 3 splits at the first newline;
  - only the status decides: status 2 "page: …", "footer: …", "arcx-corrupt:…" and
    "limit: …", and statuses 4, 99 and -1, are all plain errors that fall back;
  - kinds are non-exhaustive (`rows`, a new kind, no kind, empty);
  - every engine message survives `ClientErrText` unchanged, and `SanitizeErrText`
    drops the detail;
  - the carrier needs EIO plus the anchored prefix. It rejects EIO without the
    prefix, the prefix without EIO, a ComputeError imitation, a `%w`-prefixed carrier
    and a non-Errno.
  - `checkFirstBatch`: a refusal on the first batch is returned eagerly; a later
    refusal comes from `Err` after a single replay of the peeked batch; a clean end,
    a plain error or an EINVAL lookalike replays unchanged.
- `api/arcx_refusal_test.go`:
  - JSON, msgpack and the Arrow endpoint answer 500 with the client line only. No
    path, file name, column or "row group" appears.
  - cancel is called, the registry gets the client line, and an arcx failure is
    counted.
  - The msgpack drain gives a 500 on a `%w`-wrapped refusal.
  - The truncation reason is the client line.
- `metrics`: the label-enumerating tests cover the 4 new labels.
- `arcxrouter/stub_test.go`: the stub's new signatures never return a refusal.

**Tagged, through the real engine** (`-tags=duckdb_arrow,arcx_engine`):
- `arcxrouter/corrupt_tagged_test.go`:
  - `TestCF1ServeRefusalIsTerminal`, 12 cases: footer overlap × (count(*), sum,
    GROUP BY, top-N, lazy scan); page × (sum, top-N, first-batch scan); delta-cap ×
    (GROUP BY, filtered count, first-batch scan); schema-depth × count(*). For each:
    - `Run` and `RunArrow` return the refusal with the right kind;
    - `ServeStream` is never called;
    - the outcomes are `[corrupt|limit ×2]`;
    - the spy `OracleDB` gets 0 calls;
    - an Error log names the full path.
  - `TestCF1ServeMidStreamRefusal` (page, limit): a good 64-row-group file in hour 10
    and the refused file in hour 11. Rows arrive first (deterministic: see the test comment),
    then `Err` is the refusal with the base name. `stream_refused` is counted once
    across two `Err` reads, and the log's `files` holds the resolved full path.
    25/25 repeats green.
  - `TestCF1ShadowSkipsTheDuckDBRerun` (eager footer, eager limit, first batch,
    mid-stream): `error_corrupt` only, and the spy gets 0 calls.
  - `TestCF1PlainErrorStillFallsBack`: a junk file gives `error` ×2 in serve, a
    fallback, and in shadow `error` with exactly 1 DuckDB re-run.
  - `TestCF1RefusalIsCheckedBeforeTheRemovedFile` (deep review M1): a refusal whose
    detail spells another plan file's path, with that file removed, is still the
    refusal (`corrupt`, no DuckDB) at the entry, and stays the refusal
    (`stream_refused`, never a removed-file error) mid-stream. The test first proves
    the removed-file check alone would have matched the crafted detail.
- `api/arcx_corrupt_e2e_tagged_test.go`, through the real handlers in serve mode:
  - **eager**: footer sum and count(*), page sum, page top-N, page first-batch scan,
    and depth-129 count(*), each × JSON, msgpack and Arrow. Every response is a 500
    with the exact client line and no leak. `query_engine_executions{duckdb}` does not
    move; `corrupt`/`limit` and arcx failures go +3 each; `served` and `error` do not
    move.
  - **mid-stream**: JSON 200 `truncated` with rows > 0 and the reason ending in the
    client line; msgpack 500 with the client line; Arrow 200 with the truncation
    trailer ending in the client line. `stream_refused` goes +3, `corrupt` +0, and
    DuckDB does not move.
  - **plain**: a junk file makes DuckDB run once and moves `error` +1, and no refusal
    counter moves.

**Mutations** (each applied alone, tagged and untagged suites, reverted by editor):

| Mutation | Killed by |
|---|---|
| M1 `serveQuery` returns (nil, nil) on a refusal (falls back) | `TestCF1ServeRefusalIsTerminal`, `TestArcxCF1EagerRefusalOnEveryWireFormat` |
| M2 status 3 read as plain | 3 arcxengine unit tests, the router serve and shadow tests, the api e2e |
| M3 no first-batch check | `TestCF1ServeRefusalIsTerminal`, `TestArcxCF1EagerRefusalOnEveryWireFormat` |
| M4 carrier without the EIO check | `TestStreamRefusalIsEIOPlusTheAnchoredPrefix` |
| M5 shadow drain refusal → `shadowEngineError` | `TestCF1ShadowSkipsTheDuckDBRerun` (the spy is called) |
| M6 client text from `Error()` instead of the client line | `TestRespondArcxRefusal`, `TestRespondArcxMsgPackDrainErrorOnARefusal`, the api e2e (eager and mid-stream) |

**Binary run.** The tagged `arc` binary was built with the relink nonce, and
`strings` finds `arcx-corrupt:` in it. It ran on scratch storage with
`ARC_TELEMETRY_ENABLED=false ARC_AUTH_ENABLED=false`, stopped by PID.

Serve:
- footer sum and count, delta GROUP BY, delta filtered count (Arrow endpoint) and
  page sum: 500 with the typed line;
- `SELECT c FROM pg` (a good file, then the refused one): JSON 131,072 rows, `truncated`, and the reason;
  msgpack 500; Arrow trailer
  `Arc-Stream-Truncated: arrow reader error after 104448 rows: arcx: corrupt …`;
- metrics: `corrupt` 3, `limit` 2, `stream_refused` 4 of `served` 5. The fifth was a
  JSON stream whose client (`head -c`) disconnected before the refusal.
- `query_engine_executions{duckdb}` stayed at 0. The log names every path at ERR.

Shadow:
- footer sum: DuckDB answered the user (`1998000`, from the overlapping file);
- `error_corrupt` 1, and the ERR log names the file;
- `duckdb` executions = 1, the user's own; there is no re-run.

## Implementation record

- Tech-lead decisions (2026-12-27), all accepted as built:
  - `stream_refused` is a documented subset of `served`, outside the `arcx_serve`
    per-call sum (see the invariant delta);
  - the compile-time tie between Go and `arcx.h`, so a tagged build needs the cf-1
    header;
  - the iceberg `TestGateReopenAbortedPromptPassIsRetried` flake is left alone, with
    real CI as the gate.
- Crafted test fixtures were briefly committed to a work branch and removed; they
  now live in the private engine repo. See the standing rule.
- No startup capability log (design 6).
- **Known cosmetic:** the query registry stores failure text through
  `SanitizeErrText`, which masks quoted spans. Three of the refusal messages contain an
  apostrophe, and the registry shows them masked (measured):
  - "the file's schema is nested or sized beyond arcx's limits" becomes
    `the file'...'s limits`;
  - "the footer's row counts are invalid" and "the footer's schema is malformed" are
    cut to `the footer'...'`.

  The client response goes through `ClientErrText` and is unaffected;
  `TestRefusalMessagesSurviveTheSanitisers` pins that.
- **Mutation log note:** the first M5 run's scripted revert failed, so that first M6
  run carried M5. M6 was rerun alone after M5 was reverted by editor. It is killed by
  `TestRespondArcxRefusal`, `TestRespondArcxMsgPackDrainErrorOnARefusal` and both api
  e2e tests.
- **Fix after the first gates:** `vanishChecked`'s refusal closure captured `h`, `d`
  and `plan`, the plan's SQL included, for the stream's life. It now captures the
  logger, metrics, shape, base path and entries. Narrowing the capture first dropped
  `files` from the first-batch log line; `TestCF1ServeRefusalIsTerminal` caught it, and
  the line now resolves `files` there too.

## Gates (head e4066dc3, macOS arm64, shared machine, every run with `ARC_TELEMETRY_ENABLED=false`)

- `gofmt -l ./internal ./cmd`: empty.
- `go vet ./...`: clean.
- `go vet -tags=duckdb_arrow,arcx_engine` on arcxengine, arcxrouter, api, metrics and
  cmd: clean.
- `go test -tags=duckdb_arrow -count=1 -timeout 2400s ./...`, run alone: **46 ok, 1
  FAIL, 8 without tests.** The failure is
  `internal/iceberg TestGateReopenAbortedPromptPassIsRetried` ("the prompt pass never
  listed measurements"). It is a timing test, and it failed in both full-suite runs
  under load. iceberg's only link to this diff is the metrics package, and only through
  appended labels. Alone it passes: the package `-count=2` passed, and the test
  `-count=3` passed.
- `go test -tags=duckdb_arrow,arcx_engine -count=1` on arcxengine, arcxrouter, api and
  metrics: **4/4 ok** (api 513 s).
- An earlier full run, with the tagged and untagged api suites run at the same time,
  failed `TestDeleteRewriteGateUsesTheRealWidthByDefault` in both. The two suites
  shared `internal/api/.tmp/duckdb_temp_storage_*`, which was the cause. Both api
  suites passed when rerun one after the other.

