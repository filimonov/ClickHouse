# CAS: request counts by object, request and outcome: design and plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or
> superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `system.dimensional_metrics` and the Prometheus endpoint show every request CAS sends to the store, by
kind of object, kind of request and outcome. `system.events` gains three request events that per-query tests need.

**Architecture:** One counter family `cas_requests_total` with labels `object`, `request`, `outcome`, incremented in
`InstrumentedBackend`, the decorator that already wraps every backend. The decorator also increments three new
events. Nothing existing is renamed, removed or recounted.

**Tech stack:** C++, `DimensionalMetrics`, `ProfileEvents`, gtest, one stateless test.

**Spec:** this file. It takes the label vocabulary of
`docs/superpowers/specs/2026-12-03-cas-observability-appendices.md`, section "Label vocabulary of
`cas_requests_total`" (`{#a-labels}`), and replaces decision D3 of
`docs/superpowers/specs/2026-12-03-cas-observability-design.md`: the 33 request events of that draft are not
built. Reason: `S3*` events give the totals, the object events (`CASBlobsWritten`, `CASBlobsReused` and the others)
say what an operation did, and the family gives the split by object per server. Three events remain because four
tests check requests per query on a local-disk pool, where `S3*` events do not exist and `system.blob_storage_log`
has no `HEAD` rows.

Worktree: `/home/mfilimonov/workspace/ClickHouse/cas-pr1`, branch `work/antalya-26.8/cas-observability`. Paths
below are under `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/` unless they start with `src/`,
`tests/` or `docs/`.

## Design {#design}

### Family {#family}

`cas_requests_total`, `MetricType::Counter`, labels `object`, `request`, `outcome`. Per server process, reset at
restart. One increment per backend call, on every backend (S3, GCS, Azure, local, in-memory).

| Label | Values |
|---|---|
| `object` | `blob`, `manifest`, `ref`, `intent`, `server_root`, `gc_state`, `other` |
| `request` | `put` (create if absent, and `publish`), `compare_and_swap` (replace this version), `head`, `get` (`read` and `stream`), `delete` (one key, conditional), `delete_batch` (one request of many keys), `list` (one page) |
| `outcome` | `ok`, `exists`, `conflict`, `miss`, `throttled`, `refused`, `unknown` |

Outcome of a call, first matching row:

| # | The call ended with | `outcome` | Requests |
|---|---|---|---|
| 1 | a value: the object, its metadata, a page, the new version, `Removed`, a batch without an exception | `ok` | all |
| 2 | `RawConflict` on a create | `exists` | `put` |
| 3 | `RawConflict` on a replace; `Mismatch` on a conditional delete | `conflict` | `compare_and_swap`, `delete` |
| 4 | no object: `nullopt` from `head` or `read`; `Gone` from a conditional delete | `miss` | `head`, `get`, `delete` |
| 5 | an exception that is the store's "slow down" answer (HTTP 429, 503 `SlowDown`) | `throttled` | all |
| 6 | an exception that proves the request was not applied (`isDefinitelyRefusedWrite`, `Backend/CasRequests.cpp`; for reads, another 4xx answer) | `refused` | all |
| 7 | any other exception: timeout, connection loss, another 5xx, a local fault, cancellation | `unknown` | all |

- A call that throws is counted, then the exception is rethrown unchanged. Today such a call counts nowhere.
- A `stream` call is `ok` when the stream is acquired; a failure while the body is read is not counted again.
- A batch delete is one count. Its `object` is the object of its keys when they are all of one kind, else `other`.
- Retries inside the S3 client are not visible: the count is per backend call.

### Object of a key {#object}

A new function `CasObject classifyCasObject(const String & key, std::string_view pool_prefix)` next to
`classifyCasNs`, which stays as it is for the old events. It returns the seven objects above. The implementer reads
the key layout (`Formats/CasLayout.h` or where the key builders live) and maps each key family to one object; a key
family not in the vocabulary is `other`. The mapping table goes into the header comment and into the docs.

### Hot path cost {#cost}

`DimensionalMetrics::add` takes a vector of label strings, a shared lock and a hash lookup. The decorator does not
call it per request. At first use it resolves every cell once (`MetricFamily::withLabels` returns a stable
`Metric &`) into a static array indexed by `[object][request][outcome]` (7 x 7 x 7 pointers), and a request does one
`Metric::increment`. Only cells that can occur are created, so `system.dimensional_metrics` has no impossible rows.

### Events {#events}

| Event | Counts |
|---|---|
| `CASBlobHeadRequests` | `head` calls on a blob key, every outcome |
| `CASBlobPutRequests` | `put` and `compare_and_swap` calls on a blob key, every outcome |
| `CASIntentGetRequests` | `get` calls on a blob deletion intent key, every outcome |

Each equals the sum over `outcome` of its cells of the family, counted from the same code. They count thrown calls
too, unlike the old events next to them. Old events (`CASBlobHead`, `CASBlobHeadMiss`, `CASBlobPut`,
`CASBlobIntentGet` and the rest of `cas_event_table`) keep their increments.

### Non-goals {#non-goals}

No other request events. No removal or rename of an old event. No `disk` label: the decorator knows the pool prefix,
not the disk, and two disks of one process are rare; adding the label later adds a label, it does not rename one.
No change to `cas_log`, `cas_gc_log`, retries or request code.

## Global constraints {#constraints}

- Allman braces; no `sleep`; comments only for a non-obvious reason; unit-test names start with `CAS`.
- Descriptions say what is counted and the boundary, in one or two sentences.
- Gates: `CAS*` in `build` and `build_asan` (filter exactly `CAS*`), Fast-test compile of the touched product files
  in `build_fast`; `ninja` without `-j`; logs in the build directory; one build at a time.
- Commits: exact files, trailers written by hand in this order, no `-s`: `Signed-off-by: Mikhail Filimonov
  <mfilimonov@altinity.com>` then `Co-Authored-By: Claude Fable 5.2 <noreply@anthropic.com>`. No push.

## Review focus {#review-focus}

1. A call that throws: counted once with the right outcome, and the caller sees the same exception object type and
   message as before.
2. A throttling answer from S3 and from GCS: classified `throttled`, not `unknown`.
3. A mixed batch delete (manifest keys and a ref key): one count under `other`.
4. Two pools in one process: one family, counts add up; no double registration of the family.
5. A key under a prefix that contains an object's directory name (pool prefix `x/blobs/pool`): classified by the
   components after the prefix, as `classifyCasNs` does.

## Tasks {#tasks}

### Task 1: vocabulary, classifier, family {#task-1}

**Files:**
- Create: `Backend/CasRequestMetrics.h`, `Backend/CasRequestMetrics.cpp`
- Test: `src/Disks/tests/gtest_cas_request_metrics.cpp` (new)

**Interfaces:**
- Produces: `enum class CasObject`, `enum class CasRequest`, `enum class CasRequestOutcome` (the values above, in
  that order); `CasObject classifyCasObject(const String & key, std::string_view pool_prefix)`;
  `void countCasRequest(CasObject, CasRequest, CasRequestOutcome)`; `CasRequestOutcome
  classifyCasRequestException(CasRequest, const std::exception_ptr &)`; for tests, `double
  casRequestCount(CasObject, CasRequest, CasRequestOutcome)`.

- [ ] **Step 1: failing tests:**
  - `CASRequestMetrics.ClassifiesEveryKeyFamily`: one key built by each key builder of the layout, with pool
    prefixes `""`, `"pool"` and `"x/blobs/pool"`; expected object per the mapping table.
  - `CASRequestMetrics.CountsACell`: `countCasRequest(Blob, Head, Miss)` twice raises
    `casRequestCount(Blob, Head, Miss)` by 2 and no other cell.
  - `CASRequestMetrics.FamilyIsACounterWithThreeLabels`: through `DimensionalMetrics::Factory::forEachFamily`, the
    family `cas_requests_total` exists once, type counter, labels `object`, `request`, `outcome`.
  - `CASRequestMetrics.ClassifiesExceptions`: a throttling exception of the S3 client as the code base builds it in
    tests (find an existing test that fabricates an `S3Exception` or the CAS store error with an HTTP code), a
    definite refusal (`isDefinitelyRefusedWrite` true), a timeout: `throttled`, `refused`, `unknown`.
- [ ] **Step 2:** build, run, see them fail (missing symbols first, then assertions).
- [ ] **Step 3:** implement. Find how the CAS backend surfaces the HTTP status or the S3 error code of a failed
  request (`Backend/CasObjectStorageBackend.cpp`, `Backend/CasRequests.cpp`); if the throttling answer cannot be
  told apart there, stop and report what is available rather than guess from message text.
- [ ] **Step 4:** run: pass.
- [ ] **Step 5:** commit: `Add the cas_requests_total metric family`.

### Task 2: count in the decorator, three events {#task-2}

**Files:**
- Modify: `Backend/CasInstrumentedBackend.h`, `Backend/CasInstrumentedBackend.cpp`, `src/Common/ProfileEvents.cpp`,
  `docs/en/antalya/metrics_and_events.md`
- Test: `src/Disks/tests/gtest_cas_request_metrics.cpp`, on the in-memory backend wrapped by `InstrumentedBackend`

**Interfaces:**
- Consumes: task 1.

- [ ] **Step 1: failing tests** (deltas of `casRequestCount` and of the events around the calls):
  - `CASRequestMetrics.PutCreateThenExists`: two creates of one blob key: `put/ok` 1, `put/exists` 1,
    `CASBlobPutRequests` 2; the old `CASBlobPut` 1 and `CASBlobPutDeduplicated` 1 still hold.
  - `CASRequestMetrics.CompareAndSwapOkAndConflict`: on a `gc_state` key: `compare_and_swap/ok` 1, `/conflict` 1.
  - `CASRequestMetrics.HeadHitAndMiss`: `head/ok` 1, `head/miss` 1, `CASBlobHeadRequests` 2.
  - `CASRequestMetrics.GetHitMissAndStream`: on an intent key: `get/ok` 2 (a read and a stream), `get/miss` 1,
    `CASIntentGetRequests` 3.
  - `CASRequestMetrics.ConditionalDeleteAnswers`: `delete/ok`, `delete/miss`, `delete/conflict`, 1 each.
  - `CASRequestMetrics.BatchDeleteOneKindAndMixed`: a batch of 3 manifest keys: `manifest/delete_batch/ok` 1; a
    batch of 3 manifest keys and 1 ref key: `other/delete_batch/ok` 1.
  - `CASRequestMetrics.ListPage`: `list/ok` 1 under the object of the prefix.
  - `CASRequestMetrics.ThrownCallIsCountedAndRethrown`: an inner backend that throws a timeout from `head` and a
    refusal from `write` (a small test backend in the test file): `head/unknown` 1, `put/refused` 1,
    `CASBlobHeadRequests` 1, `CASBlobPutRequests` 1, and `EXPECT_THROW` sees the original exception code.
- [ ] **Step 2:** build, run, see them fail with 0.
- [ ] **Step 3:** register the three events; in each decorator method count the family cell and the event, with the
  exception path counted and rethrown (`throw;`). Keep every `incrementCasEvent` call.
- [ ] **Step 4:** run the new tests, `CASBackend*`, `CASObservability*`, `CASBulkDelete*`: pass, old expectations
  untouched.
- [ ] **Step 5:** commit: `Count CAS requests by object, request and outcome`.

### Task 3: docs and a stateless test {#task-3}

**Files:**
- Modify: `docs/en/antalya/metrics_and_events.md` (a section for the family: labels, values, the outcome table, the
  object mapping), with header anchors
- Create: a stateless test with `./tests/queries/0_stateless/add-test cas_requests_family.sh`, modelled on
  `tests/queries/0_stateless/05486_cas_blob_intent_requests.sh` (same tags)

- [ ] **Step 1:** the test inserts into a CAS table and prints booleans: `system.dimensional_metrics` has a row
  `cas_requests_total` with `object = 'blob'`, `request = 'put'`, `outcome = 'ok'` and a positive value; the labels
  of the family are exactly the three; per `query_log`, the insert's `CASBlobPutRequests` equals its
  `CASBlobsWritten`, and its `CASBlobHeadRequests` equals `CASBlobsWritten + CASBlobsReused`. Read the columns of
  `system.dimensional_metrics` from `src/Storages/System/StorageSystemDimensionalMetrics.cpp` first.
- [ ] **Step 2:** do not start a server; say the test was not run. Run the local style functions for a new test.
- [ ] **Step 3:** commit: `Document and test the cas_requests_total family`.

### Task 4: gates {#task-4}

- [ ] `build`: `ninja clickhouse unit_tests_dbms`, `CAS*`. `build_asan`: build, `CAS*`, no sanitizer line.
  `build_fast`: compile the touched product files.

## Revision 2 {#revision-2}

Review round 1 (`tmp/gc-bastille/review/observability/sol_plan3b.findings.txt`, sol, REJECT, 5 MAJOR). This
revision is binding and overrides the text above where they differ.

### Scope: calls of the CAS backend primitives {#r2-scope}

The family counts invocations of the eight backend primitives that pass `InstrumentedBackend`: `read`, `stream`,
`head`, `list`, `write`, `publish`, `remove`, `removeManyWriteOnce`. It is not a count of HTTP requests: one
invocation can issue none or several. Not counted, and said so in the description and the docs:
- reads of part data (`ContentAddressedMetadataStorage.cpp:2228`): the ordinary disk read path, `S3GetObject`;
- staging uploads, reads and cleanup (`ContentAddressedTransaction.cpp:1196`, `:912`, `:231`) and staging sweeps
  (`Pool/CasServerRoot.cpp:2299`, `:2311`);
- `probeSentinelRaw` and `checkPoolPreconditions` (mount-time probes).

### Outcomes: five values {#r2-outcomes}

`ok`, `exists`, `conflict`, `miss`, `error`. The split of failures into throttled, refused and unknown is dropped:
the exception does not carry the HTTP status or error name on every path (`src/IO/ReadBufferFromS3.cpp:767`,
`src/IO/S3/getObjectInfo.cpp:166`; a bodyless throttling answer becomes `UNKNOWN` in the SDK), so a `throttled`
count would be a lower bound that reads as a total. Throttling stays where the client counts it
(`S3ReadRequestsThrottling`, `S3WriteRequestsThrottling`). No `classifyCasRequestException`.

| The call ended with | `outcome` | Requests |
|---|---|---|
| a value: the object, its metadata, a stream, a page, the new version, `Removed`, `DeleteMarker`, a batch without an exception | `ok` | all |
| `RawConflict` on a create | `exists` | `put` |
| `RawConflict` on a replace; `Mismatch` on a conditional delete | `conflict` | `compare_and_swap`, `delete` |
| no object: `nullopt` from `head` or `read`, a null stream from `stream`, `Gone` from a conditional delete | `miss` | `head`, `get`, `delete` |
| any exception | `error` | all |

### Object of a key: fixed mapping {#r2-objects}

Pool-relative, first match (`Formats/CasLayout.h:148`, `:191`, `:235`, `:295`, `:363`, `:371`, `:470`, `:518`):

| `object` | Key families |
|---|---|
| `blob` | `blobs/`, including legacy `.meta` siblings |
| `manifest` | `cas/manifests/` |
| `ref` | `cas/ns/stream/` logs and snapshots; `cas/ns/state/` checkpoints and files; loose `roots/` objects |
| `intent` | `blob-intents/`, its probe subtree included |
| `server_root` | `gc/server-roots/` (owner, epoch, mount); tested before the general `gc/` rule |
| `gc_state` | the rest of `gc/`: state, heartbeat, maintenance cursor, generation seals, runs, outcomes |
| `other` | `cas/ref_catalog`, `_pool_meta`, top-level `_probe/`, `staging/`, any other key |

### Counting rules {#r2-rules}

- One function-local static holds the registration and the cell array, shared by every pool of the process
  (`DimensionalMetrics::Factory::registerMetric` does not deduplicate names). It is initialized in the decorator's
  constructor, before any delegated call, so an allocation failure cannot replace a call's result or exception.
- Counting does not throw and adds no cancellation check. The exception path is `catch (...) { count; throw; }`.
- The three new events count every invocation, thrown ones included. Old events keep their place and stay
  success-only.

### Tests, corrected {#r2-tests}

- Fixtures: `openRequestsForTest` (`src/Disks/tests/cas_test_helpers.h:155`), the `CASInstrumentedBackend`
  examples (`gtest_cas_backend.cpp:530`, `:589`), intent and prefix examples (`gtest_cas_observability.cpp:604`,
  `:633`), mixed batches (`gtest_cas_bulk_delete_backend.cpp:120`), fault injection of the in-memory backend
  (`Backend/CasInMemoryBackend.h:146-151`).
- `ClassifiesEveryKeyFamily` uses the mapping above, one key per family, with the three prefixes.
- `ClassifiesExceptions` is dropped. `ThrownCallIsCountedAndRethrown` becomes two tests: through `CasOperation`, a
  refused write returns `Refused` and counts `put/error` 1 (`Backend/CasRequests.cpp:1414` converts the exception);
  through an outer forwarding test backend that wraps the decorator, a thrown `head` reaches the caller with the
  same exception type and message and counts `head/error` 1.
- Added: `StreamOfAbsentKeyIsAMiss` (`get/miss`), `DeleteMarkerIsOk` (`delete/ok`), `PublishCountsAsPut`,
  `TwoPoolsShareOneFamily` (two pools with different prefixes; the family exists once and the counts add up),
  `CancelledCallIsAnError` (a call whose inner backend throws the cancellation exception: `error`, rethrown).
- Family and classifier tests fail to compile before task 1; say so in the red evidence. Cell tests fail with 0.
- Stateless test: only for a fresh insert of new data into a local-disk CAS table, without retries: positive
  counts; `CASBlobPutRequests` equals `CASBlobsWritten`; `CASBlobHeadRequests` equals `CASBlobsWritten +
  CASBlobsReused`. For the second insert of the same rows only inequalities: `CASBlobPutRequests >=
  CASBlobsWritten`, `CASBlobHeadRequests >= CASBlobHead + CASBlobHeadMiss`. Trusted reuse and retries are covered by
  the unit tests, not here.

## Amendments from review round 2 {#amendments-2}

Review: `tmp/gc-bastille/review/observability/sol_plan3b_r2.findings.txt` (sol, APPROVE WITH CHANGES, 2 MINOR).
Binding.

1. A normal return from `publish` (it returns `void`) is `put/ok`.
2. Two more unit tests: `TrustedAdoptionSendsNoBlobRequests` (the setup of the trusted adoption test,
   `src/Disks/tests/gtest_cas_part_write.cpp:970`: the blob cells and the three events do not move) and
   `FailedAttemptThenSuccess` (a fault injected once into a blob `put`, then the retry succeeds: `put/error` 1,
   `put/ok` 1, `CASBlobPutRequests` 2).
