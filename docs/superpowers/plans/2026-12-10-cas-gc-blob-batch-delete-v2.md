# CAS GC batched conditional blob deletes (v2) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Phase 12 of the CAS GC round sends blob body deletes as one-shot conditional `DeleteObjects` batches in front of the unchanged single-key delete.

**Architecture:** A batch wave runs before today's per-entry code in `Gc::redeleteBlobs` and settles only keys the store answered `Removed` or `Gone`. Everything else, including every failure, falls through to the existing code. A failed or slow batch pauses batching for 10 minutes. A mount probe can only turn batching off.

**Tech Stack:** C++ (ClickHouse, AWS SDK S3), gtest (`unit_tests_dbms`, filter `CAS*`), pytest integration tests.

**Spec:** `/home/mfilimonov/workspace/ClickHouse/master/docs/superpowers/specs/2026-12-09-cas-gc-blob-batch-delete-v2-design.md`

## Global Constraints

- Worktree `/home/mfilimonov/workspace/ClickHouse/cas-pr1`, branch `work/antalya-26.8/cas-gc-blob-batch-delete-v2`, created from `c0713b1de97c`.
- Reference implementation to port pieces from: commit `5b23ca923d3a` in the same repository. Read it with `git show 5b23ca923d3a:<path>`. Port only what a task names. Do not port: `measureDeleteRequest.h`, `cas_gc_blob_delete_max_keys_in_flight`, `configuredBatchDeleteKeyLimit`, `pinConditionalBatchDeleteSupport`, `ConditionalDeletePurpose`, any change to `removeObjectIfTokenMatchesImpl` or to `BlobStorageLogWriter`.
- No new setting, no new profile event, no change to the single-key conditional delete.
- CAS paths below are relative to `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/`.
- Allman braces. Comments say why, one or two lines, no history, no references to plans or reviews. Say "exception", not "crash". Write function names as `f`, not `f()`.
- Tests: new gtest suites start with `CAS`. A test that expects `LOGICAL_ERROR` is a death test in its own `*DeathTest` suite. No `sleep` to order threads.
- Build: `flock /home/mfilimonov/workspace/ClickHouse/master/tmp/ninja.lock ninja -C build unit_tests_dbms > build/build_bd2_taskN.log 2>&1` (no `-j`). Run: `build/src/unit_tests_dbms --gtest_filter='<suite>*' > build/test_bd2_taskN.log 2>&1`. Before the commit of a task also run the filter `CAS*` and require `GTEST_EXIT=0`.
- Commits: exact files only (`git add <file>...`, never `-A`), no amend, no rebase. Message: imperative subject up to 72 characters, body only for the why. Trailers typed by hand, in this order, nothing else:
  ```
  Signed-off-by: Mikhail Filimonov <mfilimonov@altinity.com>
  Co-Authored-By: Claude Fable 5.2 <noreply@anthropic.com>
  ```
  A commit that ports code from `5b23ca923d3a` says so in the body: "Ports the request and response handling of https://github.com/Altinity/ClickHouse/pull/2534."
- Nothing is pushed.

## Review Focus

- A store answers a batch after the client timed out, while single-key deletes of the same keys run: every row still gets exactly one outcome, from the single-key answer.
- A batch answers `Mismatch` for a key whose token is in fact current (store bug): the single-key delete removes the body, and batching turns off for the life of the `Gc`.
- A response that omits a key or names a foreign key: nothing from it is recorded.
- `cas_gc_io_concurrency` above 750, or a shard smaller than `2 * concurrency`: no batch request is sent and the code path is today's.
- A mount on a store that refuses `DeleteObjects` with `ETag` in any way: the mount opens.

---

### Task 1: Conditional batch delete in `S3ObjectStorage`

**Files:**
- Modify: `src/Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h`, `IObjectStorage.cpp`
- Modify: `src/Disks/DiskObjectStorage/ObjectStorages/S3/S3ObjectStorage.h`, `S3ObjectStorage.cpp`
- Test: `src/Disks/tests/gtest_cas_s3_conditional_batch_delete.cpp` (new; add to the same CMake glob the other `gtest_cas_*` files use)

**Interfaces:**
- Produces, in `IObjectStorage.h`:
  ```cpp
  struct ConditionalRemoveObject
  {
      StoredObject object;
      std::string expected_token;
  };

  /// One entry per input object, in input order. An empty entry means the store gave no usable answer for that key.
  /// Throws for a request-level failure and for a response that does not name every requested key exactly once.
  virtual std::vector<std::optional<ConditionalRemoveResult>> removeObjectsIfTokensMatch(
      std::vector<ConditionalRemoveObject> && objects, const ObjectStorageControlRequest & request);
  ```
  The default implementation throws `NOT_IMPLEMENTED`.
- `S3ObjectStorage` overrides it.

- [ ] **Step 1: Write failing tests** in suite `CASS3ConditionalBatchDelete`, against the scripted S3 server used by `src/Disks/tests/gtest_cas_s3_bulk_delete.cpp` at `5b23ca923d3a` and by the existing bulk delete tests at `c0713b1de97c` (find the fixture with `git grep -n ScriptedS3Server c0713b1de97c -- src`):
  - `RequestCarriesOneETagPerKey`: three objects, the XML body has three `<Object>` elements, each with its `<Key>` and its `<ETag>`.
  - `MapsPerKeyAnswers`: `<Deleted>` → `Removed`; `<Error><Code>PreconditionFailed` → `Mismatch` (the existing `ConditionalRemoveResult` value for a refused precondition); `<Error><Code>NoSuchKey` → not found; `<Error><Code>SlowDown`, `InternalError`, `NoSuchBucket`, `AccessDenied` → empty entry.
  - `MissingKeyIsMalformed`, `RepeatedKeyIsMalformed`, `ForeignKeyIsMalformed`: the call throws `CORRUPTED_DATA`.
  - `DeleteMarkerRaises`: `<Deleted>` with `<DeleteMarker>true` throws `CAS_DELETE_MARKER`.
  - `DeleteMarkerWinsOverMalformedResponse`: a response with a delete marker for key A and no entry for key B throws `CAS_DELETE_MARKER`.
  - `SlowFirstByteIsNotResent`: the server delays the first byte by 400 ms; exactly one `POST` arrives and the call succeeds.
  - `RequestFailureThrows`: HTTP 503 `SlowDown` for the whole request throws, and exactly one `POST` arrived.
  - `LogsOneDeleteRowPerKey`: with a `BlobStorageLogWriter` attached, one `Delete` event per key (follow how the plain batch delete test checks it).
- [ ] **Step 2: Run them, expect compile failure or FAIL.**
- [ ] **Step 3: Implement.** Port `makeConditionalDeleteRequest`, `sendConditionalDeleteRequest` and `parseConditionalDeleteResponse` from `5b23ca923d3a:src/Disks/DiskObjectStorage/ObjectStorages/S3/S3ObjectStorage.cpp` with these changes:
  - result type `std::vector<std::optional<ConditionalRemoveResult>>`; a per-key error other than a precondition failure (`S3::isPreconditionFailedError` or the code string it accepts) and other than the code `NoSuchKey` gives an empty entry;
  - the parser scans for a delete marker of a requested key before it validates the shape;
  - no elapsed-time measurement: write the `blob_storage_log` rows the way `removeObjectsIfExistImpl` does at `c0713b1de97c`;
  - the client is `getSingleAttemptClient(request.attempt_timeout_ms, request.connect_timeout_cap_ms, /*disable_adaptive_timeouts=*/true)` when `request.profile == ObjectStorageRetryProfile::SingleAttempt`; otherwise the ordinary client under `refreshAndRetryOnExpiredCredentials`;
  - the store's `NotImplemented` becomes `ErrorCodes::NOT_IMPLEMENTED`; every other request error stays the `S3Exception` it is.
- [ ] **Step 4: Run the suite and `CAS*`, expect PASS.**
- [ ] **Step 5: Commit.**

### Task 2: The verb in the CAS backend chain and in `CasOperation`

**Files:**
- Modify: `Backend/CasBackend.h`, `Backend/CasObjectStorageBackend.{h,cpp}`, `Backend/CasInMemoryBackend.{h,cpp}`, `Backend/CasInstrumentedBackend.{h,cpp}`, `Backend/CasThrottlingBackend.h`, `Backend/CasRequests.{h,cpp}`
- Test: `src/Disks/tests/gtest_cas_conditional_batch_remove.cpp` (new)

**Interfaces:**
- Consumes: `IObjectStorage::removeObjectsIfTokensMatch` (Task 1).
- Produces, in `Backend/CasBackend.h`:
  ```cpp
  struct RawConditionalRemove
  {
      String key;
      String expected_token;
  };

  /// One entry per input key, in input order; empty where the store settled nothing for that key.
  /// A decorator must forward it. The default throws NOT_IMPLEMENTED.
  virtual std::vector<std::optional<RawRemoval>> removeManyIfTokensMatch(
      const std::vector<RawConditionalRemove> & removals, TransportAccess & access);
  ```
- Produces, in `Backend/CasRequests.h`:
  ```cpp
  /// One conditional batch. Entry i is set only when the store answered Removed or Gone or Mismatch for removals[i].
  /// A delete marker for any key throws CAS_DELETE_MARKER, as `remove` does.
  std::vector<std::optional<Removal>> removeManyIfTokensMatch(
      const std::vector<RawConditionalRemove> & removals, const Retry & policy);
  ```

- [ ] **Step 1: Write failing tests** in suite `CASConditionalBatchRemove`:
  - `InMemoryAnswersPerKey`: matching token → `Removed`, stale token → `Mismatch` and the object stays, absent key → `Gone`.
  - `InMemoryHonoursDeleteMarkers`: with `setSimulateDeleteMarkers(true)` the operation throws `CAS_DELETE_MARKER`.
  - `DefaultBackendThrowsNotImplemented`: a minimal `Backend` subclass that does not override the verb.
  - `ObjectStorageBackendEmulatedThrowsNotImplemented`.
  - `InstrumentedCountsOneBulkRequest`: `CASBulkDeleteRequests` grows by 1 per call (model on `CASBulkDeleteBackend.InstrumentedCountsOneRequestAndOneDeletePerKeyClass`).
  - `ThrottlingBackendForwards`.
  - `OperationSendsOneAttempt`: an in-memory backend armed to fail the first call with a `NETWORK_CONNECTION` exception whose text contains `Timeout`; `removeManyIfTokensMatch(removals, Retry::once())` throws and the backend saw exactly one call.
  - `OperationStopsWhenBackgroundStopped`: follows the existing test of `removeManyWriteOnce` for a stopped background owner.
- [ ] **Step 2: Run, expect FAIL.**
- [ ] **Step 3: Implement.**
  - `ObjectStorageBackend`: native S3 mode maps `RawConditionalRemove` to `ConditionalRemoveObject` with the same key-to-object and token conversions `remove(key, token, access)` uses, calls `removeObjectsIfTokensMatch`, maps results with the function `remove` uses (`toRawRemoval` or its equivalent at `c0713b1de97c`). Emulated mode throws `NOT_IMPLEMENTED`.
  - `InMemoryBackend`: loops over its single-key conditional remove under one lock acquisition per key; supports the existing fault hooks of `removeManyWriteOnce` (armed failure fires once, before any delete).
  - `CasOperation::removeManyIfTokensMatch`: same shape as `removeManyWriteOnce` (`throwIfBackgroundStopped`, key-count check against `bulkDeleteKeyLimit`, `readLoop("removeManyIfTokensMatch", subject, policy, ...)`), `chassert` that the keys are distinct, maps `RawRemoval::DeleteMarker` to the `CAS_DELETE_MARKER` exception through the helper `remove` uses.
- [ ] **Step 4: Run the suite and `CAS*`, expect PASS.**
- [ ] **Step 5: Commit.**

### Task 3: Mount probe and the `Pool` verdict

**Files:**
- Modify: `Backend/CasProbe.{h,cpp}`, `Pool/CasPool.{h,cpp}`, `Tools/CasMigratePool.cpp`
- Test: extend `src/Disks/tests/gtest_cas_probe.cpp`

**Interfaces:**
- Consumes: `CasOperation::removeManyIfTokensMatch` (Task 2).
- Produces:
  ```cpp
  // Backend/CasProbe.h
  /// True only if the store enforced the per-key token in one conditional batch. Never throws for a store answer.
  bool probeConditionalBatchDelete(CasOperation & op, const String & probe_prefix);

  // Pool/CasPool.h, PoolConfig
  /// Test seam: overrides the probe verdict and skips the probe.
  std::optional<bool> conditional_batch_delete_for_test;
  /// False for tools that never delete blob bodies.
  bool probe_conditional_batch_delete = true;

  // Pool/CasPool.h, Pool
  bool conditionalBatchDeleteSupported() const;
  ```

- [ ] **Step 1: Write failing tests** in suite `CASProbe` (names prefixed `ConditionalBatch`):
  - `Passes`: in-memory backend with the verb; verdict true; no probe object is left under the prefix.
  - `IgnoredTokenFails`: a backend wrapper that removes the stale-token key and answers `Removed`; verdict false, the mount opens.
  - `RefusalLeavesMountOpen` for each of: `NOT_IMPLEMENTED`, an `S3Exception` named `InvalidRequest`, `InvalidArgument`, `MalformedXML`, `AccessDenied`; a `NETWORK_CONNECTION` timeout; `CORRUPTED_DATA`. `Pool::open` succeeds and `conditionalBatchDeleteSupported()` is false.
  - `SendsOneBatchAttempt`: the wrapper counts one call for a timeout.
  - `NotRunWhen`: dialect `Generation`; `skip_access_check`; `bulkDeleteKeyLimit() < 4`; read-only mount; `probe_conditional_batch_delete = false`. In each the wrapper saw no batch call and the verdict is false.
  - `TestOverrideSkipsProbe`: `conditional_batch_delete_for_test = true` gives verdict true with no batch call.
- [ ] **Step 2: Run, expect FAIL.**
- [ ] **Step 3: Implement.** Model the object setup and cleanup on `probeConditionalBatchDelete` at `5b23ca923d3a:.../Backend/CasProbe.cpp` (three objects written, one replaced so that its first token is stale, a fourth key absent). Differences:
  - the batch goes through `op.removeManyIfTokensMatch(removals, Retry::once())`;
  - expected result: entries 0 and 1 `Removed`, entry 2 `Mismatch` and a `head` still finds the object, entry 3 `Gone`;
  - every exception except `LOGICAL_ERROR` is caught: `LOG_WARNING` with the reason, return false. Setup writes are inside the same `try`;
  - cleanup removes whatever is left with single-key deletes, best effort, exceptions logged;
  - one `LOG_INFO` line states the verdict in both cases.
  In `Pool::open`: after `runCapabilityProbe`, compute the verdict (override, else gates, else probe) and store it in a `const bool` member. `Tools/CasMigratePool.cpp` sets `probe_conditional_batch_delete = false`.
- [ ] **Step 4: Run `CASProbe*` and `CAS*`, expect PASS.**
- [ ] **Step 5: Commit.**

### Task 4: Batch wave in `Gc::redeleteBlobs`

**Files:**
- Modify: `Gc/CasGc.h`, `Gc/CasGc.cpp`
- Test: `src/Disks/tests/gtest_cas_gc_blob_batch_delete.cpp` (new)

**Interfaces:**
- Consumes: `CasOperation::removeManyIfTokensMatch` (Task 2), `Pool::conditionalBatchDeleteSupported`, `PoolConfig::conditional_batch_delete_for_test` (Task 3).
- Produces, private in `Gc`:
  ```cpp
  static constexpr size_t kBlobBatchMaxKeysInFlight = 1500;
  static constexpr uint64_t kBlobBatchPauseMs = 10 * 60 * 1000;

  /// Keys per conditional batch request for a shard call of `entries` rows; below 2 means no batch wave.
  size_t blobBatchKeysPerRequest(size_t entries, size_t concurrency) const;

  bool blob_batch_off_ = false;          /// until unmount: the store mis-compared a token inside a batch
  uint64_t blob_batch_paused_until_ms_ = 0;
  ```
  `RedeleteRoundContext` gains `uint64_t & delete_requests`, `& delete_request_keys`, `& delete_fallback_keys`, `std::optional<uint64_t> & delete_keys_per_request`.

- [ ] **Step 1: Write failing tests** in suite `CASGcBlobBatchDelete`. Fixture: in-memory pool with `conditional_batch_delete_for_test = true`, `gc_io_concurrency = 4`, an injected clock through the existing `now_ms_fn` seam, and a backend wrapper that records every `removeManyIfTokensMatch` and `remove` call with its keys and tokens, tracks the peak number of batch keys in flight, and can script per-call answers. Build pending blob rows the way `src/Disks/tests/gtest_cas_gc_redelete_concurrency.cpp` does.
  - `KeysPerRequest`: with concurrency 4 and no other cap: `N` = 1 → 0 batches; 7 → 0 batches; 8 → 4 requests of 2 keys; 10 → 4 requests of 2 keys and 2 single-key deletes; 4000 → requests of 375 keys.
  - `CapsApply`: `gc_bulk_delete_chunk_keys = 3` → 3 keys per request; `bulkDeleteKeyLimit` 5 → 5; concurrency 1000 → no batch.
  - `PeakKeysInFlightBounded`: concurrency 16, `N` = 5000: the recorded peak is at most 1500.
  - `RemovedAndGoneAreRecordedFromTheBatch`: outcomes `Deleted` and `Absent`, no single-key call for those keys.
  - `MismatchIsConfirmedBySingleKey`: batch answers `Mismatch`; the single-key call carries the same token; single-key `Mismatch` records `Replaced` and batching stays allowed.
  - `MismatchThenRemovedTurnsBatchingOff`: single-key answers `Removed`; outcome `Deleted`; the next round and a round 11 minutes later send no batch.
  - `UnsettledKeyGoesSingleKeyAndPauses`: the batch leaves one entry empty; that key gets a single-key call with the same token; a round 9 minutes later sends no batch; a round 10 minutes later does.
  - `FailedBatchFallsBackAndStopsLaterBatches`: with inline execution (concurrency 1) the first batch throws a `NETWORK_CONNECTION` exception; no later batch is sent in the call; every entry gets a single-key call; the round commits; pause starts.
  - `SlowBatchPauses`: the wrapper advances the injected clock by more than half of `attempt_timeout_ms` inside a batch call; the round commits; pause starts.
  - `FailedSingleKeyFailsRoundAndKeepsOtherOutcomes`: one single-key delete throws; the round fails with that exception; the other entries' `BlobDelete` events are emitted; the pause state is updated.
  - `DeleteMarkerFailsRoundWithoutSingleKeyWave`: a batch throws `CAS_DELETE_MARKER`; the round fails with it; no single-key call was made for unsettled keys; outcomes of chunks that settled are applied.
  - `EnqueueRefusalInBatchWave`: `io_pool_refuse_at_for_test` set to chunk index 1; chunk 0 settles; the rest go to the single-key wave.
  - `NoBatchWithoutProbeVerdict`: `conditional_batch_delete_for_test = false` → zero batch calls, byte-identical call sequence to the single-key path.
  - `PhaseMetrics`: `delete_requests`, `delete_request_keys`, `delete_fallback_keys` (tail not counted), `delete_keys_per_request` present with a batch wave and absent without; `jobs_scheduled` counts pool jobs of both waves.
  - Suite `CASGcBlobBatchDeleteDeathTest`, `LogicalErrorFromBatchPropagates`: a batch throws `LOGICAL_ERROR`.
- [ ] **Step 2: Run, expect FAIL.**
- [ ] **Step 3: Implement in `Gc::redeleteBlobs`.**
  - Keep the existing body as the single-key wave. Make it iterate over a `std::vector<size_t> todo` of entry indices instead of `0..entries.size()`; `io_results`, `io_errors` stay indexed by entry.
  - Before it, when `store->conditionalBatchDeleteSupported() && !blob_batch_off_ && now >= blob_batch_paused_until_ms_` and `k >= 2`: run the batch wave. One job per chunk (inline when `concurrency <= 1`), same `ThreadPoolCallbackRunnerLocal`, thread group check and `openRequests().resume(admitted_generation)` as the single-key jobs. A job: return if the shared `std::atomic<bool> batch_failed` is set; measure the wall time of the call with `now_ms_fn` (the same injected clock the pause uses); call `removeManyIfTokensMatch(chunk, Retry::once())`; store `Removed`/`Gone` into `io_results[i]` and mark entry `i` settled; remember entries answered `Mismatch` in a per-entry flag; on `LOGICAL_ERROR` or `CAS_DELETE_MARKER` store the exception as the wave error; on any other exception set `batch_failed`.
  - After the wave joins: if there is a wave error, apply the outcomes of settled entries, update the pause state, rethrow. Otherwise `todo` = unsettled entries plus the `N % k` tail.
  - After the single-key wave, before the existing rethrow: if any entry flagged `Mismatch` by the batch has `io_results[i].del == Removal::Removed` → `blob_batch_off_ = true`, one warning. Else if `batch_failed`, or an answered batch left a non-`Mismatch` entry unsettled, or the longest batch time exceeds `attempt_timeout_ms / 2` → `blob_batch_paused_until_ms_ = now + kBlobBatchPauseMs`, one warning with the cause.
  - `runRegularRound`: pass the four counters, write the four keys into the `pending_deletes` phase row next to `jobs_scheduled`.
- [ ] **Step 4: Run both suites, `CASGc*` and `CAS*`, expect PASS.** The existing redelete suites must pass unchanged.
- [ ] **Step 5: Commit.**

### Task 5: Docs

**Files:**
- Modify: `docs/en/antalya/cas/architecture/garbage-collection.md` (Phase 12, keep its bullet template: Runs on / Reads / Writes / Safety / Fails the round if / Observability), `docs/en/operations/system-tables/cas_gc_log.md` (four keys), `docs/en/antalya/cas/operations/bucket-requirements.md` (the store requirement, the probe, what pauses or turns off batching), `docs/en/antalya/cas/configuration.md` and the description string of `gc_bulk_delete_chunk_keys` in `ContentAddressedSettings.cpp` (caps blob batches too; `1` turns them off together with the other batch deletes).

- [ ] **Step 1: Write the text from the spec sections Behavior, Probe, Observability.** Plain words, no invariant tags, every heading keeps its `{#anchor}`. State the arithmetic with the two worked values (16 workers → 93 keys, 48 → 31).
- [ ] **Step 2: Build is not needed; run `CASContentAddressedSettings*` if the description string changed, expect PASS.**
- [ ] **Step 3: Commit.**

### Task 6: Integration test on RustFS

**Files:**
- Create: `tests/integration/test_cas_gc_blob_batch_delete/__init__.py`, `test.py`, `configs/storage_conf.xml`

Model the cluster setup on `tests/integration/test_cas_gc_conditional_batch_delete/` at `5b23ca923d3a` and on `tests/integration/test_cas_gc_bulk_delete/` at `c0713b1de97c`. Two disks are not needed.

- [ ] **Step 1: Write the test.** `cas_gc_io_concurrency = 4`. Budget: under 60 s wall time.
  - `test_drop_deletes_bodies_in_batches`: a table with at least 64 blobs, one of them larger than the multipart threshold configured for the disk (set a small `s3_min_upload_part_size` / `s3_max_single_part_upload_size` so that a few MiB body is multipart; assert its `ETag` contains `-`). `DROP TABLE ... SYNC`, run GC rounds with a 1 s pause until no object is left under `blobs/` (at most 60 rounds). Assert `sum(phase_metrics['delete_requests']) > 0` and the mount log has the probe verdict line.
  - `test_stale_multipart_token_is_refused`: upload a multipart object with the S3 client of the test, overwrite it (multipart again), send one `DeleteObjects` with the first `ETag` through `boto3` (raw XML request if the client does not expose the per-object `ETag`), assert the object still exists and the per-key error is `PreconditionFailed`.
- [ ] **Step 2: Run natively** with `DISABLE_CLEANUP=1` as `tests/integration/README.md` describes, never through praktika and never with `PYTEST_CLEANUP_CONTAINERS=1`; log to `build/test_bd2_integration.log`. Expect PASS.
- [ ] **Step 3: Run the style check functions of `ci/jobs/check_style.py` that cover new tests. Commit.**

### Task 7: Gates

- [ ] Release: full `ninja -C build clickhouse unit_tests_dbms`, `CAS*` green, log with `HEAD`, `DIRTY`, `NINJA_EXIT`, `GTEST_EXIT`.
- [ ] ASan + UBSan (`build_asan`): `CAS*` green, zero sanitizer reports.
- [ ] Copy the release binary to `/home/mfilimonov/workspace/ClickHouse/master/tmp/pr2534-recheck/bin/clickhouse-bd2-<sha12>`.
