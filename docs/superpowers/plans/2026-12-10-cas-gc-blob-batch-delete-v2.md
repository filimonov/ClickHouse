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
- Facts about the code were checked at `c0713b1de97c` (called B below) and `5b23ca923d3a` (called R). If a named symbol is not where the plan says, find it with `git grep` at that commit and say so in the report; do not invent a substitute API.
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
- Test: `src/Disks/tests/gtest_cas_s3_conditional_batch_delete.cpp` (new; the recursive glob in `src/CMakeLists.txt` picks it up)

**Interfaces:**
- Existing at B (`IObjectStorage.h:293`): `struct ConditionalRemoveResult` with an `outcome` of `ConditionalRemoveOutcome::{Removed, TokenMismatch, NotFound}` and a delete-marker flag.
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
  The default implementation in `IObjectStorage.cpp` throws `NOT_IMPLEMENTED`. `S3ObjectStorage` overrides it.

- [ ] **Step 1: Write failing tests** in suite `CASS3ConditionalBatchDelete`, guarded by `USE_AWS_S3`. Build a local fixture in the new file from `B:src/Disks/tests/gtest_cas_s3_bulk_delete_fallback.cpp` (its `ScriptedS3Server` is private to that file and drops the request body): capture method and body of every request into a mutex-protected record before the responder runs. The version of that file at R already records bodies (`bodies_seen`, `lastBody`) and may be copied instead. Construct the base client with `s3_use_adaptive_timeouts = true` and `RetryStrategy{.max_retries = 3}`, so that a test fails if the code uses the ordinary client.
  - `RequestCarriesOneETagPerKey`: three objects; the captured XML has three `<Object>` elements with the exact key and `ETag` pairs, and `Quiet` is false.
  - `MapsPerKeyAnswers`: `<Deleted>` → `outcome == Removed`; `<Error><Code>PreconditionFailed` → `TokenMismatch`; `<Error><Code>NoSuchKey` → `NotFound`; `SlowDown`, `InternalError`, `NoSuchBucket`, `AccessDenied` → empty entry.
  - `MissingKeyIsMalformed`, `RepeatedKeyIsMalformed`, `ForeignKeyIsMalformed`: the call throws `CORRUPTED_DATA`.
  - `DeleteMarkerIsReported`: `<Deleted>` with `<DeleteMarker>true` sets the delete-marker flag of that entry.
  - `DeleteMarkerWinsOverMalformedResponse`: a response with a delete marker for key A and no entry for key B returns normally with A flagged and B empty (the marker must reach the caller; see Task 2).
  - `SlowFirstByteIsNotResent`: profile `SingleAttempt`, attempt number 1, attempt timeout 5000 ms; the server waits 400 ms before the first byte; the call succeeds and exactly one `POST` arrived.
  - `RequestFailureThrowsAfterOneRequest`: HTTP 503 `SlowDown` for the request throws an `S3Exception`; exactly one `POST`.
  - `NotImplementedIsTranslated`: the store's `NotImplemented` throws `ErrorCodes::NOT_IMPLEMENTED`.
  - `DefaultObjectStorageThrowsNotImplemented`: a storage without the override (for example the local object storage) throws `NOT_IMPLEMENTED`.
- [ ] **Step 2: Run them, expect compile failure or FAIL.**
- [ ] **Step 3: Implement.** Port `makeConditionalDeleteRequest`, `sendConditionalDeleteRequest`, `parseConditionalDeleteResponse` and the bookkeeping types they need from `R:src/Disks/DiskObjectStorage/ObjectStorages/S3/S3ObjectStorage.cpp` (lines 682 to 817), with these changes:
  - result type `std::vector<std::optional<ConditionalRemoveResult>>`: the per-key code string `PreconditionFailed` is `TokenMismatch` (`S3::isPreconditionFailedError` takes an `AWSError`, not a per-key `Model::Error`), `NoSuchKey` is `NotFound`, every other per-key error is an empty entry;
  - when any requested key is reported with a delete marker, the parser does not throw for a malformed shape: it returns what it has, with empty entries for keys without an answer;
  - omit the `SetRequestSignedHandler` block that counts `DiskS3ConditionalDeleteObjects`; keep the `DiskS3DeleteObjects` increment the sending helper has;
  - no elapsed-time measurement and no `measureDeleteRequest`: write the `blob_storage_log` rows the way `removeObjectsIfExistImpl` does at B (one `Delete` row per requested key, also when the request fails);
  - the client is `getSingleAttemptClient(request.attempt_timeout_ms, request.connect_timeout_cap_ms, /*disable_adaptive_timeouts=*/true)` when `request.profile == ObjectStorageRetryProfile::SingleAttempt`; otherwise the ordinary client under `refreshAndRetryOnExpiredCredentials`;
  - the store's `NotImplemented` becomes `ErrorCodes::NOT_IMPLEMENTED`; every other request error stays the `S3Exception` it is;
  - never call `s3_capabilities.setIsBatchDeleteSupported`: a store that refuses conditional batches keeps plain batch deletes (test `RefusedConditionalBatchKeepsPlainBatchDelete`);
  - no one-object special case: one or more objects is always one `DeleteObjects`.
- [ ] **Step 4: Run the suite and `CAS*`, expect PASS.**
- [ ] **Step 5: Commit.**

### Task 2: The verb in the CAS backend chain and in `CasOperation`

**Files:**
- Modify: `Backend/CasBackend.h`, `Backend/CasObjectStorageBackend.{h,cpp}`, `Backend/CasInMemoryBackend.{h,cpp}`, `Backend/CasInstrumentedBackend.{h,cpp}`, `Backend/CasThrottlingBackend.h`, `Backend/CasRequests.{h,cpp}`, `src/Common/ProfileEvents.cpp` (description of `CASBulkDeleteRequests` only)
- Test: `src/Disks/tests/gtest_cas_conditional_batch_remove.cpp` (new)

**Interfaces:**
- Consumes: `IObjectStorage::removeObjectsIfTokensMatch` (Task 1).
- Existing at B: `Backend::RawRemoval::{Removed, Gone, Mismatch, DeleteMarker}` (`Backend/CasBackend.h:264`), `Removal::{Removed, Gone, Mismatch}` (`Backend/CasWriteResult.h:31`), `kBulkDeleteMaxKeys` = 1000 (`Backend/CasRequests.h:321`). `CasOperation::remove` takes `const Etag &`; 
- Produces, in namespace `DB::Cas`, `Backend/CasBackend.h`:
  ```cpp
  struct RawConditionalRemove
  {
      String key;
      String expected_token;   /// the unmodified transport token
  };

  /// One entry per input key, in input order; empty where the store settled nothing for that key.
  /// A decorator must forward it. The default, defined inline, throws NOT_IMPLEMENTED.
  virtual std::vector<std::optional<RawRemoval>> removeManyIfTokensMatch(
      const std::vector<RawConditionalRemove> & removals, TransportAccess & access);
  ```
- Produces, in `Backend/CasRequests.h`:
  ```cpp
  struct ConditionalRemove
  {
      String key;
      Etag expected_token;
  };

  // CasOperation
  /// One conditional batch. Entry i is set only when the store answered for removals[i].
  /// A delete marker for any key throws CAS_DELETE_MARKER, as `remove` does. Empty input returns empty, no request.
  std::vector<std::optional<Removal>> removeManyIfTokensMatch(
      const std::vector<ConditionalRemove> & removals, const Retry & policy);
  ```
  `Etag::value` is private to `CasRequests`. Each token is converted with `owner.valueFor(key, expected_token)`, as `remove` does (`B:Backend/CasRequests.cpp:790`); it throws `LOGICAL_ERROR` for a token of another key. `RawConditionalRemove` is built only inside `CasRequests` and in backend tests.

- [ ] **Step 1: Write failing tests** in suite `CASConditionalBatchRemove`:
  - `InMemoryAnswersPerKey`: matching token → `Removed`, stale token → `Mismatch` and the object stays, absent key → `Gone`.
  - `InMemoryHonoursDeleteMarkers`: with `setSimulateDeleteMarkers(true)` the operation throws `CAS_DELETE_MARKER`.
  - `DefaultBackendThrowsNotImplemented`; `ObjectStorageBackendEmulatedThrowsNotImplemented`.
  - `InstrumentedCountsOneBulkRequest`: `CASBulkDeleteRequests` grows by 1 per call, also when the call throws; the per-key delete counters grow as they do for the same keys deleted one by one (model on `CASBulkDeleteBackend.InstrumentedCountsOneRequestAndOneDeletePerKeyClass`, `B:src/Disks/tests/gtest_cas_bulk_delete_backend.cpp:120`).
  - `ThrottlingBackendForwards`.
  - `OperationSendsOneAttempt` (under `USE_AWS_S3`): the backend's first call throws `DB::S3Exception("Timeout: the socket", Aws::S3::S3Errors::NETWORK_CONNECTION)`; `removeManyIfTokensMatch(removals, Retry::once())` throws and the backend saw exactly one call.
  - `OperationStopsWhenBackgroundStopped`: follows `RemoveManyWriteOnceIsRefusedAfterTeardownBeganAndNeverReachesTheBackend` (`B:src/Disks/tests/gtest_cas_gc_teardown_stop.cpp:247`).
  - `TokenOfAnotherKeyAborts` in the death suite: a `ConditionalRemove` whose `Etag` belongs to another key.
  - `EmptyInputSendsNothing`.
  - Suite `CASConditionalBatchRemoveDeathTest` (debug and sanitizer builds only, where `chassert` is active): `DuplicateKeysAbort`, `OversizedInputAborts`.
- [ ] **Step 2: Run, expect FAIL.**
- [ ] **Step 3: Implement.**
  - `ObjectStorageBackend`: native S3 mode builds `ConditionalRemoveObject` with the key-to-object conversion `removeUnder` uses, calls `removeObjectsIfTokensMatch` with `controlRequest(access)`, maps with the same switch `ObjectStorageBackend::removeUnder` has at `B:Backend/CasObjectStorageBackend.cpp:988` (`Removed`, `TokenMismatch` → `Mismatch`, `NotFound` → `Gone`, delete-marker flag → `DeleteMarker`). Before sending, apply the `isValidTokenValue` guard of `removeUnder` (`B:Backend/CasObjectStorageBackend.cpp:976`) to every token. Emulated mode throws `NOT_IMPLEMENTED`.
  - `InMemoryBackend`: loops over its single-key conditional remove; shares `failNextBulkRemoveWith` and `bulkRemoveCalls` with `removeManyWriteOnce` (`B:Backend/CasInMemoryBackend.cpp:279`): the armed failure fires once, before any delete, outside the backend lock.
  - `InstrumentedBackend`, `ThrottlingBackend`: forward, with the accounting and per-key checks their `removeManyWriteOnce` has (`InstrumentedBackend` also calls `incrementCasEvent(classifyCasNs(key, pool_prefix), CasOp::Delete)` per key, `B:Backend/CasInstrumentedBackend.cpp:173`).
  - `CasOperation::removeManyIfTokensMatch`: `throwIfBackgroundStopped`; `chassert` that the keys are distinct and that the count is at most `min(kBulkDeleteMaxKeys, owner.backend->bulkDeleteKeyLimit())`; `readLoop("removeManyIfTokensMatch", subject, policy, ...)` with a subject of the form `"{} (+{} keys)"`; after the loop map `RawRemoval` to `Removal` and throw `CAS_DELETE_MARKER` for `DeleteMarker` with the text the inline switch of `CasOperation::removeUnder` uses (`B:Backend/CasRequests.cpp:724`).
  - Extend the description of `CASBulkDeleteRequests` in `ProfileEvents.cpp` to name conditional blob batches.
- [ ] **Step 4: Run the suite and `CAS*`, expect PASS.**
- [ ] **Step 5: Commit.**

### Task 3: Mount probe and the `Pool` verdict

**Files:**
- Modify: `Backend/CasProbe.{h,cpp}`, `Pool/CasPool.{h,cpp}`
- Test: extend `src/Disks/tests/gtest_cas_probe.cpp`

**Interfaces:**
- Consumes: `CasOperation::removeManyIfTokensMatch` (Task 2).
- Produces:
  ```cpp
  // Backend/CasProbe.h
  /// True only if the store enforced the per-key token in one conditional batch. Throws only LOGICAL_ERROR.
  bool probeConditionalBatchDelete(CasOperation & op, const String & probe_prefix);

  // Pool/CasPool.h, PoolConfig
  /// Test seam: overrides the probe verdict and skips the probe.
  std::optional<bool> conditional_batch_delete_for_test;

  // Pool/CasPool.h, Pool
  bool conditionalBatchDeleteSupported() const;   /// a const member set by the constructor
  ```

- [ ] **Step 1: Write failing tests** in suite `CASProbe`, names prefixed `ConditionalBatch`. The fixture backend is a wrapper over `InMemoryBackend` that reports `Dialect::ETag` and a bulk key limit of 1000, counts batch calls, and can script the answer of the batch call. No verdict override unless a test says so.
  - `Passes`: verdict true; one batch call; no object is left under the probe prefix.
  - `IgnoredTokenFails`: the wrapper removes the stale-token key and answers `Removed`; verdict false; the mount opens.
  - `FalseRemovedFails`: the wrapper answers `Removed` for the first key without removing it; verdict false.
  - `RefusalLeavesMountOpen`, one case each: `NOT_IMPLEMENTED`; `S3Exception` named `InvalidRequest`, `InvalidArgument`, `MalformedXML`, `AccessDenied`; an `S3Exception` `NETWORK_CONNECTION` timeout; `CORRUPTED_DATA`; an empty entry in the result. `Pool::open` succeeds, the verdict is false, exactly one batch call was made, one warning was logged, no probe object is left.
  - `SetupFailureLeavesMountOpen`: the third probe write throws; verdict false; the objects already written are removed.
  - `NotRunWhen`: dialect `Generation`; `skip_access_check`; bulk key limit 3; `openForMigration`; `openForDecommission`. Zero batch calls, verdict false.
  - `TestOverrideSkipsProbe`: `conditional_batch_delete_for_test = true` → verdict true, zero batch calls.
  - Suite `CASProbeDeathTest`, `ConditionalBatchLogicalErrorPropagates`.
- [ ] **Step 2: Run, expect FAIL.**
- [ ] **Step 3: Implement.** Model the object setup on `R:Backend/CasProbe.cpp:118-134` (objects written under `probe_prefix`, one replaced so that its first token is stale).
  - Probe keys go under `probe_prefix` (`<pool>/_probe/<uid>`). Four objects are written: A, B, C, D. C is replaced, so its first `Etag` is stale. D is removed with `op.remove`, so its `Etag` names an absent key.
  - Request order: matching A, matching B, stale C, absent D, each as `ConditionalRemove{key, etag}`.
  - One call: `op.removeManyIfTokensMatch(removals, Retry::once())`.
  - Verdict true only if the results are `Removed`, `Removed`, `Mismatch`, `Gone` and a read-back shows A and B absent and C holding the replacement bytes.
  - Everything from the first setup write to the read-back is in one `try`. Every exception except `LOGICAL_ERROR` gives verdict false and one `LOG_WARNING` with the reason.
  - Cleanup runs in all cases: single-key deletes of whatever is left, best effort, failures logged.
  - One `LOG_INFO` line states the verdict.
  - `Pool::open`: after `runCapabilityProbe` (`B:Pool/CasPool.cpp:584`), compute the verdict locally: the override if set; else false unless the mount is writable, `skip_access_check` is off, the backend dialect is `ETag` and `bulkDeleteKeyLimit() >= 4`; else the probe on the same bootstrap operation and probe prefix. Pass it to a new `Pool` constructor parameter that initializes the `const bool`. `openForMigration` and `openForDecommission` pass `config.conditional_batch_delete_for_test.value_or(false)`. `Pool` has three constructor call sites (`B:Pool/CasPool.cpp:637`, `:681`, `:1155`). `Tools/CasMigratePool.cpp` is not touched.
- [ ] **Step 4: Run `CASProbe*` and `CAS*`, expect PASS.**
- [ ] **Step 5: Commit.**

### Task 4: Batch wave in `Gc::redeleteBlobs`

**Files:**
- Modify: `Gc/CasGc.h`, `Gc/CasGc.cpp`
- Test: `src/Disks/tests/gtest_cas_gc_blob_batch_delete.cpp` (new)

**Interfaces:**
- Consumes: `CasOperation::removeManyIfTokensMatch` (Task 2), `Pool::conditionalBatchDeleteSupported`, `PoolConfig::conditional_batch_delete_for_test` (Task 3). Existing seams at B: `Gc::now_ms_fn` (`Gc/CasGc.cpp:427`), `PoolConfig::gc_io_pool_refuse_at_for_test` (`Pool/CasPool.h:215`), `PoolConfig::gc_redelete_apply_hook_for_test`.
- Produces, private in `Gc`:
  ```cpp
  static constexpr size_t kBlobBatchMaxKeysInFlight = 1500;
  static constexpr uint64_t kBlobBatchPauseMs = 10 * 60 * 1000;

  /// min(backend limit, gc_bulk_delete_chunk_keys, 1500 / concurrency, entries / concurrency), integer division.
  /// Below 2 means no batch wave.
  size_t blobBatchKeysPerRequest(size_t entries, size_t concurrency) const;

  bool blob_batch_off_ = false;            /// until unmount: the store mis-compared a token inside a batch
  uint64_t blob_batch_paused_until_ms_ = 0;
  ```
  `RedeleteRoundContext` gains `uint64_t & delete_requests`, `uint64_t & delete_request_keys`, `uint64_t & delete_fallback_keys`, `std::optional<uint64_t> & delete_keys_per_request`.

- [ ] **Step 1: Write failing tests** in suite `CASGcBlobBatchDelete`. Fixture: in-memory pool, `conditional_batch_delete_for_test = true`, one GC shard, an injected clock through `now_ms_fn`, and a backend wrapper that records every `removeManyIfTokensMatch` and single-key `remove` call with keys and token strings, tracks the peak number of batch keys in flight, and scripts answers per call (including a gate a test can hold and release). Build pending blob rows as `B:src/Disks/tests/gtest_cas_gc_redelete_concurrency.cpp:220` does. A test that checks a later round creates a fresh cohort of at least `2 * concurrency` pending rows first, or the check passes with no batch possible. The injected clock is a `std::atomic<uint64_t>`: batch jobs read it from worker threads.
  - `KeysPerRequest` (concurrency 4, default caps): `N` = 1 and 7 → no batch; 8 → four batches of 2; 10 → five batches of 2; 11 → five batches of 2 and one single-key delete; 4000 → ten batches of 375 and 250 single-key deletes.
  - `CapsApply`: concurrency 4, `N` = 40: `gc_bulk_delete_chunk_keys = 3` → 3; backend limit 5 → 5; `gc_bulk_delete_chunk_keys = 1` → no batch. Concurrency 750, `N` = 1500 → requests of 2 keys; concurrency 751, `N` = 1502 → no batch.
  - `PeakKeysInFlightBounded`: concurrency 16, `N` = 5000: the peak is at most 1500.
  - `RemovedAndGoneAreRecordedFromTheBatch`: outcomes `Deleted` and `Absent`, a `BlobDelete` event per entry, no single-key call for those keys.
  - `MismatchIsConfirmedBySingleKey`: the batch answers `Mismatch`; single-key `Mismatch` records `Replaced`; no warning; the next round batches. The backend wrapper asserts that the token string of the batch call and of the single-key call are equal.
  - `MismatchThenRemovedTurnsBatchingOff`: single-key answers `Removed`; outcome `Deleted`; one warning; the next round and a round 11 minutes later send no batch.
  - `UnsettledKeyGoesSingleKeyAndPauses`: the batch leaves one entry empty; that key gets a single-key call with the same token; no batch at the pause deadline minus 1 ms; a batch at the deadline.
  - `FailedBatchFallsBackAndStopsLaterBatches`: concurrency 1, `gc_bulk_delete_chunk_keys = 2`, five entries; the first batch throws; exactly one batch request was sent; five single-key calls; the round commits; the pause starts; one warning.
  - `ConcurrentJobsSkipAfterFailure`: concurrency 4; the first batch job is held at a gate, fails when released; jobs that start after the failure send nothing; jobs already running may finish and their answers are recorded.
  - `LateBatchCompletionIsHarmless`: a batch call throws a timeout while its deletes are held; the test releases them during the single-key wave; every entry has exactly one outcome, taken from the single-key answer; no batch is resent.
  - `SlowBatchPauses`: the wrapper advances the injected clock by more than half of `attempt_timeout_ms` inside a batch call that answers; the round commits; the pause starts.
  - `MixedResults`: batch successes, a fallback success, a fallback exception and a tail in one call: exact outcome and event for every completed entry, none for the failed entry, the round fails with the exception of the lowest failed entry index.
  - `PauseIsSetWhenApplyThrows`: `gc_redelete_apply_hook_for_test` throws after a failed batch; the next call sees the pause.
  - `DeleteMarkerFailsRoundWithoutSingleKeyWave`: concurrency 1; chunk 0 settles, chunk 1 throws `CAS_DELETE_MARKER`, chunk 2 sends nothing; the round fails with the marker; no single-key call; the outcomes of chunk 0 are applied.
  - `FailedSingleKeyAfterBatchStillPauses`: the batch leaves entry X empty, the single-key delete of X throws; the round fails; a round 1 minute later with fresh rows sends no batch.
  - `EnqueueRefusalInBatchWave`: `gc_io_pool_refuse_at_for_test = 1`: exactly one batch job was accepted, no later chunk was submitted, every unresolved entry reaches the single-key wave, each entry has exactly one outcome.
  - `NoBatchWithoutProbeVerdict`: `conditional_batch_delete_for_test = false`, concurrency 1: zero batch calls and the single-key calls equal, in order, those of a run on the unchanged code path (keys and tokens).
  - `PhaseMetrics`: concurrency 1, chunk cap 2, five entries, all succeed: `delete_requests` 2, `delete_request_keys` 4, `delete_fallback_keys` 0, `delete_keys_per_request` 2, `jobs_scheduled` 0. First batch fails: 1, 2, 2. No batch wave in the round: the three counters are 0 and `delete_keys_per_request` is absent. The keys are also written when the round fails.
  - Suite `CASGcBlobBatchDeleteDeathTest`, `LogicalErrorFromBatchPropagates`.
- [ ] **Step 2: Run, expect FAIL.**
- [ ] **Step 3: Implement in `Gc::redeleteBlobs`.**
  - Results, errors and a `completed` flag stay indexed by the original entry index.
  - `k`: `min(bulkDeleteChunkKeys(), kBlobBatchMaxKeysInFlight / max<size_t>(concurrency, 1), N / max<size_t>(concurrency, 1))`; `bulkDeleteChunkKeys` (`B:Gc/CasGc.cpp:646`) already covers the setting and the backend limit. `attempt_timeout_ms` is `store->poolConfig().cas_request_budget.attempt_timeout_ms` (default 5000).
  - **Batch wave**, when `store->conditionalBatchDeleteSupported() && !blob_batch_off_ && now_ms_fn() >= blob_batch_paused_until_ms_` and `k = blobBatchKeysPerRequest(N, concurrency) >= 2`: chunk the first `N - N % k` entries; one job per chunk on the same `ThreadPoolCallbackRunnerLocal`, with the thread-group check and `openRequests().resume(admitted_generation)` the single-key jobs use; inline when `concurrency <= 1`. A job: return if the shared `std::atomic<bool> batch_failed` is set; build removals as `ConditionalRemove{layout.blobKey(entry.entry.ref), entry.observed->etag}`; count the request and its keys; measure the call with `now_ms_fn`; call `removeManyIfTokensMatch(removals, Retry::once())`. For `Removed` or `Gone` fill both `RedeleteIo::blob_key` and `RedeleteIo::del` and set `completed`. For `Mismatch` set a per-entry `batch_mismatch` flag. Count every entry of the request that is not completed into `delete_fallback_keys`. Every exception of a batch job sets `batch_failed`, so later jobs send nothing. `LOGICAL_ERROR` and `CAS_DELETE_MARKER` are also kept as the wave error (lowest chunk index wins). An enqueue refusal (`io_pool_refuse_at_for_test == chunk_index`, as the single-key loop checks it, or a throwing enqueue) sets `batch_failed`, stops submitting, is not rethrown and is not reported through `reportRedeleteFailure`.
  - **Single-key wave**, skipped when there is a wave error: `todo` = every entry not completed, in original order, the tail once. The existing code runs over `todo`: every submission position, future and scheduling-error position is translated through `todo` to the entry index. Exception selection and enqueue-refusal reporting stay as they are.
  - **Finalization**, once, after the waves have joined and before any outcome is applied, any failure is reported or anything is rethrown: if an entry with `batch_mismatch` has `del == Removal::Removed` → `blob_batch_off_ = true`, one warning. Else if `batch_failed`, or an answered batch left an entry without `batch_mismatch` unsettled, or the longest answered batch call took more than `attempt_timeout_ms / 2` → `blob_batch_paused_until_ms_ = now + kBlobBatchPauseMs`, one warning with the cause.
  - Then apply every completed entry exactly once, in original order, through `applyRedeleteOutcome`; never apply a default-initialized result. Report per-entry failures as today. A wave error is rethrown after that; it is not attributed to rows (`body_delete_failed` counts only failed single-key deletes and unsubmitted entries, as today).
  - `runRegularRound`: the four counters live next to `redelete_jobs_scheduled` (`B:Gc/CasGc.cpp:1152`) and are written by the same recorder, so they are present when the round fails. Sum the first three over shards; `delete_keys_per_request` is the `k` of the last batch wave of the round. `jobs_scheduled` counts accepted pool jobs of both waves.
- [ ] **Step 4: Run both suites, `CASGc*` and `CAS*`, expect PASS.** The existing redelete suites pass unchanged.
- [ ] **Step 5: Commit.**

### Task 5: Docs

**Files:**
- Modify: `docs/en/antalya/cas/architecture/garbage-collection.md` (Phase 12 with its bullet template: Runs on / Reads / Writes / Safety / Fails the round if / Observability; its row in the backend-cost table; the chunk-setting row), `docs/en/operations/system-tables/cas_gc_log.md` (four keys; `jobs_scheduled` now counts pool jobs of both waves; the delete cost is no longer one `DELETE` per body), `docs/en/antalya/cas/bucket-requirements.md` (the store requirement including multipart tokens; the probe is a capability check; its gates; what pauses and what turns off batching), `docs/en/antalya/cas/configuration.md` and the description string of `gc_bulk_delete_chunk_keys` in `ContentAddressedSettings.cpp` (caps blob batches too; `1` turns them off together with the other batch deletes).

- [ ] **Step 1: Write the text from the spec sections Invariant, Behavior, Probe, Observability.** Plain words, no invariant tags, every heading keeps its `{#anchor}`. State the arithmetic with the two worked values (16 workers → 93 keys, 48 → 31).
- [ ] **Step 2: Run `CASContentAddressedSettings*`, expect PASS.**
- [ ] **Step 3: Commit.**

### Task 6: Integration test on RustFS

**Files:**
- Create: `tests/integration/test_cas_gc_blob_batch_delete/__init__.py`, `test.py`, `configs/storage_conf.xml`

Model the cluster setup on `R:tests/integration/test_cas_gc_conditional_batch_delete/` and `B:tests/integration/test_cas_gc_bulk_delete/`. One disk, `cas_gc_shards = 1`, `cas_gc_io_concurrency = 4`, `cas_gc_interval_sec = 3600`; rounds are driven with `SYSTEM CAS GC RUN '<disk>'`.

- [ ] **Step 1: Write the test.** Reclamation loops are bounded by a monotonic deadline of 60 s (cluster start not included), with a 1 s pause between rounds.
  - `test_drop_deletes_bodies_in_batches`: a table with at least 64 distinct blob keys, with a 12 MiB body, `s3_min_upload_part_size = 5242880` and `s3_max_single_part_upload_size = 1048576` (stores refuse parts below 5 MiB); assert one stored blob has an `ETag` containing `-`. Record the blob keys, `DROP TABLE ... SYNC`, run `SYSTEM CAS GC RUN` until nothing is left under `blobs/`. Assert `sum(phase_metrics['delete_requests']) > 0`, the mount log has the probe verdict line, and after `SYSTEM FLUSH LOGS` `system.blob_storage_log` has one `Delete` row per recorded key.
  - `test_stale_multipart_token_is_refused`: with `boto3` (in the runner image, `ci/docker/integration/runner/requirements.txt`): complete two multipart uploads to one isolated key with different payloads; assert both `ETag`s contain `-` and differ; call `delete_objects` with `Objects=[{"Key": key, "ETag": first_etag}]`; assert the per-key error code `PreconditionFailed`, that `head_object` returns the second `ETag`, and that the content is the second payload; delete the key.
- [ ] **Step 2: Build and run.** Build `clickhouse` at the task revision (`flock ... ninja -C build clickhouse > build/build_bd2_task6.log 2>&1`). Run native pytest with `DISABLE_CLEANUP=1`, `CLICKHOUSE_TESTS_SERVER_BIN_PATH` and `CLICKHOUSE_TESTS_CLIENT_BIN_PATH` pointing at `build/programs/clickhouse`, the test path given explicitly, output in `build/test_bd2_integration.log`. Never through praktika, never with `PYTEST_CLEANUP_CONTAINERS=1`. Expect PASS.
- [ ] **Step 3: Run the style check functions of `ci/jobs/check_style.py` that cover new tests. Commit.**

### Task 7: Gates

- [ ] Release: `ninja -C build clickhouse unit_tests_dbms`, `CAS*` green, log with `HEAD`, `DIRTY`, `NINJA_EXIT`, `GTEST_EXIT`.
- [ ] ASan + UBSan (`build_asan`): `CAS*` green including the death suites, zero sanitizer reports.
- [ ] Copy the release binary to `/home/mfilimonov/workspace/ClickHouse/master/tmp/pr2534-recheck/bin/clickhouse-bd2-<sha12>`.

### Task 8: External acceptance (run by the controller, not by an implementer)

Tools: `/home/mfilimonov/workspace/ClickHouse/master/tmp/pr2534-recheck/tools/launch.sh NAME STORE BINARY PORT_BASE DURATION` (harness of `770d4044a770`, profile `main`, seed 20261203, no chaos, two replicas), `tools/finish.sh` to dump and remove a stand. Results under `tmp/pr2534-recheck/runs/`, summary in `tmp/bulk-delete-v2/RESULTS.md`.

- [ ] Three builds on the base `c0713b1de97c`: the base itself, `31c915165423` (base merged with PR 2534), this branch.
- [ ] Stores and durations: RustFS 1.0.7 relaxed 1 h, RustFS 1.0.6 strict 1 h, AWS S3 1 h, GCS 15 min. One RustFS strict stand at a time.
- [ ] Per run: round outcomes, lease loss, `pending_deletes` bodies and seconds, the new keys, `Delete` errors in `system.blob_storage_log`.
- [ ] Acceptance: no `Aborted` round and no lease loss; seconds per 1000 bodies on S3 within 20 % of the PR 2534 build; on both RustFS modes and GCS within 10 % of the base.
- [ ] AWS S3 one-off: the stale multipart token case of Task 6 against the soak bucket, by script; record the invocation and the answer with the results.
