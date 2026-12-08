# Expected S3 answers do not count as errors: implementation plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Expected S3 answers stop incrementing six error ProfileEvents and `S3_ERROR`, and every real failure still counts.

**Architecture:** Two layers of accounting.
- The request layer (`PocoHTTPClient`) skips a 412 to a conditional write and a 404 under `Expect404ResponseScope`.
- The operation layer (`WriteBufferFromS3`, `ReadBufferFromS3`) builds the `S3Exception` for a caller-declared
  answer inside `Exception::SuppressErrorCodesScope`, and skips its buffer counter.
- Declaration: the scope for a GET 404; a new `WriteSettings` flag for writes. CAS sets the flag.

**Tech Stack:** C++ (ClickHouse), AWS SDK for C++, gtest. New tests live in a new file with its own scripted HTTP
server, so they cherry-pick onto upstream unchanged.

**Spec:** `/home/mfilimonov/workspace/ClickHouse/master/docs/superpowers/specs/2026-12-08-s3-expected-answers-not-errors-design.md`
(commit `32f55fddd407`). Acceptance case numbers below are the spec's; the mapping is at the end of this plan.

## Global Constraints

- Worktree `/home/mfilimonov/workspace/ClickHouse/cas-pr1`, branch `work/antalya-26.8/cas-observability`, on top of
  the schema series. No rebase, no amend, no push.
- Commits list exact paths, never `git add -A`. Trailers typed by hand, no `-s`:
  `Signed-off-by: Mikhail Filimonov <mfilimonov@altinity.com>` and
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Every change outside CAS code must cherry-pick onto upstream/master `edfd65e7be73` with conflicts only on lines that
  already differ between the trees. Two are known: the fork passes the `<Code>` name to `S3Exception` in
  `WriteBufferFromS3`, and `ClientFactory::createClientConfiguration` takes `bool for_disk_s3` here but
  `HTTPConnectionGroupType` upstream (only `makeExpectedAnswersClient` touches it). Task 4 checks conflicts with a
  `git cherry-pick --no-commit` onto upstream/master in a scratch worktree, without building it; the upstream compile
  happens when the upstream PR is prepared. New
  code uses only APIs present in both trees: `S3Exception(const std::string &, Aws::S3::S3Errors)`, `getS3ErrorCode`, `Aws::S3::S3Error`,
  `Expect404ResponseScope::is404Expected`, `Exception::SuppressErrorCodesScope`, `recordToSystemErrors`,
  `WriteSettings::object_storage_write_if_match` / `object_storage_write_if_none_match`.
  The fork-only `S3Exception::getExceptionName` and `isPreconditionFailed` may appear only in CAS code.
- The exception for a declared answer keeps its code (`S3_ERROR`), message and, where the fork attaches it, the
  `<Code>` name.
- Builds: `flock /home/mfilimonov/workspace/ClickHouse/master/tmp/ninja.lock ninja -C build <targets> > build/<log> 2>&1`,
  no `-j`. Check `df -h /home` first; stop below 120G free. Test output goes to `build/test_<name>.log`.
- Test assertions outside CAS tests use only portable checks: `e.code() == ErrorCodes::S3_ERROR` and
  `e.message().contains("PreconditionFailed")` (the shape Iceberg matches), never `isPreconditionFailed`.
- Unit tests: run `--gtest_filter='S3ExpectedAnswers*:IOTestAwsS3Client*'` per task, plus the gate filter, exactly
  `CAS*`, before each commit.
- Code style: Allman braces. Comments explain why, one or two lines, no history. Write functions as `f`, not `f()`.

## Review Focus

1. **RustFS and other non-AWS 412 bodies.** The parsed name is empty, and the message may lack `PreconditionFailed`.
   Expected: the answer is not declared and counts, and CAS treats it as before. Pinned by case 13 in Task 2.
2. **A declared 412 rethrown as a stopped query's stored cause** (`isQueryStoredCause` in `finalizeConditionalWrite`).
   Expected: the query fails as cancelled. `S3_ERROR` is not needed there. Task 2 adds a test that the rethrow still
   happens.
3. **The same `ReadBufferFromS3` retrying after a declared 404.** A 404 is not retried, but `processException` runs
   first. Expected: no `ReadBufferFromS3RequestsErrors`, and no retry. Pinned in Task 3.
4. **The `NO_SUCH_UPLOAD` scope in `WriteBufferFromS3`** (`no_such_upload_is_expected`). It opens the scope around
   multipart steps. Expected: its 404s stop counting at the request layer, and its exceptions count as before
   (they are not built through the factory). Task 3 audits it and records the finding in the report.
5. **Iceberg `CREATE TABLE IF NOT EXISTS`** sets no flag. Expected: unchanged `S3_ERROR`, request layer 0. Pinned by
   case 4 in Task 2.

---

### Task 1: Request layer skips expected answers

**Files:**
- Modify: `src/IO/S3/PocoHTTPClient.cpp`: the `else if (status_code >= 300)` branch, about line 829.
- Modify: `src/IO/Expect404ResponseScope.h`: class comment.
- Modify: `src/Common/ProfileEvents.cpp`: descriptions of `S3ReadRequestsErrors`, `S3WriteRequestsErrors`,
  `DiskS3ReadRequestsErrors`, `DiskS3WriteRequestsErrors`.
- Create: `src/IO/S3/tests/gtest_s3_expected_answers.cpp`. Register it the way the other files in
  `src/IO/S3/tests/` are picked up by `unit_tests_dbms` (glob or explicit list; check `src/CMakeLists.txt`).

**Interfaces:**
- Produces, in the new file: a self-contained scripted server built only on Poco (`Poco::Net::ServerSocket`,
  `Poco::Net::HTTPServer`, keep-alive off, a dedicated `Poco::ThreadPool`, as `TestPocoHTTPServer.h` explains).
  `struct ScriptedAnswer { int status; std::string body; std::vector<std::pair<std::string, std::string>> headers; };`
  and `class ScriptedS3Server { explicit ScriptedS3Server(std::vector<ScriptedAnswer>); std::string getUrl(); size_t requestCount() const; std::vector<std::string> methods() const; };`
  Answers to non-HEAD requests are served in order. A request past the end of the script gets 500 and marks the
  server, and the test asserts the script was consumed exactly. HEAD requests are not scripted: they get 404 and are
  counted separately. Upstream answers a `PreconditionFailed` on `PutObject` / `CompleteMultipartUpload` with a HEAD
  probe for its idempotency id (`s3_use_idempotency_id`); a 404 there leaves the original answer standing, so the same
  script works on both trees. Multipart scripts are complete: `CreateMultipartUpload` 200 with an
  `<UploadId>` body, each `UploadPart` 200 with an `ETag` header, the completion answers under test, then
  `AbortMultipartUpload` 204 for the buffer's cleanup. Do not reuse the fork's `ScriptedResponseServer` or
  `TestPocoHTTPServer`: the first is absent upstream and the second differs between the trees.
- Produces: `std::shared_ptr<DB::S3::Client> makeExpectedAnswersClient(const std::string & url, bool for_disk_s3, unsigned sdk_retries);`
  built through `DB::S3::ClientFactory` with the same calls in both trees. Every request-counter test runs in both
  modes (`for_disk_s3` false and true, as a loop inside the test, not `TEST_P`, whose instance prefix would escape
  the filter), so the `DiskS3*` counters are exercised. Each run checks the output lists the expected test count.
- Counter snapshots: take the first right before the call under test (`finalize`, the read), the second right after
  catching its exception and destroying the buffer. Abort succeeds, so it adds no error count.
- Produces: a test helper in the same file:
  `struct S3ErrorCounters { UInt64 request_read, request_write, disk_read, disk_write, buffer_read, buffer_write, s3_error, changed_during_read; }`
  with `static S3ErrorCounters snapshotS3ErrorCounters();`. It reads `ProfileEvents::global_counters` and
  `DB::ErrorCodes::values[code].get().local.count` (precedent: `gtest_cas_blob_indegree.cpp:977`).

- [ ] **Step 1: Write the failing tests** in suite `S3ExpectedAnswers`. Each one scripts one answer and compares
  counter deltas, in both client modes. In disk mode the `DiskS3*` counter moves together with the `S3*` one; in
  plain mode it stays 0.
  - `ConditionalDeleteAnswered412IsNotARequestError`: DELETE with `If-Match`, 412 → request write delta 0 (case 7).
  - `UnconditionalPutAnswered412IsARequestError`: PUT, no condition header, 412 → request write delta 1 (case 5).
  - `ConditionalGetAnswered412IsARequestError`: GET with `If-Match`, 412 → request read delta 1 (case 9, request
    column).
  - `Scoped404IsNotARequestError` and `Unscoped404IsARequestError`: HEAD 404 inside / outside
    `Expect404ResponseScope` → request read delta 0 / 1 (case 8, request column).
  - `GcsGenerationMatchAnswered412IsNotARequestError`: PUT carrying `x-goog-if-generation-match: 0`, 412 → delta 0.
  - `ServerErrorIsARequestError`: PUT with `If-None-Match: *`, 500 → delta 1.
  - `ConditionFromExtraHeadersIsSeen`: the client's configured `extra_headers` carry `If-None-Match: *` and the SDK
    request carries no condition; PUT answered 412 → delta 0. Proves the check reads the assembled `poco_request`.

- [ ] **Step 2: Build `unit_tests_dbms` and run the filter.** Expected: the three "IsNotARequestError" tests and
  `ConditionFromExtraHeadersIsSeen` fail with delta 1; the other four pass and are the positive controls.

- [ ] **Step 3: Implement.** In the `>= 300` branch, skip `addMetric(request, S3MetricType::Errors)` when the answer
  is expected:
  - `status_code == 404 && Expect404ResponseScope::is404Expected()`, or
  - `status_code == 412`, the method is PUT, POST or DELETE, and `poco_request` has `if-match`, `if-none-match` or
    `x-goog-if-generation-match`.

  Test the assembled `poco_request` after extra headers, not the SDK request and not the `Expect: 100-continue`
  flag. Keep the `error_report` call for 5xx unchanged. Comment and descriptions: name the two skipped answers in
  one line each.

- [ ] **Step 4: Run the filter and `CAS*`.** Expected: all pass.

- [ ] **Step 5: Commit** the five files: `Skip expected S3 answers in the request error counters`.

### Task 2: Declared answers to writes

**Files:**
- Modify: `src/IO/S3Common.h`, `src/IO/S3Common.cpp`
- Modify: `src/IO/WriteSettings.h`: next to `object_storage_write_if_match`.
- Modify: `src/IO/WriteBufferFromS3.cpp`: `makeSinglepartUpload` (about lines 815-871) and
  `completeMultipartUpload` (about lines 700-754).
- Modify: `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Backend/CasObjectStorageBackend.cpp`:
  `conditionalWriteSettings` (about line 731).
- Modify: `src/Common/ProfileEvents.cpp`: `WriteBufferFromS3RequestsErrors` description.
- Test: `src/IO/S3/tests/gtest_s3_expected_answers.cpp`, `src/Disks/tests/gtest_cas_backend.cpp`

**Interfaces:**
- Consumes: `ScriptedS3Server`, `makeExpectedAnswersClient`, `snapshotS3ErrorCounters` from Task 1.
- Produces, in `namespace DB::S3`:
  - `bool isDeclaredWriteAnswer(const Aws::S3::S3Error & error, const WriteSettings & settings);` true only when
    `settings.object_storage_write_condition_failure_is_expected` is set, at least one of
    `object_storage_write_if_match` / `object_storage_write_if_none_match` is not empty, and either:
    - `error.GetExceptionName() == "PreconditionFailed"` or `error.GetMessage()` contains `PreconditionFailed`
      (the same test as `S3Exception::isPreconditionFailed`, made on the raw error); or
    - `error.GetErrorType() == NO_SUCH_KEY` and `settings.object_storage_write_if_match` is not empty.
  - `template <typename Make> S3Exception constructNotCounted(Make && make);` opens
    `Exception::SuppressErrorCodesScope`, returns `make()` by value, and nothing inside can suspend. Call sites pass a
    lambda holding the exact constructor call they have today, e.g.
    `throw S3::constructNotCounted([&] { return S3Exception(Aws::S3::S3Errors::NO_SUCH_KEY, "Message: ...", max_retry, key, bucket); });`.
    The format literal stays in the lambda, so the `consteval` format check and the message are unchanged.
- Produces: `bool WriteSettings::object_storage_write_condition_failure_is_expected = false;` with the comment "The
  caller handles a failed `If-Match` / `If-None-Match`: such an answer does not count as an error."

- [ ] **Step 1: Write the failing tests** (suite `S3ExpectedAnswers`, real `WriteBufferFromS3` against the scripted
  server, `max_single_part_upload_size` above the payload unless stated; deltas as in the spec table):
  - `DeclaredSinglePartPreconditionFailedIsSilent`: `If-None-Match: *`, flag set, 412 with
    `<Code>PreconditionFailed</Code>` → request 0, buffer 0, `S3_ERROR` 0. `finalize` throws `S3Exception`, and
    its message contains `PreconditionFailed` (case 2).
  - `DeclaredIfMatchNoSuchKeyIsSilent`: `If-Match`, flag set, under the scope, 404 `NoSuchKey`, one attempt → all 0,
    exception thrown (case 3).
  - `UndeclaredSinglePartPreconditionFailedCounts`: as case 2 without the flag → request 0, buffer 1, `S3_ERROR` 1
    (case 4).
  - `UnconditionalPutAnswered412CountsEverywhere`: no condition, flag set, 412 `PreconditionFailed` → request 1,
    buffer 1, `S3_ERROR` 1 (case 5; the flag alone declares nothing without a condition, so `isDeclaredWriteAnswer`
    also requires `object_storage_write_if_match` or `object_storage_write_if_none_match` to be set).
  - `SinglePartServerErrorCounts`: flag set, `If-None-Match: *`, SDK retries 2, every answer 500 → request delta =
    SDK attempts, buffer 1, `S3_ERROR` 1. The SDK retries the 500; the `WriteBufferFromS3` loop retries only
    `NO_SUCH_KEY` and throws on the 500 at once.
  - `DeclaredMultipartCompletionPreconditionFailedIsSilent`: payload over the single-part limit, flag set,
    `If-None-Match: *`, `CompleteMultipartUpload` answered 412 → all 0 (case 6).
  - `SdkRetried500ThenDeclared412IsSilentAtTheOperationLayer`: flag set, `If-None-Match: *`, client with SDK
    retries ≥ 2; script 500 then 412 → request 1, buffer 0, `S3_ERROR` 0 (case 12).
  - `Unparsable412BodyCounts`: flag set, `If-None-Match: *`, 412 with a plain-text body without
    `PreconditionFailed` → request 0, buffer 1, `S3_ERROR` 1 (case 13).
  - `CompletionExhaustedOnTransientErrorsCounts`: flag set, `If-None-Match: *` (no `If-Match`), completion answered `NoSuchKey` then
    `InvalidPart` until the loop gives up → buffer delta = attempts, `S3_ERROR` 1 (case 14).
  - `CompletionDeclaredThenRealFailureCounts`: flag set, `If-Match`, completion answered `NoSuchKey` (declared) and
    then `InvalidPart` until the loop gives up → `S3_ERROR` 1, buffer delta = number of `InvalidPart` answers. Proves
    the declaration does not stick from an earlier attempt.
  - `CompletionExhaustedOnDeclaredNoSuchKeyIsSilent`: flag set, `If-Match`, completion answered `NoSuchKey` on every
    attempt → buffer 0, `S3_ERROR` 0. `NoSuchKey` to an `If-Match` write is declared even though the loop retries it.
  - `CompletionTransientThenDeclared412IsSilent`: flag set, `If-Match`, `InvalidPart` then 412 → request 1 for
    `InvalidPart`, buffer 1 for `InvalidPart` only, `S3_ERROR` 0 (case 15).

  In `gtest_cas_backend.cpp`: `ConditionalWriteSettingsDeclareConditionFailures` asserts that the settings CAS
  builds for a conditional write have the flag set. `StoredCause412IsRethrown` asserts that `finalizeConditionalWrite`
  still rethrows a 412 that is the query's stored cause (Review Focus 2).

- [ ] **Step 2: Build and run the filter.** Add the `WriteSettings` field first, with no code reading it, so the
  tests compile. Expected: cases 2, 3, 6, 12, 15 and the declared
  `NoSuchKey` exhaustion fail (`S3_ERROR` 1 or buffer 1). Cases 4, 5, 13, 14 and the 500 case pass, pinning today's
  behavior.

- [ ] **Step 3: Implement.**
  - Add the flag and the two `S3Common` functions.
  - In `makeSinglepartUpload`, compute `declared = isDeclaredWriteAnswer(outcome.GetError(), write_settings)` per
    attempt. Increment `WriteBufferFromS3RequestsErrors` only when not declared. Build the in-loop exception with
    `constructNotCounted` when declared. Keep a `bool last_answer_declared`. The post-loop `NO_SUCH_KEY`
    throw uses the factory when it is set.
  - Same in `completeMultipartUpload`. Every attempt, transient or not, sets `last_answer_declared` from its own
    answer; the post-loop throw uses the factory when the last answer was declared.
  - CAS: set the flag in `conditionalWriteSettings`. Delete comments there that only explain log muting.

- [ ] **Step 4: Run the filter, `gtest_cas_backend` tests and `CAS*`.** Expected: all pass.

- [ ] **Step 5: Commit in two commits.** First everything outside CAS: `Do not count declared answers to conditional
  S3 writes as errors`. Then `CasObjectStorageBackend.cpp` and `gtest_cas_backend.cpp` alone: `Declare CAS
  conditional-write failures as expected`. Only the first goes to upstream.

### Task 3: Declared 404 on reads, and scope users that rethrow

**Files:**
- Modify: `src/IO/ReadBufferFromS3.cpp`: the throw at about line 767 and `processException` at about line 393.
- Modify: `src/Storages/MergeTree/DataPartStorageOnDiskBase.cpp`: the `throw;` at about line 1584.
- Modify: `src/Storages/MergeTree/DataPartStorageOnDiskPacked.cpp`: the matching rethrow, about line 753.
- Modify: `src/Common/ProfileEvents.cpp`: `ReadBufferFromS3RequestsErrors` description.
- Test: `src/IO/S3/tests/gtest_s3_expected_answers.cpp`; create
  `src/Storages/MergeTree/tests/gtest_skip_indices_archive_rethrow.cpp` for the two archive readers.
  - Fixture: a `DiskLocal` subclass that overrides the virtual `prepareRead` (`IDisk::readFile` is a non-virtual
    wrapper over it, `IDisk.h:246-253`). For one chosen path it throws an `S3Exception(NO_SUCH_KEY)` built through
    `S3::constructNotCounted`, which is what `ReadBufferFromS3` throws for a scoped 404 after this task. The file
    stays on disk, so the existence recheck finds it.
  - `DataPartStorageOnDiskFull` over that disk (construction as in `gtest_reader_mixed_codecs.cpp:87`): write
    `skp_idx.packed`, fail its read, call the public `hasSkipIndicesPackedArchive` (`DataPartStorageOnDiskBase.h:82`),
    which reaches the rethrow site.
  - `DataPartStorageOnDiskPacked` (construction as in `gtest_projection_borrowed_transaction.cpp:135`): write a
    packed part whose `data.packed` contains `skp_idx.packed`; fail the read of `data.packed` that opens the inner
    file (the outer index read before it succeeds; count reads per path in the subclass); call
    `hasSkipIndicesPackedArchive`.
  - The test file needs no S3 server, so no helper is shared with Task 1's file. It is an isolated test of the
    rethrow recording; buffer-counter behavior on reads is covered by the HTTP tests in this task.

**Interfaces:**
- Consumes: `constructNotCounted` (Task 2), `ScriptedS3Server`, `makeExpectedAnswersClient`,
  `snapshotS3ErrorCounters` (Task 1).

- [ ] **Step 1: Write the failing tests** (suite `S3ExpectedAnswers`, real `ReadBufferFromS3`):
  Every read test sets the buffer's retry limit explicitly (`max_single_read_retries` in the S3 request settings)
  and scripts exactly as many answers as attempts.
  - `Scoped404ReadIsSilent` / `Unscoped404ReadCounts`: GET 404 `NoSuchKey`, retry limit 4 → request, buffer and
    `S3_ERROR` all 0 / all 1 (case 8). The scoped case asserts exactly one GET reached the server: `NO_SUCH_KEY` is
    not retried even with retries allowed (Review Focus 3).
  - `ScopedResourceNotFoundReadIsSilent` / `UnscopedResourceNotFoundReadCounts`: a GET 404 whose body has no `<Code>`
    (verify in the test with `getS3ErrorCode` that the SDK maps it to `RESOURCE_NOT_FOUND`), retry limit 1. That
    error is retryable (`S3Exception::isRetryableError`), so the script carries one answer per attempt the buffer
    makes; assert the GET count. Scoped → all 0; unscoped → buffer and `S3_ERROR` 1 per thrown exception as today.
  - `ConditionalGet412Counts`: `If-Match` GET, 412 → request 1, buffer 1, `S3_OBJECT_CHANGED_DURING_READ` 1 (case 9).
  - `ScopedNoSuchBucketReadCounts`: GET 404 `NoSuchBucket` under the scope → request 0, buffer 1, `S3_ERROR` 1
    (case 10).
  - `MissingBucketHeadProbeIsInvisible`: `S3::objectExists` against a 404 HEAD for a missing bucket → returns false,
    all deltas 0 (case 11, pins the accepted gap).
  - `RethrownArchive404CountsOnce`, once per archive reader: the read throws the not-counted exception while the
    file stays present → the exception propagates and `S3_ERROR` delta is 1 (case 16).

- [ ] **Step 2: Build and run.** Expected: `Scoped404ReadIsSilent` and `ScopedResourceNotFoundReadIsSilent` fail
  (buffer and `S3_ERROR` 1); `RethrownArchive404CountsOnce` fails with `S3_ERROR` delta 0, since the fixture's
  exception was never counted and nothing records it yet. The other read cases pass.

- [ ] **Step 3: Implement.**
  - In `ReadBufferFromS3`, after the 412 mapping: when the error type is `NO_SUCH_KEY` or `RESOURCE_NOT_FOUND` and
    `Expect404ResponseScope::is404Expected()`, throw `constructNotCounted` with today's `S3Exception(error.GetMessage(), error.GetErrorType())`.
  - In `processException`, increment `ReadBufferFromS3RequestsErrors` unless the current exception is an
    `S3Exception` meeting that same condition.
  - In both archive rethrow sites: `catch (Exception & e)`, then `e.recordToSystemErrors(); throw;`.
- [ ] **Step 4: Audit the other users of `Expect404ResponseScope`.** Check
  `StorageReplicatedMergeTree.cpp` (about line 2585), `MetadataStorageFromPlainObjectStorage.cpp` (about line 87) and
  `no_such_upload_is_expected` in `WriteBufferFromS3.cpp` (about line 512). For each, write in the report whether a
  scoped 404 can propagate as a failure. If one can, add `recordToSystemErrors` on that path, with a test.

- [ ] **Step 5: Run the filter and `CAS*`.** Expected: all pass.

- [ ] **Step 6: Commit** the listed files: `Do not count a declared S3 404 on read as an error`.

### Task 4: Upstream tests, integration test and upstream conflict check

**Files:** none changed, unless a reference needs updating. Then: the `.reference` files of the tests named below.

- [ ] **Step 1: Run the stateless tests on an S3 disk.** Run `03164_s3_settings_for_queries_and_merges` and
  `02675_profile_events_from_query_log_and_client` against the release build, through the praktika stateless job
  with the S3 storage config. Expected: pass. If a reference changes, the only difference allowed is expected answers
  moving from errors to successes. Explain each change in the report.
- [ ] **Step 2: Run the integration test** `test_checking_s3_blobs_paranoid` with native pytest from
  `tests/integration`, `DISABLE_CLEANUP=1`, never `PYTEST_CLEANUP_CONTAINERS=1`, never through local praktika (it
  sets that variable, and the harness then kills every container on the host). Expected: pass.
- [ ] **Step 2a: Upstream conflict check.** In a scratch worktree of upstream/master `edfd65e7be73` (create with
  `git worktree add`, no build directory), `git cherry-pick --no-commit` the commits of Tasks 1-3 except the CAS commit of Task 2 (those files do not exist
  upstream). Expected:
  conflicts only on the two known lines (Global Constraints). Record the result, then remove the scratch worktree
  by its exact path.
- [ ] **Step 3: Gates on the final tree.** Run `CAS*` on release, `CAS*` on `build_asan` (ASan+UBSan), and a
  compile of `build_fast`. Record the three results in the report.
- [ ] **Step 4: Commit** any reference changes: `Update S3 error references for expected answers`.

### Task 5: Stand measurement

**Files:** none in the repository. Stand scripts and results go under `cas-pr1/tmp/s3-expected-stand/`.

- [ ] **Step 1: Object store.** Start RustFS with the yardstick's own script,
  `master/utils/cas-yardstick/rustfs.sh start` (container `cas-yardstick-rustfs`, data in a host directory; endpoint
  and credential variable names in `yardstick/config.py`, never print their values). No other docker command. Use
  one bucket prefix per run under `s3-expected-stand/` (Step 5).
- [ ] **Step 2: Two servers on one pool.** Release build. Each server has its own config dir and data dir under the
  stand directory, one CAS disk over that bucket prefix, background GC enabled, and:
  - server A: `cas_server_root_id` `stand-a`, TCP 19581, HTTP 19591, interserver 19601;
  - server B: `cas_server_root_id` `stand-b`, TCP 19582, HTTP 19592, interserver 19602.

  These ports avoid every port reserved on this machine. Model the CAS disk config on
  `tests/config/config.d/` CAS storage files; keep `system.blob_storage_log` enabled.
- [ ] **Step 3: Workload.** On each server: `CREATE TABLE t (k UInt64, v String) ENGINE = MergeTree ORDER BY k
  SETTINGS storage_policy = '<the CAS policy>'`. For 5 minutes, every 2 seconds, `INSERT INTO t SELECT number,
  randomString(100) FROM numbers(10000)`. Then 10 minutes idle. GC runs throughout.
- [ ] **Step 4: Collect.** At the start and end of each phase, on both servers, snapshot:
  - `system.errors` where `name = 'S3_ERROR'` (`value`, `last_error_message`);
  - `system.events` for the six ProfileEvents;
  - `system.blob_storage_log` grouped by `event_type`, `error_code` and object kind from `remote_path` (blobs,
    manifests, refs, gc);
  - `cas_requests_total` by verb and outcome;
  - `system.cas_gc` leadership, to name the GC leader of the idle phase.

  Report end minus start per phase.
- [ ] **Step 5: Run twice.** First on a release build of the commit before Task 1, then on the final commit, with
  identical configs. Each run gets fresh server data and config directories (`run-before/`, `run-after/` under the
  stand directory) and its own bucket prefix (`s3-expected-stand/before/`, `.../after/`), so no table metadata or
  remote data carries over. Drop each prefix with `rustfs.sh rm-prefix` after its run.
- [ ] **Step 6: Report.** One table per run, before and after side by side, in the task report. Call site comes from
  the object kind and the CAS verb; HTTP status is not available and the spec does not require it. Expected:
  `S3_ERROR` on the GC leader in the idle phase is near zero after the change (spec baseline: 16,400 in 10 minutes),
  and every remaining count is named by object kind and verb. Stop the servers, then `rustfs.sh stop`.

## Acceptance mapping

| Spec case | Task | Test |
|---|---|---|
| 1 | 5 | stand measurement |
| 2 | 2 | `DeclaredSinglePartPreconditionFailedIsSilent` |
| 3 | 2 | `DeclaredIfMatchNoSuchKeyIsSilent` |
| 4 | 2 | `UndeclaredSinglePartPreconditionFailedCounts` |
| 5 | 1, 2 | `UnconditionalPutAnswered412IsARequestError`, `UnconditionalPutAnswered412CountsEverywhere` |
| 6 | 2 | `DeclaredMultipartCompletionPreconditionFailedIsSilent` |
| 7 | 1 | `ConditionalDeleteAnswered412IsNotARequestError` |
| 8 | 1, 3 | `Scoped404IsNotARequestError`, `Unscoped404IsARequestError`, `Scoped404ReadIsSilent`, `Unscoped404ReadCounts` |
| 9 | 1, 3 | `ConditionalGetAnswered412IsARequestError`, `ConditionalGet412Counts` |
| 10 | 3 | `ScopedNoSuchBucketReadCounts` |
| 11 | 3 | `MissingBucketHeadProbeIsInvisible` |
| 12 | 2 | `SdkRetried500ThenDeclared412IsSilentAtTheOperationLayer` |
| 13 | 2 | `Unparsable412BodyCounts` |
| 14 | 2 | `CompletionExhaustedOnTransientErrorsCounts`, `CompletionDeclaredThenRealFailureCounts` |
| 15 | 2 | `CompletionTransientThenDeclared412IsSilent` |
| 16 | 3 | `RethrownArchive404CountsOnce` (both readers) |
| 17 | 5 | stand measurement |
