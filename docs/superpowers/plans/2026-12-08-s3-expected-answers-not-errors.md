# Expected S3 answers do not count as errors: implementation plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Expected S3 answers stop incrementing six error ProfileEvents and `S3_ERROR`, and every real failure still counts.

**Architecture:** Two layers of accounting.
- The request layer (`PocoHTTPClient`) skips a 412 to a conditional write and a 404 under `Expect404ResponseScope`.
- The operation layer (`WriteBufferFromS3`, `ReadBufferFromS3`) builds the `S3Exception` for a caller-declared
  answer inside `Exception::SuppressErrorCodesScope`, and skips its buffer counter.
- Declaration: the scope for a GET 404; a new `WriteSettings` flag for writes. CAS sets the flag.

**Tech Stack:** C++ (ClickHouse), AWS SDK for C++, gtest with the `ScriptedResponseServer` mock in
`src/IO/S3/tests/gtest_aws_s3_client.cpp`.

**Spec:** `/home/mfilimonov/workspace/ClickHouse/master/docs/superpowers/specs/2026-12-08-s3-expected-answers-not-errors-design.md`
(commit `32f55fddd407`). Acceptance case numbers below are the spec's.

## Global Constraints

- Worktree `/home/mfilimonov/workspace/ClickHouse/cas-pr1`, branch `work/antalya-26.8/cas-observability`, on top of
  the schema series. No rebase, no amend, no push.
- Commits list exact paths, never `git add -A`. Trailers typed by hand, no `-s`:
  `Signed-off-by: Mikhail Filimonov <mfilimonov@altinity.com>` and
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Every change outside CAS code must cherry-pick onto upstream/master `edfd65e7be73` with conflicts only on lines that
  already differ between the trees (the fork passes the `<Code>` name to `S3Exception` in `WriteBufferFromS3`). New
  code uses only APIs present in both trees: `S3Exception(const std::string &, Aws::S3::S3Errors)`, `getS3ErrorCode`, `Aws::S3::S3Error`,
  `Expect404ResponseScope::is404Expected`, `Exception::SuppressErrorCodesScope`, `recordToSystemErrors`,
  `WriteSettings::object_storage_write_if_match` / `object_storage_write_if_none_match`.
  The fork-only `S3Exception::getExceptionName` and `isPreconditionFailed` may appear only in CAS code.
- The exception for a declared answer keeps its code (`S3_ERROR`), message and, where the fork attaches it, the
  `<Code>` name.
- Builds: `flock /home/mfilimonov/workspace/ClickHouse/master/tmp/ninja.lock ninja -C build <targets> > build/<log> 2>&1`,
  no `-j`. Check `df -h /home` first; stop below 120G free. Test output goes to `build/test_<name>.log`.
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
- Test: `src/IO/S3/tests/gtest_aws_s3_client.cpp`

**Interfaces:**
- Produces: `ScriptedResponse` gains `std::string body;`, so a scripted answer can carry an XML error body. Later
  tasks use it.
- Produces: a test helper in the same file:
  `struct S3ErrorCounters { UInt64 request_read, request_write, disk_read, disk_write, buffer_read, buffer_write, s3_error, changed_during_read; }`
  with `static S3ErrorCounters snapshotS3ErrorCounters();`. It reads `ProfileEvents::global_counters` and
  `DB::ErrorCodes::values[code].get().local.count` (precedent: `gtest_cas_blob_indegree.cpp:977`).

- [ ] **Step 1: Write the failing tests** in suite `S3ExpectedAnswers`. Each one scripts one answer and compares
  counter deltas.
  - `ConditionalDeleteAnswered412IsNotARequestError`: DELETE with `If-Match`, 412 → request write delta 0 (case 7).
  - `UnconditionalPutAnswered412IsARequestError`: PUT, no condition header, 412 → request write delta 1 (case 5).
  - `ConditionalGetAnswered412IsARequestError`: GET with `If-Match`, 412 → request read delta 1 (case 9, request
    column).
  - `Scoped404IsNotARequestError` and `Unscoped404IsARequestError`: HEAD 404 inside / outside
    `Expect404ResponseScope` → request read delta 0 / 1 (case 8, request column).
  - `GcsGenerationMatchAnswered412IsNotARequestError`: PUT carrying `x-goog-if-generation-match: 0`, 412 → delta 0.
  - `ServerErrorIsARequestError`: PUT with `If-None-Match: *`, 500 → delta 1.

- [ ] **Step 2: Build `unit_tests_dbms` and run the filter.** Expected: the five "IsNotARequestError" tests fail with
  delta 1; the others pass.

- [ ] **Step 3: Implement.** In the `>= 300` branch, skip `addMetric(request, S3MetricType::Errors)` when the answer
  is expected:
  - `status_code == 404 && Expect404ResponseScope::is404Expected()`, or
  - `status_code == 412`, the method is PUT, POST or DELETE, and `poco_request` has `if-match`, `if-none-match` or
    `x-goog-if-generation-match`.

  Test the assembled `poco_request` after extra headers, not the SDK request and not the `Expect: 100-continue`
  flag. Keep the `error_report` call for 5xx unchanged. Comment and descriptions: name the two skipped answers in
  one line each.

- [ ] **Step 4: Run the filter and `CAS*`.** Expected: all pass.

- [ ] **Step 5: Commit** the four files: `Skip expected S3 answers in the request error counters`.

### Task 2: Declared answers to writes

**Files:**
- Modify: `src/IO/S3Common.h`, `src/IO/S3Common.cpp`
- Modify: `src/IO/WriteSettings.h`: next to `object_storage_write_if_match`.
- Modify: `src/IO/WriteBufferFromS3.cpp`: `makeSinglepartUpload` (about lines 815-871) and
  `completeMultipartUpload` (about lines 700-754).
- Modify: `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Backend/CasObjectStorageBackend.cpp`:
  `conditionalWriteSettings` (about line 731).
- Modify: `src/Common/ProfileEvents.cpp`: `WriteBufferFromS3RequestsErrors` description.
- Test: `src/IO/S3/tests/gtest_aws_s3_client.cpp`, `src/Disks/tests/gtest_cas_backend.cpp`

**Interfaces:**
- Consumes: `ScriptedResponse::body`, `snapshotS3ErrorCounters` from Task 1.
- Produces, in `namespace DB::S3`:
  - `bool isDeclaredWriteAnswer(const Aws::S3::S3Error & error, const WriteSettings & settings);` true only when
    `settings.object_storage_write_condition_failure_is_expected` is set and either:
    - `error.GetExceptionName() == "PreconditionFailed"` or `error.GetMessage()` contains `PreconditionFailed`
      (the same test as `S3Exception::isPreconditionFailed`, made on the raw error); or
    - `error.GetErrorType() == NO_SUCH_KEY` and `settings.object_storage_write_if_match` is not empty.
  - `template <typename... Args> S3Exception makeNotCountedS3Exception(Args &&... args);` constructs
    `S3Exception(std::forward<Args>(args)...)` inside `Exception::SuppressErrorCodesScope` and returns it by value.
    Guaranteed copy elision constructs it once, inside the scope. Nothing inside the scope can suspend.
- Produces: `bool WriteSettings::object_storage_write_condition_failure_is_expected = false;` with the comment "The
  caller handles a failed `If-Match` / `If-None-Match`: such an answer does not count as an error."

- [ ] **Step 1: Write the failing tests** (suite `S3ExpectedAnswers`, real `WriteBufferFromS3` against the scripted
  server, `max_single_part_upload_size` above the payload unless stated; deltas as in the spec table):
  - `DeclaredSinglePartPreconditionFailedIsSilent`: `If-None-Match: *`, flag set, 412 with
    `<Code>PreconditionFailed</Code>` → request 0, buffer 0, `S3_ERROR` 0. `finalize` throws `S3Exception`, and
    `isPreconditionFailed` is true (case 2).
  - `DeclaredIfMatchNoSuchKeyIsSilent`: `If-Match`, flag set, under the scope, 404 `NoSuchKey`, one attempt → all 0,
    exception thrown (case 3).
  - `UndeclaredSinglePartPreconditionFailedCounts`: as case 2 without the flag → request 0, buffer 1, `S3_ERROR` 1
    (case 4).
  - `DeclaredMultipartCompletionPreconditionFailedIsSilent`: payload over the single-part limit, flag set,
    `CompleteMultipartUpload` answered 412 → all 0 (case 6).
  - `SdkRetried500ThenDeclared412IsSilentAtTheOperationLayer`: client with SDK retries ≥ 2; script 500 then 412 →
    request 1, buffer 0, `S3_ERROR` 0 (case 12).
  - `Unparsable412BodyCounts`: flag set, 412 with a plain-text body without `PreconditionFailed` → request 0,
    buffer 1, `S3_ERROR` 1 (case 13).
  - `CompletionExhaustedOnTransientErrorsCounts`: flag set, completion answered `NoSuchKey` then `InvalidPart` until
    the loop gives up → buffer delta = attempts, `S3_ERROR` 1 (case 14).
  - `CompletionTransientThenDeclared412IsSilent`: flag set, `If-Match`, `InvalidPart` then 412 → request 1 for
    `InvalidPart`, buffer 1 for `InvalidPart` only, `S3_ERROR` 0 (case 15).

  In `gtest_cas_backend.cpp`: `ConditionalWriteSettingsDeclareConditionFailures` asserts that the settings CAS
  builds for a conditional write have the flag set. `StoredCause412IsRethrown` asserts that `finalizeConditionalWrite`
  still rethrows a 412 that is the query's stored cause (Review Focus 2).

- [ ] **Step 2: Build and run the filter.** Expected: cases 2, 3, 6, 12, 15 fail (`S3_ERROR` 1 or buffer 1). The
  flag test fails to compile until Step 3 adds the field. Cases 4, 13 and 14 pass, pinning today's behavior.

- [ ] **Step 3: Implement.**
  - Add the flag and the two `S3Common` functions.
  - In `makeSinglepartUpload`, compute `declared = isDeclaredWriteAnswer(outcome.GetError(), write_settings)` per
    attempt. Increment `WriteBufferFromS3RequestsErrors` only when not declared. Build the in-loop exception with
    `makeNotCountedS3Exception` when declared. Keep a `bool last_answer_declared`. The post-loop `NO_SUCH_KEY`
    throw uses the factory when it is set.
  - Same in `completeMultipartUpload`, with the transient branch keeping `last_answer_declared = false`.
  - CAS: set the flag in `conditionalWriteSettings`. Delete comments there that only explain log muting.

- [ ] **Step 4: Run the filter, `gtest_cas_backend` tests and `CAS*`.** Expected: all pass.

- [ ] **Step 5: Commit** the listed files: `Do not count declared answers to conditional S3 writes as errors`.

### Task 3: Declared 404 on reads, and scope users that rethrow

**Files:**
- Modify: `src/IO/ReadBufferFromS3.cpp`: the throw at about line 767 and `processException` at about line 393.
- Modify: `src/Storages/MergeTree/DataPartStorageOnDiskBase.cpp`: the `throw;` at about line 1584.
- Modify: `src/Storages/MergeTree/DataPartStorageOnDiskPacked.cpp`: the matching rethrow, about line 753.
- Modify: `src/Common/ProfileEvents.cpp`: `ReadBufferFromS3RequestsErrors` description.
- Test: `src/IO/S3/tests/gtest_aws_s3_client.cpp`; an archive test next to the existing skip-index archive tests
  (find them with `grep -rln SKIP_INDICES_PACKED src/Storages/MergeTree/tests`; if none exists, create
  `src/Storages/MergeTree/tests/gtest_skip_indices_packed_rethrow.cpp`).

**Interfaces:**
- Consumes: `makeNotCountedS3Exception`, `snapshotS3ErrorCounters`, `ScriptedResponse::body`.

- [ ] **Step 1: Write the failing tests** (suite `S3ExpectedAnswers`, real `ReadBufferFromS3`):
  - `Scoped404ReadIsSilent` / `Unscoped404ReadCounts`: GET 404 `NoSuchKey` → request, buffer and `S3_ERROR` all
    0 / all 1 (case 8). The scoped case also asserts exactly one GET reached the server (Review Focus 3).
  - `ConditionalGet412Counts`: `If-Match` GET, 412 → request 1, buffer 1, `S3_OBJECT_CHANGED_DURING_READ` 1 (case 9).
  - `ScopedNoSuchBucketReadCounts`: GET 404 `NoSuchBucket` under the scope → request 0, buffer 1, `S3_ERROR` 1
    (case 10).
  - `MissingBucketHeadProbeIsInvisible`: `S3::objectExists` against a 404 HEAD for a missing bucket → returns false,
    all deltas 0 (case 11, pins the accepted gap).
  - `RethrownArchive404CountsOnce`: the archive read throws a scoped 404 while `existsFile` stays true → the
    exception propagates; `S3_ERROR` delta 1, buffer delta 0 (case 16).

- [ ] **Step 2: Build and run.** Expected: `Scoped404ReadIsSilent` fails (buffer and `S3_ERROR` 1). The other read
  cases pass. `RethrownArchive404CountsOnce` passes before Step 3 and must still pass after it.

- [ ] **Step 3: Implement.**
  - In `ReadBufferFromS3`, after the 412 mapping: when the error type is `NO_SUCH_KEY` or `RESOURCE_NOT_FOUND` and
    `Expect404ResponseScope::is404Expected()`, throw `makeNotCountedS3Exception(error.GetMessage(), error.GetErrorType())`.
  - In `processException`, increment `ReadBufferFromS3RequestsErrors` unless the current exception is an
    `S3Exception` meeting that same condition.
  - In both archive rethrow sites: `catch (Exception & e)`, then `e.recordToSystemErrors(); throw;`.
- [ ] **Step 4: Audit the other users of `Expect404ResponseScope`.** Check
  `StorageReplicatedMergeTree.cpp` (about line 2585), `MetadataStorageFromPlainObjectStorage.cpp` (about line 87) and
  `no_such_upload_is_expected` in `WriteBufferFromS3.cpp` (about line 512). For each, write in the report whether a
  scoped 404 can propagate as a failure. If one can, add `recordToSystemErrors` on that path, with a test.

- [ ] **Step 5: Run the filter and `CAS*`.** Expected: all pass.

- [ ] **Step 6: Commit** the listed files: `Do not count a declared S3 404 on read as an error`.

### Task 4: Upstream tests, integration test and stand measurement

**Files:** none changed, unless a reference needs updating. Then: the `.reference` files of the tests named below.

- [ ] **Step 1: Run the stateless tests on an S3 disk.** Run `03164_s3_settings_for_queries_and_merges` and
  `02675_profile_events_from_query_log_and_client` against the release build, through the praktika stateless job
  with the S3 storage config. Expected: pass. If a reference changes, the only difference allowed is expected answers
  moving from errors to successes. Explain each change in the report.
- [ ] **Step 2: Run the integration test** `test_checking_s3_blobs_paranoid` with
  `python -m ci.praktika run "integration" --test test_checking_s3_blobs_paranoid`. Expected: pass.
- [ ] **Step 3: Measure on a local stand** (spec acceptance 1 and 17). Use the yardstick with its local object
  store; no cloud run. For 10 minutes of GC on an idle pool, before (`9c45adf55715` build) and after:
  - `system.errors` `S3_ERROR` on the GC leader;
  - the six ProfileEvents;
  - `system.blob_storage_log` errors by `event_type` and object kind;
  - `cas_requests_total` by verb and outcome.

  Write the table to the report. Expected: `S3_ERROR` after is near zero. Every remaining count is named by call
  site.
- [ ] **Step 4: Gates on the final tree.** Run `CAS*` on release, `CAS*` on `build_asan` (ASan+UBSan), and a
  compile of `build_fast`. Record the three results in the report.
- [ ] **Step 5: Commit** any reference changes: `Update S3 error references for expected answers`.
