# Expected S3 answers do not count as errors

**Decision.** Split S3 error accounting into two layers. Each layer counts an answer only when it is a failure at
that layer.

- **Requests** (`S3*RequestsErrors`, `DiskS3*RequestsErrors` in `PocoHTTPClient`). A 412 to a conditional write
  is a correct answer, and so is a 404 inside `Expect404ResponseScope`. Neither counts as a request error.
- **Operations** (`ReadBufferFromS3RequestsErrors`, `WriteBufferFromS3RequestsErrors`, `S3_ERROR` in `system.errors`).
  An answer is silent only when the caller declared that it handles it:
  - a key-absent 404 on GET under `Expect404ResponseScope`;
  - a precondition failure of a write whose `WriteSettings::object_storage_write_condition_failure_is_expected` is set.

  Everything else counts as today. A caller that later finds a declared answer was a real failure records it with
  `Exception::recordToSystemErrors`.

The exception is still thrown, with the same code and message, so callers that match on it keep working. The default
is unchanged: a caller that declares nothing counts every failure, so a new caller cannot lose a real failure by
omission.

Backlog: CAS-76. Research with file:line evidence for both trees: `master/tmp/gc-bastille/research/s3-expected-errors.md`
(HEAD `9c45adf55715`, upstream/master `edfd65e7be73`).

## Context

- A healthy GC leader showed 16,400 `S3_ERROR` in 10 minutes. The last message carried "This error is expected for
  S3 disk.", which `S3::Client::processRequestResult` appends to any failed disk outcome inside the scope. The working
  hypothesis is GETs of keys that may be absent (`ObjectStorageBackend::readUnder`, `stream`, `probeSentinelUnder`).
  Acceptance item 1 measures the split.
- A lost CAS conditional PUT (412, or 404 on `If-Match`) is thrown by `WriteBufferFromS3` as `S3Exception` and counts.
- HEAD probes and conditional or batch DELETE return outcomes, but every 404 and 412 still increments the request
  error ProfileEvents in `PocoHTTPClient`, scope or not. The class comment of `Expect404ResponseScope` already
  promises that no error ProfileEvents are incremented.
- A condition on a request does not mean the caller accepts its failure. Iceberg writes metadata with
  `If-None-Match: *` and rethrows the conflict unless `IF NOT EXISTS` applies (`IcebergMetadata.cpp:1338-1353`).
  Hence the operation layer needs a declaration, not a header test.
- Upstream has the primitives and has not changed this accounting since our merge base:
  - `Expect404ResponseScope` (per fiber since `4fd1fb677d8a`);
  - `Exception::SuppressErrorCodesScope` with `recordToSystemErrors`; upstream users include `Values` parsing,
    `RowPolicy` and `MergeTreeData`;
  - the "412 is expected" log rule (`b5143bbfa8ef`).
- CAS keeps expected answers visible in its own `cas_requests_total` (`ok`/`exists`/`conflict`/`miss`/`error`).

## Request layer

`PocoHTTPClient`, the `>= 300` error-metric branch, skips two cases:
- a 412 when the method is PUT, POST or DELETE and the assembled `poco_request` carries `if-match`, `if-none-match` or
  `x-goog-if-generation-match`. Header names are lower case on both trees. Do not reuse the `Expect: 100-continue`
  flag: it also depends on method, size and configuration.
- a 404 while `Expect404ResponseScope::is404Expected()`.

A 412 to a GET (`ReadBufferFromS3` sends `If-Match` for read consistency) still counts.

**Missing bucket.** This layer sees only the status, so a scoped 404 for a missing bucket stops counting here. Two
paths reach it without an exception:
- HEAD. The answer has no body. The existence helpers (`getObjectInfoIfExists`, `objectExists`) already return absence
  for `NO_SUCH_BUCKET`.
- DELETE. `S3::Client::DeleteObject` and `S3::Client::DeleteObjects` open the scope themselves, so every DELETE 404 is
  skipped, `NoSuchBucket` included. A caller that treats `S3::isNotFoundError` as success drops it.

The operation layer parses the code, so `NoSuchBucket` on GET still counts in `S3_ERROR`. After this change, a missing
bucket on these two paths shows in no counter. Accepted: the scope already mutes the log line for it, and a missing
bucket fails every unconditional PUT and LIST, which still count.

## Operation layer

| File | Change |
|---|---|
| `src/IO/S3Common.{h,cpp}` | a factory that constructs an `S3Exception` inside `Exception::SuppressErrorCodesScope` and returns it. The scope covers only the constructor, so no network suspension happens inside it and fibers are safe. |
| `src/IO/WriteSettings.h` | `bool object_storage_write_condition_failure_is_expected = false;`, next to `object_storage_write_if_match`. Both trees have those fields. |
| `src/IO/WriteBufferFromS3.cpp` | single-part PUT and `CompleteMultipartUpload` classify each attempt's answer. An answer is declared when the flag is set and its parsed error is the one callers match on: `PreconditionFailed` (the predicate of `S3Exception::isPreconditionFailed`), or `NO_SUCH_KEY` to an `If-Match` write. A 412 whose body does not parse is not declared and counts, so CAS never rethrows a suppressed exception it failed to recognize. The retry loop keeps the classification of the last answer, and the throw after the loop uses the factory only when that answer was declared. Single-part PUT reaches that throw even with one attempt (404 path). Skip `WriteBufferFromS3RequestsErrors` for a declared answer. |
| `src/IO/ReadBufferFromS3.cpp` | a `NO_SUCH_KEY` / `RESOURCE_NOT_FOUND` under the scope is thrown through the factory. `processException` skips `ReadBufferFromS3RequestsErrors` for exactly that condition. A 412 keeps `S3_OBJECT_CHANGED_DURING_READ` and counts. |
| CAS `conditionalWriteSettings` | sets the flag. `finalizeConditionalWrite` maps the declared answers by the same predicate and rethrows anything else, which was never suppressed. |
| scope users that rethrow | `DataPartStorageOnDiskBase` and `DataPartStorageOnDiskPacked` rethrow a scoped 404 when the archive still exists. They call `recordToSystemErrors` before `throw`. That restores `S3_ERROR` only: the buffer counter stays skipped, because at the read layer the 404 was the declared answer and the failure is the caller's conclusion. Audit the other GET users of the scope the same way: `StorageReplicatedMergeTree`, `MetadataStorageFromPlainObjectStorage`, the `NO_SUCH_UPLOAD` scope in `WriteBufferFromS3`. |
| `src/IO/Expect404ResponseScope.h`, `src/Common/ProfileEvents.cpp` | the class comment and the six counter descriptions say which answers they skip |

Not changed:
- Iceberg sets no flag, so its conflicts count in `S3_ERROR` as today. Making `CREATE TABLE IF NOT EXISTS` silent is a
  separate upstream change: it would set the flag and record on its rethrow path.
- `S3::getObjectInfo` is a strict lookup. It opens the scope only to mute the log, then builds its own `S3Exception`
  for a missing key. That exception still counts in `S3_ERROR`. The request layer no longer counts the 404, because
  the scope is open.

CAS's conditional writes run on the calling thread (synchronous `TaskTracker`). That is required for the scope at
HEAD, which is `thread_local` there.

## Counters not touched

| Counter | Why |
|---|---|
| `CurrentMetrics::DiskS3NoSuchKeyErrors` | already skips scoped `NO_SUCH_KEY` |
| `system.blob_storage_log` | records each API outcome (after SDK retries) with its `S3Errors` code, before any exception exists |
| `system.error_log` | samples `system.errors`, so it follows `S3_ERROR` |
| query `ProfileEvents` in `query_log` | snapshot of the same ProfileEvents |
| a failed query | an escaping exception still fails the query |
| a later exception built from this one (wrapped with another code, rebuilt from a remote reply) | a new failure; it counts |

## Acceptance

Item 1 measures the before and after; items 2-16 are unit tests, red first, in
`src/IO/S3/tests/gtest_aws_s3_client.cpp` against its mock HTTP server unless noted. Columns: request = the two
request ProfileEvents of the verb; buffer = `Read/WriteBufferFromS3RequestsErrors`; errors = the `system.errors`
code. "+1" means the counter changes as today.

1. A count on a named CAS workload, before and after: `S3_ERROR` and the six ProfileEvents, with attribution from
   `system.blob_storage_log` (`error_code` by `event_type` and object kind from `remote_path`) and
   `cas_requests_total` (verb and outcome). AC #1 of CAS-76; yardstick or a soak stand.

| # | Case | request | buffer | errors |
|---|---|---|---|---|
| 2 | conditional single-part PUT, 412, flag set | 0 | 0 | `S3_ERROR` 0, exception thrown with `<Code>` `PreconditionFailed` |
| 3 | `If-Match` PUT, 404, flag set, under the scope | 0 | 0 | `S3_ERROR` 0, exception thrown |
| 4 | conditional single-part PUT, 412, flag not set (the Iceberg shape) | 0 | +1 | `S3_ERROR` +1 |
| 5 | unconditional PUT answered 412 | +1 | +1 | `S3_ERROR` +1 |
| 6 | conditional `CompleteMultipartUpload`, 412, flag set | 0 | 0 | `S3_ERROR` 0 |
| 7 | conditional DELETE, 412 (outcome API) | 0 | none | none |
| 8 | GET 404 under the scope / outside the scope | 0 / +1 | 0 / +1 | `S3_ERROR` 0 / +1 |
| 9 | GET with `If-Match`, 412 | +1 | +1 | `S3_OBJECT_CHANGED_DURING_READ` +1 |
| 10 | GET `NoSuchBucket` under the scope | 0 | +1 | `S3_ERROR` +1 |
| 11 | HEAD missing bucket via `objectExists` | 0 | none | none (pins the accepted gap) |
| 12 | single-part PUT, SDK retries a 500 then gets a 412, flag set (SDK retry layer) | +1 for the 500 | 0 | `S3_ERROR` 0 |
| 13 | conditional single-part PUT, 412 with a body that does not parse, flag set | 0 | +1 | `S3_ERROR` +1 |
| 14 | `CompleteMultipartUpload`, flag set: `NO_SUCH_KEY` then `InvalidPart` exhausts the `WriteBufferFromS3` loop | +1 per non-declared answer | +1 | `S3_ERROR` +1 |
| 15 | `CompleteMultipartUpload`, flag set, `If-Match`: `InvalidPart` then a declared 412 | +1 for `InvalidPart` | +1 for `InvalidPart` | `S3_ERROR` 0 |
| 16 | skip-index archive read rethrows a scoped 404 (unit test near `DataPartStorageOnDiskBase`) | 0 | 0 | `S3_ERROR` +1, once |
| 17 | `DeleteObject` answered `404 NoSuchBucket` (the client opens `Expect404ResponseScope` itself) | 0 | n/a | unchanged: the caller decides |

17. On an idle healthy stand with GC running, `S3_ERROR` on the GC leader stays near zero over 10 minutes (before:
    16,400).

Also run:
- upstream stateless tests that compute successes as `Count - Errors`, on an S3 disk:
  `03164_s3_settings_for_queries_and_merges`, `02675_profile_events_from_query_log_and_client`;
- `test_checking_s3_blobs_paranoid`: injected failures still count.

AC #2 of CAS-76 is reworded: the stack-trace clause goes (see Options).

## Options considered

- **Suppress at the CAS call sites** (`SuppressErrorCodesScope` around `readUnder`, `stream`, conditional PUT):
  rejected.
  - It hides retried transient errors inside the scope.
  - A `thread_local` scope held across a request is unsafe with upstream fibers.
  - The request layer still needs the `PocoHTTPClient` change.
- **Silence every 412 to a conditional request at the operation layer**: rejected. A condition is not a declaration
  that the caller handles its failure, as Iceberg shows. A GET 412 is a failed consistency check.
- **A second thread-local scope for 412**, alongside `Expect404ResponseScope`: rejected. Upstream would need a fiber
  slot, so the change would not cherry-pick cleanly. A write already carries its condition in `WriteSettings`, which is
  the natural place to say how its failure is handled.
- **Outcomes instead of exceptions** (`IObjectStorage::tryReadSmallObjectWithMetadata`, `writeSmallObjectIf*`):
  rejected for now.
  - It is the only option without a throw.
  - It costs about 200 lines that copy request building and read checks out of `WriteBufferFromS3` and
    `ReadBufferFromS3`, and upstream has no API to match.
  - Revisit only for the 412 PUT, and only if a profile shows the throw cost matters. The owner made CPU secondary
    on 2026-12-01.
- **Backport upstream pieces first.** The rest of the design already exists at HEAD: `SuppressErrorCodesScope`,
  `recordToSystemErrors`, the 412 log rule. Only one upstream change touches this area: the per-fiber
  `Expect404ResponseScope` (`4fd1fb677d8a`). It is not taken. It needs `src/Common/FiberLocal.h`, which upstream
  builds over a chain of fiber commits (`8ec56deef68f`, `c711e8c6ce0f` and the `Silk` fiber code), none of them at
  HEAD. HEAD has no fibers that could carry the scope across threads. The change uses only the scope's public
  `is404Expected`, so it applies to both versions of the scope unchanged.
- **A counter of expected answers** (`S3ExpectedErrorResponses`): not added. CAS has `cas_requests_total`; an upstream
  reviewer can ask for it, and it is one line.

## Consequences

- Dashboards that alert on `S3_ERROR` or the six ProfileEvents stop firing on healthy CAS pools.
- The request ProfileEvents stop counting correct answers to conditions and scoped 404s for every caller. `Count -
  Errors` now counts them as successful requests.
- A missing bucket probed only through the existence helpers, or met by a DELETE whose caller accepts not-found,
  shows in no counter.
- The change ships as its own commits on the observability branch. They are written to cherry-pick cleanly onto
  upstream/master for a separate upstream PR.
