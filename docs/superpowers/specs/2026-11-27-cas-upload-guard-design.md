---
description: 'Design for stopping and throttling CAS body uploads at the socket: KILL QUERY and max_execution_time end an upload in flight, and the remote write bandwidth limits apply to CAS'
sidebar_label: 'CAS upload guard'
sidebar_position: 119
slug: /superpowers/specs/cas-upload-guard
title: 'CAS upload guard: stop and throttle a body upload at the socket'
doc_type: 'guide'
---

# CAS upload guard: stop and throttle a body upload at the socket {#cas-upload-guard}

Draft 9, 2026-11-28. Rewritten after the reviews `tmp/intents/gaps/UPLOAD-GUARD-REVIEW-r1-astra.md` (correctness) and
`UPLOAD-GUARD-REVIEW-r1-sol.md` (simplicity); rounds 2 and 3 (`UPLOAD-GUARD-REVIEW-r2-astra.md`, `UPLOAD-GUARD-REVIEW-r3-astra.md`) folded in. Draft 9 follows the whole-branch review of the implementation
(`cas-pr1/tmp/guard-final-review/UMBRELLA.md`): the staged part manifest is no longer part of the design, and the
fan-out does not carry `owed` or `shared`. The owner chose the variant (guard only, no upstream backport) and the
three simplifications of this draft on 2026-11-27. A trial of a minimal backport of the merge cancellation predicate
follows as a separate experiment and is not part of this design.
Target: a separate pull request built on the commits of https://github.com/Altinity/ClickHouse/pull/2970
(head `989b0f1536f`), base `antalya-26.8`.
Paths: `CA/` = `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/`, `T/` = `src/Disks/tests/`,
`TX` = `CA/ContentAddressedTransaction.cpp`.
"Measured" means the throwaway spikes of 2026-11-27 (`tmp/intents/gaps/STUDY-UPLOAD-STOP.md`); they ran a different
implementation (guard on blob bodies only). Everything else is read from the code and not run.

## Decision {#decision}

CAS puts a throttler into the `WriteSettings` of the part bodies it uploads: blob bodies and S3 staging objects. The
staged part manifest is not one of them: it stays a control request (see `#manifest`).

- **Bandwidth**, for each of these bodies: `max_remote_write_network_bandwidth`,
  `max_remote_write_network_bandwidth_for_server` and the user network limits apply. Today they are ignored (CAS-572).
- **Stop**, only for a part being built: `KILL QUERY` and `max_execution_time` (when it is set to throw) end the
  upload while it is in flight. The throttler is then wrapped by the upload guard, which checks the query's stop
  around each call. One exception: with S3 staging a data file is uploaded while it is written, and that upload is
  stopped also when the file goes into an existing part (`#s3-staging`).

No shared code changes. No format change, no new setting. No rule for merges or server shutdown: a merge is stopped
through its thread group's cancellation predicate. On this base that predicate never throws for a merge (its context
has no process list element); a newer upstream base gives it a task cancellation verdict.

## Problem {#problem}

- A part's blob bodies are uploaded in one phase, at the transaction commit (`precommitAndUpload`). The query or merge
  pipeline is over by then.
- Inside that phase a query's stop is consulted only before a blob's publication (`PartWriteTxn::ensureBlobPresent`).
  With fewer blobs than upload threads every blob is already in flight.
- Measured on a 2 MB/s link: `KILL QUERY` 119 s into a 740 MB `INSERT` ended it 265 s later;
  `max_execution_time = 120` ended it at 385 s (`tmp/soak-2970/phase1/REPORT.md`).
- A killed `INSERT` that keeps uploading holds its connection, so after `shutdown_wait_unfinished` the server exits
  forcefully, with no table or disk shutdown and no final flush of system logs.
- `ObjectStorageBackend::blobPublicationWriteSettings` builds `WriteSettings` without `remote_throttler`: a CAS
  `INSERT` of 10 MB under a 1 MB/s limit takes 0.17 s.

## How the hook works today {#hook}

Shared code, unchanged:

- `WriteBufferFromS3` puts `write_settings.remote_throttler` into the thread's scope around `UploadPart` and around the
  single `PutObject`, and nowhere else. The multipart control calls run without it.
- The HTTP session hands the thread's throttler to the socket and drops it when the connection goes back to the pool.
  A connection with a half-sent body is not returned to the pool.
- `SocketImpl::throttleSend` calls `throttle(amount, max_block_ns)` when the socket's send budget runs out, with at
  least 32 KiB per call, and credits the budget whatever the call returns.
- `Throttler::throttle` states that throwing from its blocking call is safe and is there for query cancellation.
- `PocoHTTPClient` rethrows a plain `DB::Exception` raised inside a request as it is. A query's stop throws plain
  `DB::Exception`s (`QUERY_WAS_CANCELLED`, `TIMEOUT_EXCEEDED`).
- A cancelled `WriteBufferFromS3` waits for its part tasks and sends `AbortMultipartUpload`.

## Design {#design}

Four small pieces, all in `CA/`.

### 1. The guard {#guard}

`ThrottlerPtr makeUploadGuard(ThrottlerPtr bandwidth, std::function<void()> stop)`:

- without a stop it returns `bandwidth` itself, which may be null: a body that is only throttled uses the caller's
  throttler directly;
- with a stop it returns a wrapper: `throttle(amount, max_block_ns)` runs the stop, calls `bandwidth` (if any) with
  the same arguments, runs the stop again. The other `IThrottler` methods forward. A guard with a stop and no `bandwidth` returns false
  from `throttle` and reports no limit: `isThrottling` false, `getAvailable` the maximum, `getMaxSpeed` and
  `getMaxBurst` 0.

The allowance is passed unchanged: the socket credits the whole refill after one call, so a shorter wait would let
more bytes through than the limit allows. A stop is therefore seen at a send-budget refill, after whatever wait the
limiters impose. This design promises no bound in seconds.

### 2. The stop check {#stop-check}

`std::function<void()> uploadStopCheck()` in `CA/Backend/CasOwner`, called on the thread that publishes:

- empty inside `OwnerScope::owed` or `shared`, on a thread with no group, and when the group's throwing predicate
  is an empty function;
- otherwise a callable that calls the group's throwing cancellation predicate, taken from
  `ThreadGroup::getSharedData`, and holds the `ThreadGroupPtr`. For a query this throws what `throwIfQueryStopped`
  throws at a scan head. For a merge or a mutation the callable exists and never throws on this base.

It owns everything it uses, so it may be called from S3 upload threads and may outlive the scope that built it.
Background owners are not part of it: none of them builds a part, and their checks borrow state that must not
escape.

### 3. Who may be stopped {#who}

A thread-scoped marker, `UploadStopScope`, carries the stop check of the build being published.

- `ContentAddressedTransaction::publishStaging` opens it, with `uploadStopCheck()`, in one place: the branch that
  publishes a new build (`TX`, the branch that ends in `promoteBuild`). The branch that repoints an existing ref does
  not open it.
- `fanOutBlobUploads` reads it on the publishing thread before it dispatches and opens the same scope in every worker
  task. A publisher inside `owed` or `shared` has an empty check, and its workers get that empty check by value.
  The owner flags themselves are not carried to the workers: no `owed` or `shared` scope encloses a blob fan-out in
  this tree.
- The scope ends when `precommitAndUpload` returns: the promote needs no stop.
- `PartWriteTxn::ensureBlobPresent` reads `UploadStopScope::current()` when it builds a body's throttler. Outside a
  scope it is empty and the body is only throttled.

What falls where:

| Work | Scope open | Why |
|---|---|---|
| The result part of an `INSERT`, a merge, a mutation; a part fetched by bytes; a `FREEZE` shadow; a foreground move; the first publication of a `text_index_tmp` scratch and the part that replaces it: every new build that the transaction promotes | yes | the operation fails with an ordinary error and nothing names the build yet |
| A write onto a committed part or onto an existing scratch: the blob bodies of the scratch build | no | transaction commit and rollback rewrite `txn_version.txt` this way and must finish |
| Anything published inside `OwnerScope::owed` or `shared` | open but empty | `uploadStopCheck` returns nothing there |

The existing check before a blob's publication and the handling of a failed attempt in `ensureBlobPresent` are not
changed. One exception to the table: the S3 staging sink takes its stop when the buffer is opened and is stopped as
any failed write of its writer, also for a data file written into a committed part (`#s3-staging`).

### 4. How a body gets its throttler {#carrier}

`BodyGuardScope(key, throttler)`: a thread-scoped binding of one object key to one throttler, with
`BodyGuardScope::forKey(key)` returning the throttler for exactly that key and null otherwise.

- `ensureBlobPresent` opens it around the streaming `publish` of a blob, with
  `makeUploadGuard(source.remote_throttler, UploadStopScope::current())`. A server-side copy opens none.
- `ObjectStorageBackend` reads `forKey` in exactly one place, where it builds the `WriteSettings` of a body: the
  streaming branch of `publish`.

No signature changes. The binding relies on the engine calling the backend synchronously on the same thread, which
holds for every verb today.

### Bandwidth: the throttler travels with the file {#which-throttler}

`writeFile` receives `WriteSettings` from the caller, and the remote write those settings describe is deferred to
commit. `PartStaging::PendingBlob` keeps the caller's `WriteSettings::remote_throttler`, null included, and
`uploadPendingBlobs` copies it into `BlobSource::remote_throttler`. A hardlink or a move of a staged entry copies the
record. Equal content is uploaded once, with the first record's throttler.

Each writer keeps the limit a plain S3 disk gives it: the main `INSERT` its query's, a merge or mutation its task's,
an explicit move its caller's, an automatic move the server's, a restore the table's. A fetch passes none and
throttles its incoming copy. Taking the throttler from the publishing thread instead would change these (checked by
the simplicity review).

### The staged manifest is left alone {#manifest}

The staged part manifest gets no throttler and no stop. Draft 8 gave it both; the implementation showed two costs.

- A stop thrown inside the manifest create is a failed sent write. The engine settles it by reading the key, and an
  absent key ends the query with the retry-later `NETWORK_ERROR`, not with `QUERY_WAS_CANCELLED`. The guard's stop
  runs on the first send of a request, so a query killed shortly before its commit would end that way.
- `stageManifest` serves relinks, repoints, transaction commit and rollback and attaches from fetched bytes. A
  binding there paced all of them with the thread's limiter and could stop none.

A manifest is small: data files are never inline and an oversized inline candidate spills to a blob. Pacing it
changes no bandwidth figure, and cutting it saves nothing. After a `KILL` the manifest create finishes as before and
the query stops at the first blob.

### S3 staging {#s3-staging}

With `cas_staging_backend = s3` the body goes out while the part file is written, through the sink that `writeFile`
creates (`TX`, the `writeObject` call for `StagingBackend::S3`). Measured without a guard: no throttle applies, and a
`KILL` waits about 140 s.

The sink is created with default `WriteSettings` whose only populated field is
`remote_throttler = makeUploadGuard(settings.remote_throttler, uploadStopCheck())`. Its other defaults and its fence
check before finalize stay. A later streamed republication of the staged object is a blob publication and is covered
by piece 4; the server-side copy sends no body.

The sink is decided when the buffer is opened, before the transaction knows whether the part exists. It carries the
stop wherever the writing thread's `uploadStopCheck` is not empty, also for a data file written into a committed
part. That is deliberate: the sink carries a data file (`partFileMustStayBlob`: column data, marks, `primary.idx`,
`data.packed`) while its writer is still producing it, and a stop is one more write failure for that writer. The
small files that commit and rollback rewrite are staged inline and never open the sink.

### What is not covered {#never}

- Ref log, catalog, mount lease, GC state, seals, deletes, the multipart control calls: never throttled, never
  stopped by this design. A throttled lease renewal would fence the mount.
- Reads: the upload guard is never on a read. A read keeps whatever read throttler its `ReadSettings` carry today.
- Files that are not part files (verbatim namespace files, loose table files): unchanged.
- Requests the S3 client sends by itself inside the upload's thread scope share the body's throttler: an OAuth token
  request with `http_client = gcp_oauth`, a region discovery `HeadBucket` on a cold client. The measured GCS run used
  `gcs_hmac`.

## What a stop leaves behind {#after-stop}

A cut body is a failed attempt whose write may have landed. A stop does not promise that the part is abandoned.

- Blob: `ensureBlobPresent` already handles a failure under a stopped query: no further publication of that blob, the
  query's error propagates and the build is abandoned. Removing its precommit is best effort, as today: if that
  fails, the mount keeps the cleanup duty. A body that landed is unreferenced debris for GC; nothing adopts it without
  the `HEAD` and the intent check that run today.
- Staged manifest: not cut by this design. The manifest of an abandoned build is removed by the orphan manifest
  sweep, as before.
- First send on a reused connection: Poco's `HTTPClientSession::write` catches an exception from the first write of a
  keep-alive request, reconnects and writes again. A stop thrown there surfaces from the second write, after one
  extra connection. If the reconnect fails, a network error replaces the stop, and the existing check after a failed
  attempt ends the query.
- Multipart: parts are invisible until `CompleteMultipartUpload`, which carries no guard; the cancelled buffer aborts
  the upload. If the abort fails, an incomplete multipart upload stays in the bucket, as after any failure today.
- S3 staging: the transaction deletes a registered staging key, best effort; a write that landed with its reply lost
  can leave a visible object until the mount-start sweep.
- No correctness argument depends on a throttled body finishing within the mount lease or a request window.

## Merges, mutations and server shutdown {#shutdown}

No rule for them here.

- A merge or mutation on this base has no task cancellation in its thread group's predicate (the predicate looks for
  a process list element and finds none), so its upload runs to the end, as today. Server shutdown waits for it; `SYSTEM STOP MERGES` returns while it continues.
- A rule of our own was measured and rejected: stopping a merge's upload when `IsServerShuttingDown` is set makes the
  merge loop (20 restarts of one merge in a 20 s window), because the flag is set before storages cancel their merges
  and `ABORTED` carries no backoff.
- Queries killed by a shutdown are stopped like any killed query.

## After the move to a newer base {#base-move}

Nothing is redone.

- **The cancellation blocker.** `uploadStopCheck` tests at compile time whether the nested type
  `ThreadStatus::QueryCancellationBlocker` exists. When it does, the selected branch calls its static `isActive` and
  returns nothing while a blocker is active on the publishing thread. On this base the type is absent and the branch
  compiles to nothing. A base that has the type without `isActive` fails to compile in that branch.
- **Merges.** Upstream installs a cancellation predicate on the merge's thread group
  (https://github.com/ClickHouse/ClickHouse/pull/113939); `uploadStopCheck` reads the group's predicate, so a
  cancelled merge reaches the guard with no change. One `static_assert` in `CasOwner.cpp` on the absence of
  `ThreadGroup::setQueryCancellationPredicates` stops the build of such a base and names task CAS-577: add the test
  that a cancelled merge's upload is cut, check that the predicates upstream installs stay valid for as long as the
  stop check holds the group, and remove the sentence about merges from the user docs.

## Approaches considered {#approaches}

| Approach | Why not |
|---|---|
| Check the stop between chunks of the body copy | requests in flight run to their end; throttling there would pace the buffer, not the wire |
| Check cancellation in `PocoHTTPClient` | shared code; it would also cut the cleanup requests of a killed query |
| Stop uploads on `IsServerShuttingDown` | cuts the final flush of system logs; makes merges loop (measured) |
| Backport the upstream predicate and blocker first | shared MergeTree code on a base about to be replaced; not a safe general backport without upstream pull requests 128185 and 127813; removed again at the base move |
| Explicit parameters: a flag in the upload request, an options struct for the manifest, a field in `BlobPublishRequest`, a `create` overload, a field in `TransportAccess` | six signatures change for what two scopes carry |
| The throttler of the publishing thread instead of the file's | wrong limit for an asynchronous move, a projection and a fetch |

## Compatibility {#compat}

- Installations that set the remote write bandwidth limits or the user network limits get slower CAS writes: the
  limits start to apply. The changelog says so.
- A body with a hung store ends as today, by the socket timeout: the guard runs between sends.

## Tests {#tests}

Unit, `T/gtest_cas_upload_guard.cpp`. Fixture for tests 5 to 9: an object storage fake that records the
`WriteSettings` of each `writeObject` and `copyObject` and, when asked, calls a recorded `remote_throttler` once
while the body is written, as the socket would (extend `FakeGenerationObjectStorage` of
`T/gtest_cas_s3_staging.cpp` or put the tests beside it). Streamed blob bodies need a mount of the fake with local
staging; the sink test and the copy check need S3 staging. A guard wraps its limiter, so "reaches limiter A" means
that calling the recorded throttler raises A's byte count and no other's. Limiter identity is checked while the
query is alive; the stop after it is killed.

1. `GuardForwardsAndStops`: no stop gives the bandwidth throttler back (null gives null); with a stop the wrapper
   forwards the amount and the allowance unchanged and throws the stop before and after the inner call; a guard with
   a stop and no limiter stops and reports no limit.
2. `StopCheckIsEmptyWhereWorkMustFinish`: inside `owed`, inside `shared`, on a thread with no group.
   `AMergeThreadGroupGetsAStopThatNeverThrows`: on a thread attached to a merge's thread group the stop does not
   throw.
3. `StopCheckCarriesTheQueryVerdictAndKeepsTheGroup`: built on a killable query's thread (`T/cas_killable_query.h`),
   called on another thread after the kill; after the fixture released its own references a `weak_ptr` to the group
   stays alive as long as the check does.
4. `BodyGuardScopeMatchesTheExactKeyOnly`: `forKey` inside the scope, another key, after the scope, nested scopes.
5. `EachBodyCarriesItsOwnLimiterAndTheStopOnlyInANewBuild`: two blob files written with distinct limiters. Each
   blob body reaches its own limiter. In a new build each throws the query's verdict once the query is killed; in a
   write onto a committed part, inside `owed` and inside `shared` they only forward. Every other `writeObject` of
   the same commit (the part manifest, ref log, lease, catalog) and the server-side copy of an S3-staged blob have a
   null `remote_throttler`.
6. `TheFanOutCarriesTheStopToItsWorkers`: several blobs through the real fan-out; the query is killed after a worker
   entered its publication, and the fake then calls that body's throttler: that call throws the query's verdict and
   no second publication of the blob starts. The test fails if the fan-out stops carrying the scope.
7. `TheLimiterFollowsTheFile`, each arm on a fresh payload: a file hardlinked or moved into another part, published
   from the destination alone, reaches the source file's limiter; equal bytes written twice into one local-staged
   part with different limiters give one body in that publication, charged to the first; an inline candidate larger
   than the inline cap becomes a blob that reaches its writer's limiter.
8. `TheStagingSinkCarriesTheGuardAndKeepsItsDefaults`: the caller's settings carry a limiter and one other
   non-default field; the sink's settings differ from default `WriteSettings` only in `remote_throttler`; it reaches
   the writer's limiter and throws the verdict of a killed query, also for a data file written into a committed
   part; writing `txn_version.txt` under S3 staging opens no sink.

Integration, added to `tests/integration/test_cas_request_window/test.py`, with a new disk whose
`cas_staging_backend` is `s3` and a node with a server-wide limit and a short `shutdown_wait_unfinished`:

1. `test_upload_is_stopped_in_flight`, parametrized by staging backend (local, s3) and by stop (`KILL QUERY`,
   `max_execution_time`): one fresh incompressible body paced by `max_remote_write_network_bandwidth` so that it
   needs over 60 s. The stop is issued after the query's remote write throttler counter in `system.processes` passed
   a threshold above the burst, with most of the body still to send. The timeout is set at submission so that at the
   deadline the body still needs more than 30 s, and the test requires the progress before the deadline. The query
   ends within 20 s of the stop (timed from before the `KILL`, or from the deadline), with code 394 for the kill and
   159 for the timeout; no part; the repeated `INSERT` without a limit succeeds.
2. `test_limit_applies_and_the_mount_stays_live`: a server-wide limit, concurrent `INSERT`s of distinct incompressible
   bodies: the wall time is at least (bytes minus one second of burst) over the limit; while uploads are active
   across more than one lease period the mount's renewal sequence in `system.cas_mounts` advances in the same epoch;
   the lease is pinned in the test's config.
3. `test_killed_transaction_rolls_back_during_a_paced_upload`: the shape of the existing
   `test_killed_implicit_transaction_insert_rolls_back`: one implicit-transaction `INSERT` with a tiny first part and
   a large paced second part. After the first part is visible with `creation_csn = 0` a counter baseline is taken;
   the kill lands in the paced upload of the second part; the first part's version metadata is the rolled-back one
   and the server is up.
4. `test_sigterm_during_insert_upload_is_orderly`: `shutdown_wait_unfinished` below the upload's remaining time;
   SIGTERM to the exact server PID while the paced body is going out; the PID exits; the log gained the exact
   connections-closed success line and "Shut down storages.", no "Will shutdown forcefully" and no `<Fatal>` line;
   the node restarts.

Red evidence has two parts. On the tree before this change the tests end at the progress gate, because the body has
no limiter: that proves the missing pacing. With the limiter and without the stop the kill tests pass the gate and
miss the 20 s bound: that proves the stop.
The module must pass in the default lane and in the "db disk" lane.

## Scope {#scope-out}

Out of this pull request:
- Stopping the upload of a merge or mutation (after the base move, or CAS-570).
- Moves and fetches started in the background: no cancellation predicate upstream either.
- A stop during the wait for a response.
- The error lines of `TaskTracker::safeWaitAll` for cut part tasks (CAS-576).

## Measured {#measured}

Spikes of 2026-11-27 with a guard on blob bodies only, a 200 ms wait cap and a shutdown-flag rule
(`tmp/intents/gaps/SPIKE-UPLOAD-GUARD-2.patch`). They show that the hook works, not what this design will measure.

| Question | Result |
|---|---|
| RustFS, 2 MB/s link | `KILL` 60 s into a 740 MB `INSERT`: ends in 3.1 s with code 394, both multipart uploads aborted, no part |
| GCS (real bucket, `gcs_hmac`) | 10 MB under a 1 MB/s limit: 9.95 s. `KILL` 14 s into a 100 MB `INSERT`: ends in 0.5 s, the multipart upload is aborted, the repeated `INSERT` commits. `cas-fsck`: dangling 0 |
| S3 staging | not covered by a guard on blob publication: 0.47 s for 10 MB under 1 MB/s; `KILL` ends the `INSERT` about 140 s later |
| Log lines | an `<Error>` with a stack trace for cut part tasks (26 lines for one part write); 34 failed requests with 34 distinct URLs in one run |
| Shutdown-flag rule for merges | loops: 20 and 18 restarts in a 20 s window |

## Not established {#limits}

- Delivery of a fixed-length body's buffered tail after the throttler is dropped at teardown, and a reconnect on the
  first keep-alive write: read from the code by the consult, not reproduced. Both make "a cut write may have landed"
  the rule above.
- With AWS client-side monitoring enabled, an exception through the SDK may skip a per-request cleanup hook: read
  from the code, not reproduced. Whether any deployment enables that monitoring was not checked.
- A stop with no bandwidth limit on a real socket has no integration test: the module's proxy reads a whole request
  before it holds it and cannot slow a body. The stand measurement on a rate-shaped proxy covers it.
- A limit low enough for the store's idle timeout to close a connection mid-body (below about 1.6 KB/s): not run.
