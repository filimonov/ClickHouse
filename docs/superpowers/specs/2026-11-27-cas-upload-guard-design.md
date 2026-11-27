---
description: 'Design for stopping and throttling CAS body uploads at the socket: KILL QUERY and max_execution_time end an upload in flight, and the remote write bandwidth limits apply to CAS'
sidebar_label: 'CAS upload guard'
sidebar_position: 119
slug: /superpowers/specs/cas-upload-guard
title: 'CAS upload guard: stop and throttle a body upload at the socket'
doc_type: 'guide'
---

# CAS upload guard: stop and throttle a body upload at the socket {#cas-upload-guard}

Draft 5, 2026-11-27. Folds in the consult `tmp/intents/gaps/B-UPLOAD-GUARD-astra.md`. The owner chose this variant
(guard only, no upstream backport) on 2026-11-27; a trial of a minimal backport of the merge cancellation predicate
follows as a separate experiment and is not part of this design.
Target: a separate pull request built on the commits of https://github.com/Altinity/ClickHouse/pull/2970
(head `989b0f1536f`), base `antalya-26.8`.
Paths: `CA/` = `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/`, `T/` = `src/Disks/tests/`.
"Measured" means the throwaway spikes of 2026-11-27 (`tmp/intents/gaps/STUDY-UPLOAD-STOP.md`); everything else is read
from the code and not run.

## Decision {#decision}

CAS passes its own `IThrottler`, the upload guard, with every body it uploads. The guard has two independent parts:

- **Bandwidth**, for every body: `max_remote_write_network_bandwidth`, `max_remote_write_network_bandwidth_for_server`
  and the user network limits apply to CAS uploads. Today they are ignored (CAS-572).
- **Stop**, only where a part write can be abandoned: the bodies of a part that is being built. `KILL QUERY` and
  `max_execution_time` end such an upload in flight, not after it.

No shared code changes. No format change, no new setting. No rule of its own for merges: a merge is stopped through
its thread group's cancellation predicate, which this base does not have yet and a newer upstream base has.

## Problem {#problem}

- A part's blob bodies are uploaded in one phase, at the transaction commit
  (`ContentAddressedTransaction::precommitAndUpload`). The query or merge pipeline is over by then.
- Inside that phase a query's stop is consulted only before a blob's publication (`PartWriteTxn::ensureBlobPresent`).
  With fewer blobs than upload threads every blob is already in flight.
- Measured on a 2 MB/s link: `KILL QUERY` 119 s into a 740 MB `INSERT` ended it 265 s later;
  `max_execution_time = 120` ended it at 385 s (`tmp/soak-2970/phase1/REPORT.md`).
- Server stop: a killed `INSERT` that keeps uploading holds its connection, so after `shutdown_wait_unfinished` the
  server exits forcefully, with no table or disk shutdown and no final flush of system logs.
- `ObjectStorageBackend::blobPublicationWriteSettings` builds `WriteSettings` without `remote_throttler`, so a CAS
  `INSERT` of 10 MB under a 1 MB/s limit takes 0.17 s.

## How the hook works today {#hook}

Facts the design rests on, all in shared code that stays unchanged:

- `WriteBufferFromS3` puts `write_settings.remote_throttler` into the thread's scope around `UploadPart` and around the
  single `PutObject`, and nowhere else. `CreateMultipartUpload`, `CompleteMultipartUpload` and `AbortMultipartUpload`
  run without it.
- The HTTP session hands the thread's throttler to the socket and drops it when the connection goes back to the pool.
  A connection with a half-sent body is not returned to the pool.
- `SocketImpl::throttleSend` calls `throttle(amount, max_block_ns)` when the socket's send budget runs out, with at
  least 32 KiB per call, and credits the budget whatever the call returns.
- `Throttler::throttle` states that throwing from its blocking call is safe and is there for query cancellation.
  Upstream's own throttler throws `LIMIT_EXCEEDED` on the same path.
- `PocoHTTPClient` rethrows a `DB::Exception` raised inside a request as it is: no SDK retry.
- A cancelled `WriteBufferFromS3` waits for its part tasks and sends `AbortMultipartUpload`.

## Design {#design}

### The guard {#guard}

A class in `CA/Backend/` that implements `IThrottler` and holds an optional inner throttler and an optional stop
check.

- `throttle(amount, max_block_ns)`: run the stop check; call the inner throttler with the allowance it was given; run
  the stop check again.
- The allowance is passed unchanged. A shorter one would weaken the limit: the socket credits the whole refill after
  one call, so at 100 KiB/s a 32 KiB refill needs 312 ms and a 200 ms cap would let about 160 KiB/s through.
- A stop is seen at the next refill: within one refill's wait, which is `amount / rate`.
- The guard is built on the thread that starts the upload and is called on S3 upload threads. It keeps what it needs
  by value and reads no thread-local state when called.

### Bandwidth: the throttler travels with the file {#which-throttler}

`writeFile` receives `WriteSettings` from the caller, and the remote write those settings describe is deferred to
commit. The staging record of a pending blob (`PartStaging::PendingBlob`) keeps the caller's optional
`WriteSettings::remote_throttler`. A hardlink or a move of a staged entry copies the record and the throttler with it;
equal hashes are uploaded once and charged once. A plain S3 disk and a CAS disk then throttle the same operation by
the same object: an `INSERT`, a merge and a mutation by their operation's settings, a move by its caller's, a restore
by the table's. A fetch passes no throttler (it throttles its incoming copy), so its upload is not throttled, as on a
plain S3 disk.

A body with no file of its own (the staged manifest, a blob spilled from inline entries) takes the throttler of the
publishing thread's context.

### Stop: opt-in for a part being built {#stop-check}

The stop is not a property of the guard. The code that publishes passes a stop check only when the work can be
abandoned and redone:

| Publication | Stop check |
|---|---|
| Blob bodies and the staged manifest of a part being built (`precommitAndUpload` of a new ref) | yes |
| A write of an S3 staging object while a part file is written | yes |
| A standalone write onto a committed part: the restaged manifest of `repointRef` | no, bandwidth only |
| Anything inside `OwnerScope::owed` or `shared` | no, bandwidth only |

Why the third row: transaction commit and rollback rewrite `txn_version.txt` on every part they touch
(`MergeTreeTransaction.cpp`, `VersionMetadataOnDisk.cpp`). On a CAS disk that is a standalone write: it stages a new
manifest and repoints the part. A killed query's rollback must finish; cutting it there would be the server
termination the stop design of pull request 2970 keeps out.

The stop check itself is a new helper in `CA/Backend/CasOwner`. It returns a callable that can be called from any
thread and throws the verdict of the owner of the calling thread's work:

1. The background owners in scope, as `throwIfBackgroundStopped` reports them.
2. The thread group's throwing cancellation predicate, captured from `ThreadGroup::getSharedData` when the upload
   starts. For a query this is the verdict `throwIfQueryStopped` throws at a scan head. The helper keeps the group
   alive.

### What a stop leaves behind {#after-stop}

A cut body is a failed publication attempt whose write may have landed.

- `ensureBlobPresent` already handles a failure under a stopped owner: the background verdict first, then the query's
  veto; no further publication of that blob is started.
- A single `PutObject` cut mid-body creates no object. One cut after its last byte left may create it: the caller sees
  a failure either way. For a blob that is unreferenced debris for GC; nothing adopts it without the `HEAD` and the
  intent check that run today.
- Parts of a multipart upload are invisible until `CompleteMultipartUpload`, which the guard does not cover; the
  cancelled buffer aborts the upload. If the abort fails, an incomplete multipart upload stays in the bucket, as after
  any failure today.
- The part write then abandons its build: the precommit is removed and the query gets its own stop error.
- No correctness argument depends on a throttled body finishing within the mount lease or a request window.

### The staged manifest {#manifest}

`PartWriteTxn::stageManifest` writes the manifest before the precommit, through `stagingPutIfAbsent`.

- A manifest whose precommit never happened is cleaned by existing code: the orphan manifest sweep removes the body,
  and stale precommits are swept too.
- The engine's handling of a failed sent write is unchanged: an owed read of the exact key settles it; matching bytes
  confirm success, anything else ends the call without a resend. The fence check after the write stays.
- Carrier: an optional parameter of the engine's `create`. The engine hands it to the backend inside the
  `TransportAccess` token of each physical write attempt; the settling read builds its own token without it.
  `Backend::write` keeps its signature (136 classes derive from `Backend`). Not a scope around `stagingPutIfAbsent`,
  which would also cover the settling read.
- The stop check is passed for a part being built and omitted for a standalone write, per the table above.

### S3 staging {#s3-staging}

With `cas_staging_backend = s3` the body goes out while the part file is written, through the staging sink
(`ContentAddressedTransaction.cpp`, where the sink calls `writeObject`). Measured without the guard: no throttle
applies, and a `KILL` waits about 140 s.

- The guard goes into the `WriteSettings` of that `writeObject`, with the caller's throttler and the stop check. The
  sink's transport defaults and its fence check before finalize stay.
- A later streamed republication of the staged object is a blob publication and carries the guard. The server-side
  copy sends no body and carries none.
- After a cut: a registered staging key is deleted by the transaction; a `PUT` or a completion that landed with its
  reply lost can leave a visible object until the mount-start sweep; a lost create reply or a failed abort can leave
  an incomplete multipart upload, which that sweep does not see.

### What never carries the guard {#never}

Ref log, catalog, mount lease, GC state, seals, deletes and every read: owner transitions and their bounded cleanup.
A throttled lease renewal would fence the mount. A test fixes this: the `WriteSettings` of a control request carry no
throttler. One qualification: with `http_client = gcp_oauth` a token request can run inside the upload's thread scope
and be throttled with it; the measured GCS run used `gcs_hmac`.

## Merges, mutations and server shutdown {#shutdown}

This pull request adds no rule for them.

- A merge or mutation on this base has no cancellation predicate on its thread group, so its upload runs to the end,
  as today. Server shutdown and `SYSTEM STOP MERGES` wait for it.
- A rule of our own was measured and rejected: stopping a merge's upload when `IsServerShuttingDown` is set makes the
  merge loop, because the flag is set before storages cancel their merges and `ABORTED` carries no backoff (20
  restarts of one merge in a 20 s window).
- Upstream installs a latched predicate on the group before any thread attaches
  (https://github.com/ClickHouse/ClickHouse/pull/113939). On a base that has it, a cancelled merge reaches the guard
  through rule 2 of the stop check with no change to CAS code.
- Queries killed by a shutdown are stopped like any killed query. A killed `INSERT` then ends within seconds, so the
  server leaves through the orderly path and the final flush of system logs runs.

## After the move to a newer base {#base-move}

Nothing here is redone. Two things are added, each with a test; [three checks](#tripwires) make sure they are:

1. A regression test that a cancelled merge's upload is cut (shutdown, `SYSTEM STOP MERGES`).
2. Upstream's `ThreadStatus::QueryCancellationBlocker` marks work that must not be interrupted. The stop check is
   then also omitted when a blocker is active on the publishing thread before the fan-out. The opt-in rule above
   already keeps the known cases (transaction commit and rollback) out; the blocker covers what upstream adds later.

### How the base move cannot skip them {#tripwires}

Three checks that fire by themselves on a base that has the upstream work:

1. **Build.** `CasOwner.cpp` holds two `static_assert`s on the absence of upstream's symbols:
   `ThreadStatus::QueryCancellationBlocker` and `ThreadGroup::setQueryCancellationPredicates`. Each message says what
   to do and names this section. The build of the new base stops there until the stop check respects the blocker and
   the assert is removed.
2. **Test.** The integration module has the test "SIGTERM while a background merge uploads: the process exits within
   15 s" marked `xfail(strict=True)` with the reason "no merge cancellation predicate on this base". On a base with
   the predicate it passes, and a strict `xfail` that passes fails the run until the mark is removed.
3. **Backlog.** Task CAS-577 lists the two additions and the user docs sentence to remove ("a merge's upload is not
   stopped"). It is a dependency of the base move task.

## Approaches considered {#approaches}

| Approach | Why not |
|---|---|
| Check the stop between chunks of the body copy | requests in flight run to their end; throttling there would pace the buffer, not the wire |
| Check cancellation in `PocoHTTPClient` | shared code; it would also cut the cleanup requests of a killed query |
| Stop every upload, or every merge's upload, on `IsServerShuttingDown` | cuts the final flush of system logs; makes merges loop (measured) |
| Backport the upstream predicate and blocker first (six commits, +233 -15, applied in a scratch tree) | shared MergeTree code on a base that is about to be replaced; needs the fork's export predicate reconciled; not a safe general backport without upstream pull requests 128185 and 127813; removed again at the base move |
| The guard with an opt-in stop, picked | cuts a body in flight and throttles at the wire through an extension point upstream built for cancellation; survives the base move unchanged |

## Compatibility {#compat}

- Installations that set the remote write bandwidth limits or the user network limits get slower CAS writes: the
  limits start to apply. The changelog says so.
- Control requests are not throttled, so a low limit cannot fence a mount.
- A body with a hung store ends as today, by the socket timeout: the guard runs between sends, not inside a blocked
  one.

## Tests {#tests}

In the order the implementation follows. Each fails before its step.

Unit, `T/gtest_cas_upload_guard.cpp`:
1. `GuardWithoutInnerAndWithoutStopPasses`.
2. `GuardForwardsTheAmountAndTheAllowanceUnchanged`.
3. `GuardThrowsTheStopBeforeAndAfterTheInnerCall`.
4. `StopCheckCarriesTheQueryVerdictToAnotherThread`: built on a thread of a killed query, called on a plain thread.
5. `ACutBodyUnderAStoppedQueryStartsNoSecondPublication` and `ABackgroundVerdictWinsOverTheCutBodysError`: an in-memory
   backend whose `publish` calls the guard it was given.
6. `ThePendingBlobKeepsTheWritersThrottlerAcrossHardlinkAndMove`, `EqualHashesAreChargedOnce`.
7. `ControlRequestsCarryNoThrottler`: the settings of every control write and read.
8. `APartBuildPassesTheStopAndAStandaloneWriteDoesNot`: the manifest of a new ref gets a stop check, the restaged
   manifest of `repointRef` gets the throttler only; the same inside `owed`.
9. `ACutStagedManifestIsSettledAndNotResent`: settlement with matching, absent and conflicting bytes.
10. `NoOtherConditionalWriteCarriesTheGuard`.
11. `TheStagingSinkCarriesTheGuard`.

Integration, `tests/integration/test_cas_upload_guard/` (RustFS or MinIO; the throttle makes the upload slow):
1. A CAS `INSERT` of 10 MB under `max_remote_write_network_bandwidth = 1000000` takes at least 8 s and the throttler
   counters move. The same under the server-wide limit, and with `cas_staging_backend = s3`.
2. Sustained rate at 100 KiB/s with concurrent uploads under one shared limit stays within the limit.
3. `KILL QUERY` 3 s into an `INSERT` that needs 30 s under the limit: the query ends within 5 s with code 394; no part;
   a repeat of the `INSERT` succeeds. The same with `max_execution_time`, and with S3 staging.
4. A killed transactional `INSERT`: after `KILL` during the upload and the rollback, the server is up and the parts'
   version metadata is the rolled-back one.
5. SIGTERM while an `INSERT` uploads: the process leaves through the orderly path, and a query logged right before
   the signal is in `system.query_log` after the restart.
6. Under a server-wide limit of 100 KiB/s and an upload longer than the mount lease, the mount stays live and a small
   `INSERT` into another table commits.

All of these run in the default lane and in the "db disk" lane.

## Scope {#scope-out}

Out of this pull request:
- Stopping the upload of a merge or mutation (after the base move, or CAS-570).
- Moves and fetches: no cancellation predicate upstream either.
- `max_remote_read_network_bandwidth` for CAS reads: not checked whether it applies.
- A stop during the wait for a response.
- The error lines of `TaskTracker::safeWaitAll` for cut part tasks (CAS-576).

## Measured {#measured}

Spikes of 2026-11-27, guard on blob bodies only (`tmp/intents/gaps/SPIKE-UPLOAD-GUARD-2.patch`).

| Question | Result |
|---|---|
| RustFS, 2 MB/s link | `KILL` 60 s into a 740 MB `INSERT`: ends in 3.1 s with code 394, both multipart uploads aborted, no part |
| GCS (real bucket, `gcs_hmac`) | 10 MB under a 1 MB/s limit: 9.95 s. `KILL` 14 s into a 100 MB `INSERT`: ends in 0.5 s, the multipart upload is aborted, the repeated `INSERT` commits. `cas-fsck`: dangling 0 |
| S3 staging | not covered by a guard on blob publication: 0.47 s for 10 MB under 1 MB/s; `KILL` ends the `INSERT` about 140 s later |
| Log lines | one `<Error>` with a stack trace per cut part task; no SDK retry of a cut request (34 failed requests, 34 URLs) |
| Shutdown-flag rule for merges | loops: 20 and 18 restarts in a 20 s window |

## Not established {#limits}

- The guard on the staging sink and on the staged manifest: not spiked.
- Delivery of a fixed-length body's buffered tail after the guard is cleared at teardown: read from the code by the
  consult, not reproduced.
- With AWS client-side monitoring enabled, an exception through the SDK may skip a per-request cleanup hook: read
  from the code by the consult, not reproduced. Whether any deployment enables that monitoring was not checked.
