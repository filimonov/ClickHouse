---
description: 'Design for stopping the upload of a merge, a mutation, a fetch or a move on a CAS disk: upstream cancellation and shutdown commits are ported, fetches and moves get a thread group, and the CAS upload guard picks up the cancellation.'
sidebar_label: 'CAS merge upload stop'
sidebar_position: 120
slug: /superpowers/specs/cas-merge-upload-stop
title: 'Stopping the upload of a merge, a mutation, a fetch or a move on a CAS disk'
doc_type: 'guide'
---

# Stopping the upload of a merge, a mutation, a fetch or a move on a CAS disk {#cas-merge-upload-stop}

Implemented 2026-11-29 on branch `work/antalya-26.8/cas-upload-guard` (pull request 2974); the section `#as-built` at the end lists where the code departed from this text. Draft 9, 2026-11-29 (reviews five to eight folded: `MERGE-STOP-REVIEW-r5-sol.md` to `-r8-sol.md`; review closed). Adds fetches and moves (`#fetch-move`, from the consults `FETCH-MOVE-STOP-CONSULT-astra.md` and `FETCH-MOVE-STOP-CONSULT-2-astra.md`; decided by the owner on 2026-11-29). After four reviews under `tmp/intents/gaps/`: `MERGE-STOP-REVIEW-r1-astra.md` (three
blockers in the port set of draft 1), `MERGE-STOP-REVIEW-r2-astra.md` (port set and order confirmed, seven
corrections) and `MERGE-STOP-REVIEW-r3-sol.md` (one blocker: port 1 exposes a CAS cleanup defect; a semantic
conflict in port 8; the blocker must follow work into pool threads) and `MERGE-STOP-REVIEW-r4-sol.md` (no
blocker; port 9 moved up; test oracles made checkable). The owner decided on 2026-11-28: the work goes into
https://github.com/Altinity/ClickHouse/pull/2974 as a second commit series, on top of its head `7e25d52e212`; the
change is upstream ports plus the corrections CAS needs, and one commit of our own in shared code for fetches
and moves, shaped to be sent upstream.
Paths: `CA/` = `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/`, `T/` = `src/Disks/tests/`.
"Measured" means two throwaway builds on a 2 MB/s stand: `tmp/soak-2970/spike-port/REPORT.md` (step 1) and
`tmp/soak-2970/spike-port-2/REPORT.md` (step 2). Neither build is the port set of this draft: see `#limits`.

## Decision {#decision}

Port eleven upstream changes (nine whole, two in part), fix one CAS defect that port 1 would expose, make two small changes in CAS, and
add one commit of our own in shared code that gives a replication fetch and a part move the cancellation a merge
has (`#fetch-move`).

- The ports give a merge and a mutation a cancellation predicate in their thread group, a blocker that protects
  work which must finish, and a server shutdown that cancels running merges before it waits for them.
- The CAS upload guard already stops an upload through the thread group's predicate (`uploadStopCheck`,
  `CA/Backend/CasOwner.cpp`). With the ports it stops the upload of a merge or a mutation with no change to the
  guard itself.
- CAS: recursive removal of a part discards what its transaction staged (a stopped byte fetch otherwise
  publishes the part it just removed); remove one tripwire; ask the blocker directly; correct tests and docs.

No new setting, no format change, no CAS protocol change. Our own shared code is the resolution of port
conflicts and the one fetch-and-move commit.

## Problem {#problem}

On a CAS disk the bodies of the result part of a merge or a mutation are uploaded at the disk commit (local
staging) or while each file is written (S3 staging). On this base nothing can cut that upload on the server that
runs it:

- `SYSTEM STOP MERGES`, `KILL MUTATION`, `DROP TABLE` and `DETACH TABLE` return or wait while the upload runs to its
  end. Measured on the build of pull request 2974: a merge uploaded for 425 to 472 s after `SYSTEM STOP MERGES`.
- Server shutdown waits for the upload. Measured on the step 1 build, which has the same shutdown code as the base:
  191 to 301 s in six cases with no client connected, ending in SIGKILL from the supervisor in three of them. A killed server does not release its
  mount lease, and the next start waits about a minute for it.

Cause: a merge's thread group has a cancellation predicate that looks for a process list element and finds none, so
it never throws. The merge cancellation flags are checked between blocks of data, and a merge that sits in its
upload reads no blocks. At shutdown `MergeTreeBackgroundExecutor::wait` cancels nothing: storages cancel their
merges later.

## What is ported {#ports}

All from `ClickHouse/ClickHouse` master (checked through `cf7ef0be053`, 2026-11-18), in this order. Ports 1, 2, 3,
8 and the second commit of port 7 are merge commits: `git cherry-pick -m 1 -x`. The others: `git cherry-pick -x`.
Commit order: the CAS fix of `#cas-changes` item 1; ports 1, 2, 3, 4, 9, 5, 6, 7 (two picks), 8; ports 10
and 11 (`#fetch-move-ports`); the fetch-and-move commit (`#fetch-move-commit`); CAS tests and docs. Port 9 goes
right after port 4, so pool jobs inherit the blocker before ports 7 and 8 make anything cancellable. The ordered deltas
were replayed against `7e25d52e212` without a build: no port needs a later one, and port 9 replays cleanly on
port 4. The series is one deployment unit; a commit inside it must build, not be safe to ship alone. Ports 1 to 3 go
in together: with port 1 alone the OOM canary would cancel every later merge.

| # | Upstream | What it does | Conflicts here |
|---|---|---|---|
| 1 | `691db87c896` (PR; carries `62fc771ea21`, `3e1b29bef47`, `2fcf67f8c83`, `69aa7f447b8`, `39a740ddd19`) | Shutdown: stop the four background executors from starting tasks, cancel running merges and fetches (a cancellation that also catches a task that registers late), then wait | the fetch part meets the CAS relink path in `src/Storages/MergeTree/DataPartsExchange.cpp`: see `#port-1-fetch` |
| 2 | `d59f7af75b3` (PR; carries `2a033adaa3e`, `013e2096057`) | The executor releases the tasks left in its queue after its workers joined | none in the trial apply |
| 3 | `589d92cfa62` (PR; carries `d5040797b32`) | The OOM canary cancels only the merges that run now. Without it, port 1's lasting cancellation would make every later merge on a running server start cancelled after one OOM event | clean in the ordered replay |
| 4 | `66ab027fa0e` | `ThreadStatus::QueryCancellationBlocker`; transaction commit and rollback hold it, in the transaction itself and in its two callers | `ThreadStatus.cpp`, `MergeTreeTransaction.cpp` (keep the base's finalization logic). Upstream's callers live in `TransactionManager`, which this base does not have: put the two outer guards in `TransactionLog::finalizeCommittedTransaction` and `TransactionLog::rollbackTransaction`. The first also covers the commit that recovery finalizes; `commitTransaction` is the wrong place, its precommit must stay cancellable. The trial lost these two |
| 5 | `85c0301d2b5` (PR 127263) | Rollback of a merge or mutation holds the blocker | clean |
| 6 | `16d34d5a333` (product part of PR 130818) | S3 cleanup holds the blocker: `abortMultipartUpload` in `WriteBufferFromS3` and in `copyS3File`, `DiskObjectStorageTransaction::undo`, `IMergeTreeDataPart::removeIfNeeded` | one include line. Its separate test commit `fdda364d55b` needs a fixture this base lacks and is not taken; `#tests` replaces it with a CAS test of a retried abort |
| 7 | `9e118a6716f` (PR 123739) with `8802b185fc2` | `ThreadGroup::setQueryCancellationPredicates`; merge and mutation install predicates; the vector index build checks them; the test fixes that time the cancellation | clean |
| 8 | `356ae390b44` (PR 113939) | The predicate is installed before the first attach and latched; the S3 read checks it. Needed for S3 staging, whose writers open while the merge prepares. With it a TTL merge is cancellable the same way | no textual conflict in the product, one semantic: in `ReadBufferFromS3.cpp` the new throwing `checkIfNotCancelled` lands after this fork's early return on the Boolean predicate. Put the throwing check first and keep the Boolean one (exports use it). In `broken_s3.py` keep the base mock and add the object-GET fault hook |
| 9 | `c3d80332e98` | `QueryCancellationBlocker::isActive`, and a `ThreadPool` job inherits the blocker of the thread that scheduled it (a snapshot taken when the job is queued, held for that job only) | applies cleanly after port 4; picked right after it |

### Port 1 next to the CAS relink path {#port-1-fetch}

Upstream installs the fetch cancellation on the response buffer before its first read, so it covers the response
header, the metadata of a zero-copy fetch and the bytes. The check runs before a refill: a refill that is already
blocked, and the separate relink confirmation request, are not cut. The CAS relink branch reads a manifest from the same
response and can fall back to a byte fetch. The resolution:

- Keep from the base: pool negotiation, forced-disk reservation, manifest validation, the confirmation request
  with its own buffer, and the difference between "relink not possible" and an exception.
- Add from upstream: the configured read buffer with delayed initialization, the list-wide cancellation installed
  before the first refill, `next` before the cookies are read, one registration in the fetch list after the common
  header, and the per-entry callback installed before the code branches into relink or bytes.
- Before either recursive byte retry, release the list entry and the directory lock; keep the same disk and both
  disabled capabilities.

Left out, each for a reason:

| Upstream | Why not |
|---|---|
| `c305ddd586a` (PR 124122, port 5 of draft 1) | fixes the affected-rows query of a mutation, not the upload: port 7 already checks the partition and the task in the predicate |
| `8ec56deef68` (blocker state per fiber) | this base lacks the fiber integration it builds on; no reviewed path runs on a fiber |
| `fdd38e41caa` (PR 128185) | stops the other reads of a merge that failed by itself: outside the upload stop |
| `f76039cd11e` (PR 127813), `ea9f08e4dee` | objects left on a plain S3 disk by a cancelled merge or mutation. Both conflict here (`MergeTask`, `MutateTask`, `IDataPartStorage`, tests). See `#mixed-disks` |
| `6f270efd196`, `9c5b4155361` | profile accounting of `OPTIMIZE`; they do not carry the query's kill into the merge |

## CAS changes {#cas-changes}

1. `ContentAddressedTransaction::removeRecursive` on a part directory discards what the transaction staged for
   that ref, as `removeDirectory` does. A byte fetch that is stopped removes its `tmp-fetch_` part recursively and
   commits the same transaction (`DataPartsExchange.cpp`, the `ABORTED` handler); without the discard that commit
   publishes the incomplete part. `SYSTEM STOP FETCHES` reaches this today; port 1 adds server shutdown. Test and
   fix exist: `593cfadae8d`, `4a52392a89b` on `fix/antalya-26.8/cas-fetch-abort-cleanup`. They go in before port 1.
   The fetch handler in shared code stays as it is (remove, then commit). With S3 staging the bodies of finished
   files are private staging objects: the commit deletes them, and the mount sweep takes what a failed delete
   leaves. The other callers of a recursive removal inside a transaction were read and lose no later write
   (rename over a directory, projection reclaim, text index scratch, the pre-fetch cleanup).
2. `CA/Backend/CasOwner.cpp`. In the commit of port 4: delete the compile-time probe for the blocker and its use.
   In the commit of port 9, the next one: `uploadStopCheck` calls `QueryCancellationBlocker::isActive` and returns
   an empty stop while the publisher holds the blocker. In the commit of port 7's first pick: remove the
   `static_assert` on `ThreadGroup::setQueryCancellationPredicates`.
3. No change to `Cas::OwnerScope`. To CAS a merge, a mutation, a fetch or a move whose group is cancelled is
   what a killed query already is on this base: the generic S3 client asks the group after a failed response,
   and CAS classifies that stop by its existing rules (`owed` suppresses the proactive checks and the
   interruption of pauses and still records a stop seen after a failed request; `shared` protects a batch that
   serves other callers; settlement, compensation, rollback and the recovery walk keep their own decisions).
   Those rules were built and tested for a killed `INSERT` in pull requests 2970 and 2974. A blocker held for the
   lifetime of these scopes was considered and rejected: it would hide the stop from that classification and turn
   a failed settling read into another resend. What this accepts, as for a killed query today:
   - a stopped task that leads a shared ref-log flush can fail that flush for the other callers in its batch
     (they get an unknown outcome and retry by their own rules);
   - if a request fails while a cut build is abandoned, the cleanup duty passes to the mount, and a pending duty
     can keep a shutdown from releasing the mount lease cleanly;
   - mount renewal, remount, snapshot publication and scheduled GC run on their own workers and are not reached
     by a task's stop.
4. Relink fallback (fork code in `DataPartsExchange.cpp`, a CAS commit after the fetch-and-move commit): relink
   preparation classifies `ABORTED` as "relink not possible", so a stopped fetch would start a byte fetch. After
   the relink cleanup and before the attempt is reset for the byte retry, the code calls the fetch group's
   throwing predicate; a stop propagates. The existing exit for an unresolved promotion stays.
5. Statements that say a merge's upload is not stopped: the comment of `uploadStopCheck` in `CasOwner.h`,
   `docs/en/antalya/cas/configuration.md` (write bandwidth limits), `docs/en/antalya/cas/operations/troubleshooting.md`
   (two places in "Stopping CAS work"), and the unit test `AMergeThreadGroupGetsAStopThatNeverThrows`.

What makes cutting a merge's upload safe is already in pull request 2974. A stop reaches a body stream at two
sites, and only where the body is streamed to a remote store:

- The bodies of a new ref, at the disk commit of the result part: the stop is opened around `precommitAndUpload`
  of that ref. Nothing names the ref yet, and the stop is never consulted after its promote. The manifest `PUT`
  carries no guard.
- The S3 staging sink, while the file is written: the stop is taken when a data file is opened and is "one more
  write failure" for its writer. This includes a data file written into a part that is already committed.

With local staging a write onto a committed part gets an empty stop. Work inside `OwnerScope::owed` or `shared`
gets an empty stop. A server-side copy has no streamed body: cancellation is checked before it and after it
fails, not during it. The abort of a cut multipart upload is best effort.

### Work under the blocker {#blocked-paths}

Two mechanisms keep a stop away from work that must finish:

- The publisher's thread: `uploadStopCheck` asks `isActive` and hands out an empty stop under the blocker.
- Pool threads: with port 9 a job inherits the blocker. This matters outside CAS too: a transactional table on an
  S3 disk with local metadata writes its version metadata through the S3 writer pool, and without port 9 that
  worker sees the cancelled group and no blocker, so its retries stop inside a `noexcept` finalizer.

The protected CAS paths open no new guarded stream in any case: transaction finalization writes inline version
metadata or a table-level mutation record and takes the repoint branch for a committed ref; part rollback updates
version metadata and removes refs; disk undo deletes blobs; S3 writer and copy cleanup drain their workers and
send abort requests. A worker that is already sending can still poll the stop while a destructor drains it; the
exception stays inside the drain. The predicate borrows the task's list entry and blockers: CAS fan-out and S3
writers are joined before the task ends, and that join is what keeps the borrow valid.

### A result part on a disk that is not CAS {#mixed-disks}

The reservation picks the result disk. Everything this design says about bodies holds for a CAS result disk. On
a storage policy that also has a plain S3 disk, the ports make a merge or mutation onto that disk cancellable
in more places than before (S3 reads, shutdown), and a cancelled one can leave objects behind: the removal of
the temporary part can return before the disk transaction is undone. Upstream fixed that later (`f76039cd11e`,
`ea9f08e4dee`); those commits conflict here and are not in the set. Decided by the owner on 2026-11-28: plain S3
disks are not a priority, this change fixes only what touches CAS. The pull request states the limit. It is the
state upstream itself was in between PR 113939 and PR 127813. CAS-582 lists it for the upstream submission.

## Fetches and moves {#fetch-move}

A background replication fetch and a background part move run on executor threads with no thread group, so
nothing below them can ask "was this stopped". Their existing checks sit on the read side (a fetch: each chunk
received and between files; a move: each copied buffer and before the swap). A write that blocks after the last
of those checks runs to its end: on a CAS disk with local staging that is the whole upload at commit; on any
object-storage disk it is a request that retries.

The change gives each operation what a merge has: a thread group of its own, the thread switched to it, and
cancellation predicates on the group. The CAS guard then stops their uploads with no CAS change.

### Two more ports, taken in part {#fetch-move-ports}

| # | Upstream | What is taken | What is left out |
|---|---|---|---|
| 10 | `703cb2a994d` | the `ThreadGroup` constructor flag and `ThreadGroup::createWithoutQueryContext` (`ThreadStatus.h`, `ThreadStatusExt.cpp`) | the `SystemLog.cpp` change and its test: they conflict and are not needed |
| 11 | `030903ff155` | the child constructor copies that flag; detach skips `finalizeQueryProfiler` for such a group and still runs `finalizePerformanceCounters` | upstream's hunk uses `boundToOSThread`, which this base lacks: the condition is written against the base's detach |

Both are `cherry-pick -x -n` with the listed hunks kept, and say so in the commit message. They go in after
port 8, before the commit below.

### The upstream-shaped commit {#fetch-move-commit}

One commit, after ports 10 and 11. It names no CAS type, file, setting or test, its tests run on a plain S3 disk,
and it touches only files that exist upstream, so that it can be sent upstream later (backlog CAS-582).

**Group.** `static ThreadGroupPtr ThreadGroup::createForBackgroundOperation(ContextPtr global_context,
ThreadGroupPtr parent)`. With no parent: `createWithoutQueryContext`. With a parent: the private one-argument
child constructor, as `createForMaterializedView` uses it. A child owns its parent and inherits its context,
niceness, memory tracker parent, log queues and cancellation predicates. Not `createForMergeMutate`: that would
charge fetches and moves to the merges-and-mutations memory tracker.

**Predicates.** One helper next to the two callers:
`void installCancellationPredicates(ThreadGroup & group, std::shared_ptr<std::atomic_bool> stopped,
std::vector<ActionBlocker> blockers, std::string what)`.

- It reads the group's inherited predicates (a fresh child has its parent's) and installs new ones before any
  thread attaches. The Boolean one: inherited, or `stopped`, or any blocker cancelled. The throwing one: calls
  the inherited throwing predicate first, then throws `ABORTED` with `what`.
- `stopped` is the one latch of both forms and of every copy: a predicate that sees a cancelled blocker sets it.
- The predicates own everything they read, by value: the latch pointer, the blocker copies (a copy shares the
  counter), the inherited callables, the message. They hold no reference to a list entry, a switcher or a task.
  The group keeps its parent alive. An inherited merge predicate still borrows the merge's entry: the merge task
  outlives a fetch nested in it, as today.

**Fetch** (`ReplicatedFetchList`, `Fetcher::fetchSelectedPart`).

- The entry's `is_cancelled` of port 1 becomes a `std::shared_ptr<std::atomic_bool>` made in the constructor,
  before the entry is published; every load and store of port 1 goes through it, including the late-insert path
  and the read callback. It is the fetch's latch.
- After the entry is registered (after the projection count is read, before the relink dispatch) and before the
  per-entry read callback is installed: make the group with `CurrentThread::getGroup` as parent, install
  predicates from the entry's flag and `fetcher.blocker`, and open a `ThreadGroupSwitcher` on it.
- The scope covers the writes of projections and of the part, the final EOF check, the disk commit and the load
  of the part. It also covers `to_detached`.
- Between the disk commit and the moment the built part owns its directory (`is_temp`), a stop that coincides
  with a failed request can leave a published `tmp-fetch_` part. That stretch (the format and version-metadata setup
  up to the point where cleanup is armed; the later load of columns, checksums and indexes stays cancellable) runs
  under a `QueryCancellationBlocker`: one scope, and the relink branch of this fork gets the same scope in a CAS
  commit. So the stop does not add to the leftovers. It is a cheap measure, not a guarantee: any other error there still
  leaves the directory. The next byte fetch of the part removes it before it starts;
  `clearOldTemporaryDirectories` removes it otherwise, except under `detached/`. No test is required for this window.
- The read callback of port 1 stays as it is (shutdown flag and the entry's latch); `SYSTEM STOP FETCHES` on the
  read side keeps its existing checks in the byte-copy path. The composed predicate is for what runs below the
  fetch on the write side.
- Before either recursive byte retry (relink's fallback, legacy zero-copy's fallback): replace the response's
  callback, end the switcher, release the entry and the directory lock; keep the selected disk, `to_detached`
  and both disabled capabilities. The retry registers a new entry and makes its own group: a stop is local to
  an attempt, and a thrown `ABORTED` ends the fetch as before.

**Move** (`MovesList`, `MergeTreeData::moveParts`, `MergeTreePartsMover::clonePart`, `swapClonedPart`).

- `MovesListElement` holds the group and its latch. `MovesList` gets `cancelAll`: one `ActionBlocker`
  cancelled for good, which every entry's predicate copies, so it also covers a move that registers late.
  `Context::shutdown` calls it next to the fetch cancellation of port 1, after the four `requestShutdown` calls
  and before the first join.
- One group per moved part, made in the `moveParts` loop, predicates from the latch, `moves_blocker` and the
  list-wide blocker.
- Both clone calls run under a switcher on that group. The existing `cancellation_hook` and the check before each
  of the two swap calls call the group's throwing predicate through a copy they own: after the switcher ended,
  `CurrentThread` no longer shows the group. The last check stays where it is: after the existing failpoint,
  before locking and renaming.
- When a clone fails, `DataPartStorageOnDiskBase` removes the destination directory while the cancelled group is
  still attached. That removal runs under a `QueryCancellationBlocker` (port 4), so that its requests keep
  their retries.
- Between the clone's disk commit and the moment the temporary part object owns the clone, a stop that
  coincides with a failed request can leave `moving/<part>` with no owner. That stretch (from the destination
  commit or the finished copy, before the storage is created, until the temporary flag and the removal policy are
  set; the copy, the part load and the swap failpoint stay outside) runs under a `QueryCancellationBlocker`: one
  scope. Also a cheap measure, not a guarantee: after any other error there, a
  later move of that part is refused (`DIRECTORY_ALREADY_EXISTS`) until the table is loaded again, which clears
  `moving/` when `allow_remove_stale_moving_parts` is on (the default); the source part stays active and readable. No test is required for this window. The veto before
  the swap stays after the failpoint and before the lock.

**Switcher.** `ThreadGroupSwitcher(group, getThreadName(), /*allow_existing_group*/ true)`. On a thread with no
group it attaches and detaches; on a thread with a group it restores that group and the name. Its constructor is
`noexcept` and only logs a failed attach: both sites check `CurrentThread::getGroup() == group` after it and
throw `CANNOT_SCHEDULE_TASK` otherwise (a recoverable failure: the operation fails before any transfer and is
retried by its usual rule). The stop reaches a pool worker only if that worker attached to the group; the generic
runners run a job even when their own switch failed, and such a job is not cut. That limit exists for merges
too.

Not in the commit:

- merges, mutations and exports keep their own code; the common list-entry base is not touched;
- `system.part_log` rows of `DownloadPart` and `MovePart` keep their caller-thread `ProfileEventsScope` and do
  not gain the worker threads' counters (a follow-up upstream change, model `6f270efd196`);
- a poll inside a plain S3 body that is being sent with no retry;
- rollback of objects that a stopped byte fetch already wrote to a plain S3 disk (CAS-582). The `ABORTED` handler removes
  the part's metadata and commits, which forgets those objects. This exists today for a stop on the read side;
  the commit adds the write side. Upstream has `undoTransaction` for it (`adf65afb314`), not on this base. A CAS
  disk is not affected (`#cas-changes` item 1). CAS-582 carries this as a condition of the upstream submission;
- the repeated Keeper wait of an explicit zero-copy move reads none of the new predicates and can hold a
  shutdown, and so can an HTTP refill that is already blocked. (The fetch nested in a zero-copy move becomes a
  child of the move's group and sees its stop at destination I/O.) A CAS disk has no zero-copy.

### Behavior {#fetch-move-behavior}

| Signal | Background fetch | Background move |
|---|---|---|
| `SYSTEM STOP FETCHES` / `SYSTEM STOP MOVES` | `ABORTED` at the existing checks of the byte copy and, new, at the next check on the write side: a retry of a request, the CAS body poll. (The source read callback sees only shutdown and a latch that is already set.) | `ABORTED` at the copy hook, the checks before the swap and, new, the same write-side checks |
| `DROP TABLE`, `DETACH TABLE` | the table's blockers are cancelled for good: same effect | same |
| Server shutdown, at the executor phase | the entry's flag (port 1) | `MovesList::cancelAll` |

- Run by a query: a synchronous `ALTER ... MOVE` and the workers of `FETCH PARTITION` are children of the query's
  group, so `KILL QUERY` reaches them as today, and now also at the copy and swap checks of a move. An
  asynchronous `ALTER ... MOVE` (`alter_move_to_space_execute_async`) returns at once and runs as a background
  move; a stop consumes it and it is not retried by itself.
- A fetch that a merge task falls back to after a checksum mismatch is a child of the merge's group and stops
  with it. A fallback at the prepare stage can run with no merge group; it then gets a root group like any
  background fetch.
- Selection: a held stop gates `GET_PART` and `ATTACH_PART` entries and policy moves; `START MOVES` wakes policy
  selection. A `REPLACE_RANGE` fetch can be scheduled again while fetches are stopped; the fetcher refuses it
  before any transfer. A failed `GET_PART` gets the queue's backoff. At shutdown the executors admit nothing.
- A cut fetch leaves no `tmp-fetch_` part on CAS; a cut at the disk commit unwinds the transaction before the
  ref's promote. A cut move undoes the clone before the swap; the source stays active. A stop after the clone
  was published leaves `moving/<part>` to the existing stale-moving-part rule.
- On CAS a stop reaches the body of a byte fetch or a move at the disk commit of the download or the clone
  (local staging) and when the destination writer opens (S3 staging). Both worker pools carry the group. A
  server-side copy, a relink and the final rename move no body. A stop that arrives between two bodies vetoes
  the next publication; an earlier error, if any, is the one reported.
- Side effects of having a group. Memory limits keep their ancestry: thread, operation, then the same parent as
  today (the total, the query, or the merge). The extra attach and detach reset per-thread counters, so a
  foreground `FETCH PARTITION` shows more rows in `system.query_thread_log` under the same query id. A root group
  adds allocations per operation. `system.replicated_fetches` and `system.moves` keep their columns. The executor,
  I/O settings and workload classification do not change.

### Tests of the commit, without CAS {#fetch-move-tests}

Integration, a plain S3 disk reached through its own endpoint of the S3 mock (`broken_s3.py` already fails
`PutObject` and `UploadPart` and can answer 503), so that only the destination's writes fail. Each case first
observes a failed write request of the target and a retry of it, keeps the fault on until the operation ended,
and sets the retry budget well beyond the deadline.

| Case | Red today because | Assertion |
|---|---|---|
| Fetch onto the S3 disk (S3 writer pool), `SYSTEM STOP FETCHES` | the retry budget runs out first | the row leaves `system.replicated_fetches` within 20 s; then fault off, `START FETCHES`: the fetch completes |
| Policy move local to S3 (copy pool), `SYSTEM STOP MOVES` | same | the row leaves `system.moves` within 20 s; the source part is active; then fault off, `START MOVES`: the move completes |
| The same move, a 503 also on the first request of the clone cleanup | the cleanup loses its retry | the destination directory is gone and the later move succeeds |
| SIGTERM while a move retries, no client | the moves executor is waited for | the process exits within 30 s with the orderly-shutdown lines |
| `KILL QUERY` on a synchronous `ALTER ... MOVE` that retries | control, green today | ends within 20 s |
| `KILL QUERY` on `FETCH PARTITION` with two parts both retrying | control, green today | both end |

Unit:

- `installCancellationPredicates`: the parent's predicate throws first; a blocker seen once latches after it is
  released; both forms agree; a predicate called after its list entry is destroyed is valid.
- An exception thrown under the switcher leaves the thread on its original `ThreadStatus` and group.

### Tests on CAS {#fetch-move-cas-tests}

`test_cas_replicated_relink` (a byte fetch between pools) and `test_cas_request_window` (a policy move from a
local disk to a CAS disk), local and S3 staging, with the body gate of `#tests`; the receiving pool of the fetch test and the destination
disk of the move test (two volumes, a move the test triggers) are reached through the proxy. Signals: `SYSTEM STOP FETCHES`,
`SYSTEM STOP MOVES`, one SIGTERM with the client closed.

- The gated body ends unfinished within 20 s; for SIGTERM the process exits within 30 s.
- The row of that part leaves `system.replicated_fetches` or `system.moves`.
- No `tmp-fetch_` ref and nothing under `moving/` stays (both listed explicitly); the source is intact.
- After `START`, or after the restart, the fetch completes; the policy move is selected again.
- Each case is run once on the series without the fetch-and-move commit to show it red.

## Contract {#contract}

What the change promises for merges and mutations, on the server that executes them (fetches and moves:
`#fetch-move-behavior`):

| Action while the result part's body is being sent | Result |
|---|---|
| `SYSTEM STOP MERGES` for the table, or for the server (the tables that exist and the caller may act on) | the upload stops; after `SYSTEM START MERGES` the parts are eligible for selection again, and a mutation that is still registered resumes. A replicated queue entry is postponed while the stop holds: its `num_tries` does not grow |
| `KILL MUTATION` | the upload stops; at the cut the interrupted part keeps its original data on this server. Parts the mutation already committed keep their changes (in an open SQL transaction they roll back with it). A replicated `MUTATE_PART` entry that survives is executed again with the commands that remain; it can instead fetch the part from a replica that finished the mutation, or settle against a covering part |
| `DROP TABLE`, `DETACH TABLE` | the upload stops and the statement returns |
| Server shutdown with no client connection holding it | the running merges and mutations are cancelled before the executors are waited for. Fetches and moves are cancelled at the same point. Other work can still hold the exit: a fetch blocked in a read that does not return, a zero-copy wait, an export |

"Stops" means at the next poll of a body that is still being streamed. Seconds is a measured time, not a bound: the
stop is noticed when the sender next asks its throttler, a bandwidth limit can add its wait, and bytes already handed to the kernel drain at
the link rate.

What it does not promise:

- **Other replicas.** `KILL MUTATION` and `SYSTEM STOP MERGES` cancel on the server where they run. Another
  replica that is already uploading the same mutation's result is not signalled.
- **`KILL QUERY` on a foreground `OPTIMIZE`**, and a shutdown while such an `OPTIMIZE` is still connected
  (`OPTIMIZE ... DRY RUN PARTS` runs inline in the query and is stopped with it). The merge runs under its own
  thread group and the query's kill does not reach it; the server waits
  `shutdown_wait_unfinished` for the connection. Measured: 399 to 442 s and 120 s. No upstream commit found that
  wires the kill into the merge.
- **`SYSTEM STOP MERGES ... ON VOLUME`** changes the selection policy and cancels nothing that runs.
- **A log row for every cut.** A cut with local staging can leave no failed row in `system.part_log`.

## What a cut leaves behind {#after-cut}

Where the cut lands depends on the staging backend:

- S3 staging: a body is cut while its file is written. The failure unwinds the production of the temporary result,
  before the result part's disk commit and before a replicated result is registered. (A text index scratch commit
  can already have happened.)
- Local staging, and the last bodies of S3 staging: a body is cut at the disk commit.
  - `MergeTree`: before the result replaces its sources. The sources stay active; the temporary result is removed.
  - Replicated: the result can already be registered as `PreActive`. The rollback marks it rolled back and
    outdated; its failed disk transaction stays with that part until cleanup removes it. The queue entry stays;
    a retry can wait for that cleanup.
- A commit of several refs: a sibling ref can already be durable when a later one is cut. Compensation removes the
  refs this commit created and that still match; a failed compensation is counted and can leave a live ref.
- The text index scratch has its own commit before the part's: a cut can follow a scratch promote without the
  replacement part becoming active.
- Object store: an aborted multipart upload, a staging object that the mount cleanup removes, a precommit whose
  cleanup duty passes to the mount, bodies that GC collects.

The existing rules decide all of these; the change adds no new state. The stand runs checked the live tables
(counts, checksums) but ran fsck only after dropping them; the tests of `#tests` run fsck on the live pool.

## Risks {#risks}

- **A merge that restarts in a loop.** `ABORTED` starts no backoff in the replicated queue. On a running server a
  held stop postpones the queue entry and the table selects nothing (measured in step 1: `num_tries` stayed 1
  through a stop). At shutdown port 1 stops the executors first (measured in step 2 with a stand-in for port 1: no
  restart between SIGTERM and the exit in eight cases). Port 3 is what keeps an
  OOM event from making this a loop.
- **The merge selector during a long shutdown wait** can still select and reserve parts for the system log tables
  and log a warning without starting an upload (about 320 lines per minute in step 1, 3 to 7 lines per shutdown in step 2).
- **Shared code.** The ports touch `ThreadStatus`, `ThreadPool`, the merge and mutate tasks, the merge executor,
  `Context` shutdown, the fetch read path, `TransactionLog`, `ReadBufferFromS3`, `WriteBufferFromS3` and
  `copyS3File`. Resolutions that are ours: the fetch callback next to the CAS relink path (port 1), the two
  transaction guards (port 4), the order of the two checks in `ReadBufferFromS3.cpp` and the S3 mock (port 8), one
  include (port 6).
- **A job queued under the blocker runs protected even if its caller has left the blocker**, and a worker loop
  submitted as one job would mask cancellation for all its inner work. No such loop was found on the traced paths
  (executor start and resize run outside blockers).
- **The blocker on a fiber.** Port 9 carries the blocker into pool jobs; the upstream change for fibers
  (`8ec56deef68`) is left out. No traced path runs on a fiber.
- **A plain S3 result disk** on a mixed policy: `#mixed-disks`.
- **A stop between two polls.** The predicate latches a cancellation once it sees one; a `STOP` and `START` that
  both land between two polls are missed, and the upload goes on.

## Approaches considered {#approaches}

| Approach | Why not |
|---|---|
| A rule of our own in CAS (stop a merge's upload on `IsServerShuttingDown` or on the merges blocker) | measured to loop at shutdown; duplicates what upstream solved; conflicts when the base moves |
| Wait for the move to a newer base | the same code arrives then, but shutdown keeps taking minutes until that move, and each forced exit costs a minute at the next start |
| Port only the predicate | upstream reverted it without the blocker; rollback and cleanup of a cancelled merge would be interrupted |
| A separate pull request | the upload guard of pull request 2974 ships a tripwire and docs that this change removes at once; one story, one pull request |
| For fetches and moves, a thread-scoped callback that the CAS guard reads | a second cancellation carrier next to the thread group, with its own ownership rules; reaches nothing outside CAS; upstream would not take it |
| For fetches and moves, stop on shutdown state only, from inside CAS | recognises the publisher by thread name; misses `SYSTEM STOP FETCHES` and `SYSTEM STOP MOVES` |

## Tests {#tests}

- The upstream tests that come with ports 1, 2, 3, 7 and 8 run in their normal lanes. None of them shows that a
  CAS body stopped: they cover shutdown ordering, task release, a log line, a vector index build (needs USearch,
  skips the fast test) and S3 reads.
- Unit, with the CAS fix: `CASTransactionRemove.FetchCleanupWithRemoveRecursiveLeavesNothing` and its control.
- Unit, `T/gtest_cas_upload_guard.cpp`. Renamed control: a merge thread group with no task predicate installed
  gives a stop that never throws (passes on the base). With port 9: under a `QueryCancellationBlocker` the stop is
  empty. With port 7's first pick: a group with a predicate installed through `setQueryCancellationPredicates`
  throws `ABORTED` through the guard.
- Integration, with the CAS fix, `tests/integration/test_cas_replicated_relink` (it already forces a byte fetch
  between pools): a part with a projection, `SYSTEM STOP FETCHES` after the projection's files are received and
  before the part's are; on local and S3 staging the receiver has no `tmp-fetch_` ref afterwards, and after
  `START FETCHES` the fetch completes.
- Port 8's check order: a new proxy mode in `s3_fault_proxy.py` answers a `GET` with headers and then breaks the
  body. A merge that is cancelled after those headers ends with `ABORTED`, and the replicated entry gets no
  failure backoff. The plan runs it once with the two checks in upstream's order to show it red.
- Integration, `tests/integration/test_cas_request_window/test.py`, on a new isolated fixture: Keeper and the two
  staging policies of `node_stop`, the object store reached through the proxy, one table per case and nothing
  else running. The existing gate cannot be reused: it needs a row in `system.processes`.
  - The body gate, shared by every case that cuts a body. The pace comes from the proxy, not from a server
    limit (a byte fetch passes empty write settings, so a server limit does not pace it): `s3_fault_proxy.py`
    gains a mode that reads the body of one selected `PutObject` or `UploadPart` at a fixed rate with a small
    receive buffer, and writes trace lines for that request: headers (method, key, upload id, part number,
    `Content-Length`), progress, and the end with the byte count and whether the peer closed early. The proxy
    forwards nothing of a short body.
  - The gate: the selected request (the first data body of the target written after the case started; nothing
    else writes) has received at least 1 MiB and `(Content-Length - received) / rate > 2 x deadline` with room
    to spare: at 128 KiB/s a 16 MiB part has about 120 s left at the gate. The data is one incompressible column
    larger than one part (over 32 MiB for the abort case); a mutation case rewrites it. For a merge or mutation
    the target task is also in `system.merges` with the expected result part name.
  - The guard polls before each refill of the send budget, with or without a bandwidth limit. How long the
    sender can sit in one blocking write against the paced proxy is not bounded by reasoning; the deadline is an
    empirical one. Two controls keep the test honest: each paced path runs once with no signal and the request
    must complete (a socket timeout cannot pass for a cut; the fixture's request timeouts are above the paced
    time), and each case is red on the series without the commit that enables it.
  - The oracle: the proxy reports that the peer closed the selected request early, within the deadline, and the
    task leaves its system table (`system.merges`, `system.replicated_fetches`, `system.moves`). For SIGTERM the
    oracle is the process exit. Data checks alone pass on the base.
  - Where the table survives: the expected active part names; no detached part; no ref in the table's namespace
    besides those parts (the table's directory, `detached/` and `moving/` listed separately); `SYSTEM CAS FSCK` of
    the disk with `dangling = 0`.

| Case | Engines and staging | Deadline | Then |
|---|---|---|---|
| `SYSTEM STOP MERGES` on the table, merge (seeded so that one merge is selectable) | `MergeTree` and replicated, local and S3 | the gated request ends unfinished in 20 s | no merge of the table starts while stopped; for replicated the same queue entry stays with unchanged `num_tries`; sources intact (count, checksum); after `START` the merge completes |
| `SYSTEM STOP MERGES`, then `START`, a mutation still registered | `MergeTree`, local | task ends in 20 s | after `START` the mutation completes |
| `KILL MUTATION`, one part, one command | `MergeTree` and replicated, local | the gated request ends unfinished in 20 s | the part has its original data; the replicated entry leaves the queue |
| `DROP TABLE SYNC`, run in a thread while the test polls the task | `MergeTree`, local and S3 | task ends in 20 s; the statement returns | the table is gone; fsck `dangling = 0` |
| `DETACH TABLE SYNC`, same way | replicated, local | task ends in 20 s; the statement returns | after `ATTACH` the data is intact; the merge completes |
| One SIGTERM, client closed first | background merge and background mutation, `MergeTree`, local and S3 | the process exits in 30 s, checked before the restart | the log has `Closed connections` and `Shut down storages`, no `Will shutdown forcefully`, no `<Fatal>`; after restart the task completes |
| Abort retry | a killed `INSERT` (gate: its row in `system.processes` and an open multipart id seen by the proxy); a stopped merge on S3 staging (gate above plus the id) | none | the proxy answers exactly one abort `DELETE` of that key and upload id with 503; the failed abort and the successful retry are both seen; `ListMultipartUploads` no longer has that key and id; sources intact |

- Not covered, and said so in the pull request: `SYSTEM STOP MERGES` for the whole server; `DROP` of a replicated
  table and `DETACH` of a `MergeTree` table; SIGTERM during a replicated task; a task that registers late at
  shutdown; recovery after an OOM event; a kill on a second replica; a transactional merge and the retry of a
  protected metadata write from a pool thread; the blocker of a queued pool job and the next job on that worker
  (upstream's own tests of port 9 cover the mechanism); a replicated retry held behind cleanup; a cut after the text index
  scratch was published; a TTL merge; a result part on a plain S3 disk (merges and mutations); a shutdown with an export running; a zero-copy move.
- The abort-retry merge case needs port 6: the plan runs it once on a build without port 6 to show that.
- Soak scenarios S54 to S56 live in the `master` workspace (`utils/ca-soak/`), not in this branch. S54 and S55 get
  a deadline for the task to end after the stop or the kill; S56 gets a deadline for an orderly exit.

## Measured {#measured}

Stand: two servers, RustFS, uploads shaped to 2 MB/s, parts sized for an upload of 200 s or more, local and S3
staging, `MergeTree` and `ReplicatedMergeTree`, one replica per table.

| Case | Build of PR 2974 | Step 1 | Step 2 |
|---|---|---|---|
| `SYSTEM STOP MERGES`, merge | upload to the end, 425 to 472 s | 2.3 to 2.9 s | 2.9 s |
| `KILL MUTATION` | not measured | 2.0 to 2.5 s | 2.3 s |
| `DROP TABLE SYNC` / `DETACH`, time for the statement to return | not measured | 6 to 9 s / 2 to 4 s | not repeated |
| Shutdown, background merge or mutation, no connection (6 cases in step 1, 8 in step 2) | not measured | 191 to 301 s | 4.4 to 6.7 s, exit code 0 |
| Shutdown, foreground `OPTIMIZE` connected | not measured | 120.5 s | 120.4 s |
| `KILL QUERY` on `OPTIMIZE` | not measured | 399 to 442 s | not repeated |
| Start after the shutdown | | 61 to 71 s after a forced exit | 1.1 to 2.0 s |
| fsck after all cases, tables dropped | | `dangling = 0` | `dangling = 0`, `unreachable = 0` |
| 1 h `combined` soak | PASS | PASS | PASS (its faults are kills and pauses, so it does not exercise the shutdown step) |

Step 1 = the six commits of draft 1 on `a0c2169f43f`: ports 4 to 8 of this draft without the two outer
transaction guards and without `8802b185fc2`, plus the dropped `c305ddd586a`, a local `isActive` accessor and the
tripwire removed. Step 2 = the same on `7e25d52e212` plus one line, `merge_list.cancelAll` before the merges executor wait, in place of
ports 1 to 3. The `STOP MERGES` and `KILL MUTATION` rows of step 2 are `MergeTree` with local staging.
Also on the step 1 build: unit gate 5486 passed; `test_cas_request_window` 28 passed; two stateless lanes with no
failure attributable to the ports and no comparison run on the base.

## Not established {#limits}

- The port set of this draft was never built. Ports 1, 2, 3 and 9, the second pick of port 7, the two outer guards
  of port 4 and the reordered check of port 8 were not in either stand build.
- The CAS fix was shown by a unit test on the metadata transaction; a real aborted byte fetch was not run.
- Nothing of `#fetch-move` was built or measured: it comes from reading the code. Its tests have not been run
  against their controls. The cost of a group per operation on small parts is not measured.
- The list-wide shutdown blocker of `MovesList` is new runtime state (nothing persistent). The plan starts by building the set, then repeats the stand cases.
- The conflict of port 1 with the CAS relink path was read, not resolved.
- Sanitizer builds and the full stateless lanes with the set.
- The behaviors listed under "Not covered" in `#tests`.

## As built {#as-built}

The implementation followed this design. Differences and facts learned on the way:

- **Relink veto** (`#cas-changes` item 4). After `SYSTEM STOP FETCHES`, and after a shutdown's lasting cancellation, the recursive byte fetch already throws before it sends a request. The veto matters for a stop the recursion would not see at once: one inherited from a parent group (a killed `FETCH PARTITION`, a fetch inside a merge task) or latched for the attempt.
- **Fetch cleanup.** The handler also runs for `QUERY_WAS_CANCELLED` (a fetch run by a killed query), under a `QueryCancellationBlocker`; a failure of the cleanup is logged and the cancellation propagates.
- **Port 10.** Upstream's `memory_tracker` initializer of the contextless root constructor (no peak-memory log line when the group dies) came from a later upstream change; it is included with port 11.
- **Exports.** A running export step is not cancelled at shutdown: a direct `EXPORT PART` keeps its manifest in memory and would not be resumed.
- **`thread_group` fields** in the fetch and move list entries were dropped: nothing read them; the call sites hold the group.
- **`getThrowingCancellationPredicate`** throws `LOGICAL_ERROR` for a group with no installed predicate.
- **Tests** (`#tests`, `#fetch-move-cas-tests`). The oracle is not "the body outlasts two deadlines": after the signal the test lifts the proxy's pace, and a cut sender shows fewer bytes than `Content-Length` while an uncut one completes (a correct cut was otherwise seen up to 60 s late, behind bytes queued in the kernel). Bodies are 8 MiB. Measured: the body is cut about 0.1 s after `STOP` or `KILL MUTATION`, 0.3 to 0.6 s after `DROP` or `DETACH`; SIGTERM exits in 1.4 to 2.6 s. The fetch and move body-cut cases live in `test_cas_request_window` (it has the proxy), with a local-disk source; only the relink test is in `test_cas_replicated_relink`. The default set that CI runs has one or two variants per signal; `CAS_CUT_FULL_MATRIX=1` runs all of them. The integration case for a failed attach was removed (a once-per-process failpoint cannot be reserved for the fetch); the unit test stays.
- **Listings.** On a CAS disk a temporary fetch or move entry is not listed before its commit, so the "nothing left" assertions show that no temporary part was published.
- **Left as upstream has it:** `MergeTreeBackgroundExecutor::drainPendingTasks` allocates inside a scope guard; the final `assertEOF` of a byte fetch sits outside the cleanup handler.
- **Size.** Ports: +508/-69 lines of product code. The fetch-and-move commit: +291/-47 (the estimate above was 65 to 115).

