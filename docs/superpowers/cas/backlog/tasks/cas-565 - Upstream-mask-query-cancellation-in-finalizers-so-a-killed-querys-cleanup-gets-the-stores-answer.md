---
id: CAS-565
title: Finish masking cancellation during cleanup
status: To Do
assignee: []
created_date: '2026-11-27 00:36'
updated_date: '2026-12-22 12:13'
labels:
  - 'user-impact:low'
  - 'area:upstream'
  - 'touches:upstream-code'
  - 'origin:review'
  - 'confidence:solid'
  - 'complexity:medium'
  - 'risk:medium'
  - 'needs:spec'
dependencies: []
references:
  - 'https://github.com/Altinity/ClickHouse/pull/2970'
  - /home/mfilimonov/workspace/ClickHouse/cas-pr1/tmp/final-review5/CONTEXT.md
priority: medium
type: upstream
ordinal: 670000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Cancellation can hide an object-store response during cleanup.

**Example.** A killed query can turn an expected `404` or `412` into a cancellation exception.

**Goal.** Cover any remaining finalizers and verify cleanup on a plain S3 disk.

**Details.**
- The mask and propagation now exist in `ThreadStatus.h:339` and `ThreadPool.cpp:550,1118`. `MergeTreeTransaction` finalizers hold it at `MergeTreeTransaction.cpp:343,401`.
  The historical unqualified claim below predates PR #2974; the remaining finalizer coverage needs verification.

- Historical report: The S3 client replaces any failed answer with the killed query's exception (`src/IO/S3/Client.cpp`), on every S3 disk. Finalizers that run on a killed query's thread inherit that: `MergeTreeTransaction::afterCommit` and `rollback` (both `noexcept`), and `~TemporaryTableHolder`.
  An expected `404` or `412` in their cleanup becomes `QUERY_WAS_CANCELLED` or `TIMEOUT_EXCEEDED`, so the cleanup takes its failure path. Work they hand to a pool through `threadPoolCallbackRunner` inherits the query's thread group and the same substitution.

- Historical report: Consequence: cleanup that should succeed fails or logs an error after a kill. PR 2970 keeps CAS at parity with a plain S3 disk here and leaves this out on purpose, because it needs shared code.

- Historical report: Exists before PR 2970, on any S3 disk.

- Historical report: Fix direction: a scoped "cancellation is masked" state on the thread that the S3 client and `CurrentThread::checkIfNotCancelled` honour, installed by these finalizers and carried into `threadPoolCallbackRunner` tasks.
  Upstream first.

- Historical report: Listed as a known, accepted item in `/home/mfilimonov/workspace/ClickHouse/cas-pr1/tmp/final-review5/CONTEXT.md`. Related: CAS-177 (a CAS write failure inside the same `noexcept` callbacks).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A killed query's `MergeTreeTransaction::rollback` and `~TemporaryTableHolder` see the store's own `404`/`412`, not the query's exception, on a plain S3 disk (test without CAS)
- [ ] #2 A task submitted through `threadPoolCallbackRunner` from a masked scope is masked too
- [ ] #3 Outside the mask the S3 client behaves as today
<!-- AC:END -->

## Implementation Notes

<!-- SECTION:NOTES:BEGIN -->
2026-11-27: upstream master now has the mask this task asks for: ThreadStatus::QueryCancellationBlocker (while alive, isQueryCanceled is false and throwIfQueryCanceled does nothing in the thread; ThreadPool carries it into scheduled jobs). https://github.com/ClickHouse/ClickHouse/pull/130818 (merged 2026-11-12) holds it in WriteBufferFromS3::abortMultipartUpload, the multipart abort of copyS3File, DiskObjectStorageTransaction::undo and IMergeTreeDataPart::removeIfNeeded, as MergeTreeData::Transaction::rollback already does. Related upstream: 128185 (stop the other S3 reads of a failed merge or mutation), 127813. None of this is in antalya-26.8 (grep QueryCancellationBlocker: 0). The task becomes a backport plus the CAS finalizers that should hold the blocker.

2026-11-29: partly done by https://github.com/Altinity/ClickHouse/pull/2974 (head b5edc12cfc0, 2026-11-29): QueryCancellationBlocker is in the tree (upstream 66ab027fa0e), carried into pool jobs (c3d80332e98), held around multipart abort, disk undo, part removal and part rollback (16d34d5a333, 85c0301d2b5), and around transaction finalization. Remaining scope to re-check: CAS finalizers that are not under one of those scopes.

2026-12-22: linked to the umbrella task CAS-654 (CAS disk transaction interface, hard to break across release lines).
<!-- SECTION:NOTES:END -->
