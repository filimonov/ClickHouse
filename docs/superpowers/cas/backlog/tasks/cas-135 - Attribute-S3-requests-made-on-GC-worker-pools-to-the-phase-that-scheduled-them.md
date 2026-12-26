---
id: CAS-135
title: Attribute GC worker requests to their phases
status: Done
assignee: []
created_date: '2026-09-03'
updated_date: '2026-12-26 13:28'
labels:
  - 'user-impact:medium'
  - 'area:observability'
  - 'area:gc'
  - 'complexity:medium'
  - 'confidence:solid'
  - 'origin:review'
  - 'impact:operability'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'difficulty:high'
  - 'risk:medium'
  - 'estimate:2w'
  - '26.6:out-by-freeze'
milestone: m-7
dependencies:
  - CAS-29.2
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Gc/CasGcPhaseTimer.h
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Gc/CasGcReadAhead.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Gc/CasGcMetaWriter.cpp
  - 'https://github.com/Altinity/ClickHouse/pull/2483'
priority: medium
type: enhancement
ordinal: 177000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** GC phase reports miss storage requests made by worker threads.

**Example.** A LIST test reported 21 pages but zero `S3ListObjects` in the phase row.

**Goal.** Attribute worker requests to their scheduling phase and round.

**Details.**
- Correction: The current intent-based tree has no `meta_pool_wait` phase or `CasGcMetaWriter`. Attribute its remaining worker requests to the scheduling phase and round.

Historical evidence and implementation context:

`GcPhaseTimer` diffs the round thread's `ProfileEvents` snapshot
(`src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Gc/CasGcPhaseTimer.h:42-65`). Requests made by a read-ahead
worker or a `meta_pool` job land on that worker's counters. So the S3 verb counts on `fold_ref_intake` and `fold_reduce`
under-count by exactly the hinted requests, and `meta_pool_wait` has always had an empty `ProfileEvents` column (documented at `:22`).
Semantic phase metrics and `CASGCReadAheadHit`/`Miss`/`Wasted` are correct because they are counted at the take site.
The fix belongs at the worker boundary. Stage A3 replaces the per-`Gc` pools with round-scoped ones, so do it on that shape.

Provenance: BACKLOG/gc.md#gc-phase-rows-lose-worker-requests. Verified 2026-09-26 against d4be7f7045a and 0dbbd797792.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A gtest with `gc_read_concurrency > 1` sees the same `S3GetObject` count on `fold_ref_intake` as with concurrency 1
- [x] #2 Worker LIST, read-ahead, intent creation and deletion requests appear in the scheduling phase and round totals.
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->

## Implementation Notes

<!-- SECTION:NOTES:BEGIN -->
First recorded: 2026-09-03 (db5bb3485c8, by 'gc-phase-rows-lose-worker-requests')

More evidence (2026-09-30), and a third off-thread source the description does not name: LIST.
- `listUnder` lists through `S3IteratorAsync`, whose batches run on the list-objects pool. Integration test `test_cas_gc_list_pages` (branch `cas/gc-request-cuts`, 20,000 `_log` keys): the `defer_decision` row has `CASRefGlobalListPages` = 21 and `S3ListObjects` = 0, while `system.events` moved `DiskS3ListObjects` by 67 over the round. The `Finish` row (`ProfileEventsScope` on the round thread) is 0 as well.
- ca-soak S11 at `--scale ci` on the same branch: no `Phase` or `Finish` row carries `DiskS3ListObjects` or `DiskS3HeadObject`; the before/after measurement had to take them from `system.metric_log` windows, which include foreground traffic.
- Since https://github.com/Altinity/ClickHouse/pull/2351 the HEAD read-ahead and the parallel deletes run on the round's `io_pool`, so more of a round's requests are off the round thread than when this task was written.
The header comment of `GcPhaseRecord` (`Gc/CasGc.h`) promises that `ProfileEvents['S3ListObjects']` on a `Phase` row answers which phase burns the LIST budget; today it cannot.
Fix shape to consider: run the round under its own `ThreadGroup`, attach every pool job to it (`ThreadGroupSwitcher`; `threadPoolCallbackRunner` already carries the caller's group), and diff the group's counters instead of the thread's.

Site inventory at `cas/gc-request-cuts` @27436f2ae8c (antalya-26.6 + PR #2351), verified 2026-09-30. Paths under `src/Disks/DiskObjectStorage/`.
Requests that leave the round thread:
- LIST: `ObjectStorages/ObjectStorageIteratorAsync.cpp:19-20,97`. Every batch and its prefetch run on the iterator's own one-thread `list_objects_pool` through `threadPoolCallbackRunnerUnsafe`. Reached from `ObjectStorageBackend::listUnder` (`MetadataStorages/ContentAddressed/Backend/CasObjectStorageBackend.cpp`), so every listing phase is affected: `defer_decision`, `namespace_cleanup`, `ref_object_cleanup`, `orphan_sweep`.
- HEAD and manifest GET read-ahead: `Gc/CasGcReadAhead.cpp:51`, plain `pool.scheduleOrThrowOnError` on `io_pool` (users: `Gc/CasGc.cpp:1878`, `:4294`).
- Parallel blob redelete: `Gc/CasGc.cpp:519-534`, `ThreadPoolCallbackRunnerLocal` on `io_pool`.
- Orphan manifest sweep reads: `Gc/CasGc.cpp:3510` passes `io_pool` to `CasOrphanManifestSweep`.
- Meta writes: `Gc/CasGcMetaWriter.cpp:133`, plain `pool.scheduleOrThrowOnError` on `meta_pool`.
The gap is documented in the code as a known limit (`Gc/CasGcPhaseTimer.h:22`, `Gc/CasGc.cpp:1093`, `:2298`), while `GcPhaseRecord`'s comment in `Gc/CasGc.h` still promises per-phase `S3ListObjects`.
Facts for the fix:
- The scheduled round runs on a `ThreadFromGlobalPool` with no `ThreadGroup` (no `ThreadGroup` use under `Gc/`); `SYSTEM CAS GC RUN` runs on the query thread and has the query's group.
- `threadPoolCallbackRunner*` captures `getCurrentThreadGroup` and switches the worker to it (`Common/threadPoolCallbackRunner.h:33-37`), so the LIST pool and the redelete runner follow a group once the round has one. The two plain `scheduleOrThrowOnError` sites need an explicit `ThreadGroupSwitcher`.
- Attaching workers to a group moves their events to the group's counters, not to the round thread's. The phase timer and the `Finish` row must then diff the group's counters; `CurrentThread::getProfileEvents` and a thread-level `ProfileEventsScope` stay blind to workers.
- Concurrent rounds of different disks need separate groups, or one round's row takes another's requests.
What stays correct today: counters incremented on the round thread (all `CAS*` take-site counters, synchronous GET/PUT) and the semantic `metrics` map.

Blocks CAS-289.3 (CAS Grafana dashboard v2): see docs/superpowers/specs/2026-09-30-cas-grafana-dashboards-design.md §8.

2026-10-08: a third case since PR #2483: the namespace janitor's batch deletes run on the GC I/O pool (`Gc::removeWriteOnceOnIoPool`), so the `namespace_cleanup` row's `ProfileEvents` miss them too; the row carries a `delete_requests` phase metric as the workaround and `cas_gc_log.md` says so. Raised again by the distributed-systems audit of PR #2483 (item 3.1, https://github.com/Altinity/ClickHouse/pull/2483#issuecomment-6061665123).

Owner decision 2026-12-23: a worker request counts in the phase where it runs, as the comment of `GcPhaseTimer` says; round totals include it. This settles criterion 2. Left: the test of criterion 1.

2026-12-23: code is on the local branch `fix/antalya-26.8/cas-backlog-tails` (`2503a1cc5d85`). The gtest compares the request counts of `gc_read_concurrency` 1 and above 1. Set Done after merge.

2026-12-26: the code is in `antalya-26.8` since 2026-12-24: PR 3188 (https://github.com/Altinity/ClickHouse/pull/3188), merge commit `a92b39a03c1f`.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 Gc/: grep ThreadGroup finds nothing; Gc/CasGcPhaseTimer.h:15-24 still documents that the delta is a thread snapshot diff that does not cover work handed to other threads. Changes: impact:operability. Links: blocks CAS-289.3 (task note). Pointers stale: CasGcPhaseTimer.h:42-65 and :22 comments moved; other pinned line numbers in the 2026-09-30 inventory (cas/gc-request-cuts @27436f2ae8c) not rechecked.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: worker accounting is still missing, but the intent line removed the meta writer and its required wait phase.
Size: M (unchanged). Estimate: 4–6 working days.
Assessment: size M, estimate 4–6 working days (bucket 2w), complexity high, risk low -> medium, certainty high.
Recommendation: rewrite the task: Replace the obsolete wait-phase criterion on the intent line with scheduling-phase and round totals for async LIST, read-ahead, intent creates and deletes.
Finding: Both phase and Finish miss worker verbs. The intent line removed meta_pool_wait, and read-ahead can outlive its phase timer.
Remaining work: Establish isolated per-round accounting at `runRoundLogged` and associate worker deltas with their scheduling phase. Pick submission-time phase ownership plus round aggregation. A shared round-group snapshot alone can charge a late worker to its completion phase: the fold emits intake and reduce before its shared read-ahead object drains (`Gc/CasGc.cpp:2057,3496,4084`, `Gc/CasGcReadAhead.cpp:22–41`).
Links: CAS-29.2's I/O-pool prerequisite is present. Unblocks CAS-289.3 phase and round costs; coordinate phase-lifetime changes with CAS-134. CAS-336's marker classification is obsolete on the intent line, and its worker-attribution remainder belongs here.
Owner questions: 1. Should the work also port to the marker-based release lines with `meta_pool_wait` job attribution, or ship only on the intent line?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-135
---

author: freeze-26.6-20261122
created: 2026-11-22 10:08
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences).
Workaround: No defect that users hit.
Consequences: GC request accounting misses worker-pool requests (observability).
Exposure: Operators.
Fix: 4-6 working days.
Effect on this task: No port to marker-era lines; the task continues for the intent line.
---
<!-- COMMENTS:END -->
