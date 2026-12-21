---
id: CAS-286
title: Measure part removal batches and choose a CAS parallel threshold
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-12-21 18:34'
labels:
  - 'user-impact:high'
  - 'area:write-path'
  - 'risk:low'
  - 'touches:settings'
  - 'touches:upstream-code'
  - 'confidence:plausible'
  - 'needs:measurement'
  - 'origin:otel-demo-audit'
  - 'origin:canary'
  - 'theme:parity'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'estimate:2-3d'
milestone: m-2
dependencies: []
references:
  - src/Storages/MergeTree/MergeTreeData.cpp
  - src/Storages/MergeTree/MergeTreeSettings.cpp
  - src/Disks/IDisk.h
documentation:
  - docs/superpowers/reports/2026-09-25-otel-demo-cas-s3-budget-audit.md#f18
  - docs/superpowers/reports/2026-09-25-otel-demo-cas-s3-budget-audit.md#f2
priority: low
type: enhancement
ordinal: 358000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Small part-removal batches run serially and may wait repeatedly for the ref ledger.

**Example.** The remote-disk threshold is 16 parts, so a smaller batch uses the serial path.

**Goal.** Measure real batch sizes and choose a threshold supported by the results.

**Details.**
- Current code removes an individual CAS part directly, without the earlier repoint (`DataPartStorageOnDiskBase.cpp:1051-1057`).
- The two-trip account below is historical.
- Batch distribution and remaining drop cost still need measurement.
- A part removal on a CAS disk costs two serial ref-lane trips (repoint, drop).
- On the canary ~100 `Real` samples per profile sat in `dropRef` waiting on the lane (audit F18), with 196k removals per day (audit section 1).
- The threshold that sends removals to the parallel path is already lower for remote disks: `concurrent_part_removal_threshold_for_remote_disk` defaults to 16 (`src/Storages/MergeTree/MergeTreeSettings.cpp:1771`, commit `706946343ae`, in antalya-26.6), chosen at `MergeTreeData.cpp:3759-3761`, and a CAS disk counts as remote (`DiskObjectStorage.h:149`).
- Batches below 16 still run serially.
- Parallel removals let the lane combine several mutations into one flush instead of one flush per part.
- CAS-83 removes the repoint and calls a threshold of 1 an unapplied stopgap.
- This task covers the drop trip that remains after CAS-83.
- Unknown: the batch-size distribution of removals on a CAS node.
- Provenance: umbrella-roadmap.md section 2 bullet 'Parallel part removals'; filed 2026-09-26 (user decision).
- Related: CAS-83.
- Verified 2026-09-26 against c16a2589f56 (cas-gc-rebuild) and 8d62c314ec1 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The distribution of `parts_to_remove.size()` per removal call on a CAS node is measured on a soak or the stand
- [ ] #2 CAS disks use a threshold chosen from that measurement, by a CAS-aware default or a documented recommendation
- [ ] #3 Ref-lane mutations per flush during removal bursts rise and removal wall time falls, measured before and after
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
First recorded: 2026-09-26 (filed during the Backlog.md migration; no earlier trace in docs/superpowers history)

Identifier trace: the earliest docs mention of `MergeTreeData` is 2026-06-02 (c0a7046a3a7); the finding itself has no record before this migration, so the creation date stays 2026-09-26.

2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): open. Evidence: `src/Storages/MergeTree/MergeTreeSettings.cpp:1876` `concurrent_part_removal_threshold_for_remote_disk` still 16; no CAS-aware default (`git grep` in `docs/en/antalya` has no mention); no distribution of `parts_to_remove.size()` recorded. Left: All three AC: measurement, threshold decision, before/after. Priority high -> low: what is left is a measurement, a stand run, a test or diagnostics.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: concurrent_part_removal_threshold_for_remote_disk still defaults to 16 (MergeTreeSettings.cpp:1876) and is used at MergeTreeData.cpp:4434; no batch-size measurement is recorded. Changes: none. Links: related CAS-83. Pointers stale: MergeTreeSettings.cpp:1771 now :1876; MergeTreeData.cpp:3759-3761 now ~:4434. Would settle it: the parts_to_remove.size() distribution on a CAS node (AC1); also whether 26.8's Move rename (see CAS-83) changes the per-removal trips this task assumes.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 7–14 h for tuning study.
Assessment: size S -> M, estimate 7–14 h (bucket 2-3d), complexity medium, risk low, certainty high.
Recommendation: schedule: Measure cleanup batch sizes and try a table-level override on the shipped single-drop path before changing any default.
Finding: Ordinary cleanup already enqueues one drop. A batch of 16 is serial. The current distribution and threshold benefit are unmeasured.
Remaining work: Start with the existing serial/concurrent debug lines at the selector and scope them by table and disk on a current CAS soak. If mixed placement or timing cannot be recovered from logs, add a lightweight record at the selector for total and CAS part counts, operation class, path and elapsed time. Report both per-call and per-part-weighted histograms for ordinary cleanup, partition operations and whole-table DROP.
Links: CAS-83's one-drop improvement is already in the studied code. Its historical data should not set this threshold. CAS-321.6 could remove the entire per-part loop for table DROP and would leave the ordinary cleanup question here.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-286
---
<!-- COMMENTS:END -->
