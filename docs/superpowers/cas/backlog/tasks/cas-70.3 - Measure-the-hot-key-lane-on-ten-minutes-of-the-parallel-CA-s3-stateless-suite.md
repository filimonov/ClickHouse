---
id: CAS-70.3
title: "Measure hot-key lane performance on the parallel S3 workload"
status: To Do
assignee: []
created_date: '2026-09-04'
updated_date: '2026-11-22 00:58'
labels:
  - 'user-impact:none'
  - 'area:ref-ledger'
  - 'risk:low'
  - 'confidence:solid'
  - 'needs:measurement'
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
dependencies:
  - CAS-70.2
references:
  - docs/superpowers/cas/2026-09-04-ref-catalog-starvation-rca.md
documentation:
  - docs/superpowers/plans/2026-09-04-cas-hot-key-lane-phase-a.md#task-7
parent_task_id: CAS-70
priority: medium
type: research
ordinal: 87000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** The team lacks a matched measurement of the lane and cannot judge whether combining writes helps.

**Why.** Before the lane, `DROP TABLE` had a p90 of 11.9 s across 1,436 samples.

**Goal.** Measure the same workload and record a decision on combining.

**Details.**
- Task 7 of the phase A plan is open: no after-measurement exists, and it is the gate for phase B (`hot-key-phase-b`).
- Before-numbers (2026-09-04, ~10 jobs, pre-lane): `DROP TABLE` n=1436 p50 2.4 s p90 11.9 s max 34.7 s; `CREATE TABLE` p50 184 ms p90 391 ms; `INSERT` p50 253 ms p90 541 ms. `trace_log` Real: 44% of query-thread wait in `InterpreterDropQuery::executeToTable`; the server was not CPU-bound (~280 CPU vs 630k Real samples).
- Run the RCA's workload on the merged tree and record `DROP`/`CREATE` percentiles, `PreconditionFailed` on `ref_catalog`, the `CASHotKey*`, `CASRequestConflictPause` and new catalog-pause deltas, and S3 operations per dropped table.
- Phase B combining pays only if `CASHotKeyQueueWaitMicroseconds` per submission, not the write, dominates at p90.
- Provenance: BACKLOG/performance.md#hot-key-lane-phase-a-followups (Task 7) and #stateless-lane-wall-time-is-drop-table (measurement and target 1).
- Verified 2026-09-26 against 59494ebf366 and 0dbbd797792.
- The November comparison used the lane on both sides. Current aggregate counters cannot produce the requested per-submission p90 split. See `docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md`.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A dated report records before/after `DROP TABLE` and `CREATE TABLE` percentiles and `ref_catalog` `PreconditionFailed` counts on the same lane and job count
- [ ] #2 The report states the p90 queue-wait versus write-time split per submission and the resulting go/no-go for combining
- [ ] #3 The report names S3 operations and catalog conflicts per dropped table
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
First recorded: 2026-09-04 (c1b1e01a5e1, by 'stateless-lane-wall-time-is-drop-table')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: grep of reports/ and cas/ for CASHotKeyQueueWait finds only the yardstick/audit/PR2 bundle reports and weekly profile TSV, no before/after DROP/CREATE percentile report for the hot-key lane; CAS-70.2 (its dependency) is still To Do. Changes: none. Would settle it: a dated report with the stateless-lane DROP TABLE / CREATE TABLE percentiles after the lane (not found by name; the 2026-11-11 bundle-measurements report was not opened).
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 1.5–2.5 days.
Assessment: size S -> M, estimate 1.5–2.5 days (bucket 2-3d), complexity medium, risk low, certainty high.
Recommendation: schedule: Collect a matched pre-lane and current stateless run with submission-level timing before deciding whether to combine writes.
Finding: The November A/B already had the lane on both sides. Current counters cannot produce the required per-submission p90 split.
Remaining work: Land CAS-70.2. Capture paired times for each exact catalog submission: enqueue to hold, full hold, and conditional write/settlement separately. Count departures and their waits separately, and report paired shares for slow submissions as well as the two p90s. Validate the collector against a parked holder and a cache verdict reread in `gtest_cas_hot_keys.cpp` if product instrumentation is added.
Links: Depends on CAS-70.2, child of CAS-70, gates the combining portion of CAS-71. CAS-70.1's archived sanitizer evidence can be cited separately.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-70.3
---
<!-- COMMENTS:END -->
