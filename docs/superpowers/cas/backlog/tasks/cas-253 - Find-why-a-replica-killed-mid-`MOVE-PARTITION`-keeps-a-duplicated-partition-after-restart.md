---
id: CAS-253
title: Investigate duplicate rows after a replica dies during partition move
status: Done
assignee: []
created_date: '2026-08-04'
updated_date: '2026-12-23 00:24'
labels:
  - 'user-impact:medium'
  - 'area:replication'
  - 'complexity:medium'
  - 'risk:medium'
  - 'confidence:plausible'
  - 'needs:repro'
  - 'origin:soak'
  - 'impact:wrong-result'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'estimate:2-3d'
milestone: m-8
dependencies: []
references:
  - src/Storages/MergeTree/MergeTreePartsMover.cpp
  - utils/ca-soak/scenarios/cards/s36_s37_disk_move.py
priority: low
type: bug
ordinal: 318000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A replica once restarted with duplicate rows after a partition move was interrupted. Later merges retained the duplicates.

**Example.** After S37 killed the replica, `count() = 200` and `uniqExact(id) = 100`.

**Goal.** Reproduce the issue and establish whether CAS or general replication causes it.

**Details.**
- The S37 chaos leg once hard-killed a replica during `ALTER TABLE ... MOVE PARTITION ID 'all' TO VOLUME 'cas'` and after the restart the partition was duplicated: `count() = 200`, `uniqExact(id) = 100`. A later merge consolidates the parts but keeps both copies of every row, so it does not heal. Single-part `MOVE PART` (S36) stays green; only multi-part `MOVE PARTITION` duplicates. The same duplication was seen before MOVE-to-CA worked, through another failure mode, so it is likely a generic crash-atomicity or replication-replay bug. S37's kill is best-effort timing (`utils/ca-soak/scenarios/cards/s36_s37_disk_move.py:743-771`), and later S37 rows pass (`RUN_HISTORY.md:648`, `:699`): the defect is intermittent, not fixed.
- Provenance: BACKLOG/replication.md#killed-mid-move-partition; verified 2026-09-26 against 8b87aa15d21 (cas-gc-rebuild).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A deterministic repro exists, for example a failpoint between the per-part moves of one `MOVE PARTITION`
- [ ] #2 The same repro is run on a non-CA two-disk policy, and the report says whether the bug is generic or CA-specific
- [ ] #3 A fix or an upstream issue exists, and the repro shows `count() = uniqExact(id)` after the kill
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
First recorded: 2026-08-04 (0f266066bef, by 'killed-mid-move-partition')

2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): open. Evidence: No `test_cas_move_partition_restart` or failpoint repro in `tests/integration`. Study: S37 inserted both copies of each id, so the original symptom may be an oracle artifact. Left: Deterministic repro with local control; then close or fix. Priority high -> low: what is left is a measurement, a stand run, a test or diagnostics.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: task text; AC1 deterministic repro not recorded in the task. Changes: impact:wrong-result. Would settle it: a deterministic repro (failpoint between per-part moves) and a non-CA two-disk comparison.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: the archived S37 workload intentionally inserted both copies of each ID and the old row-count oracle expected only one insert.
Size: M (unchanged). Estimate: 2–3 days for qualification.
Assessment: size M, estimate 2–3 days (bucket 2-3d), complexity medium, risk medium, certainty high.
Recommendation: rewrite the task: Replace the reported duplication bug with a deterministic multi-part restart qualification on CAS and a local two-disk control.
Finding: S37 inserted 100 IDs twice. Its old oracle expected one insert, so 200 rows and 100 IDs did not demonstrate replay.
Remaining work: Rewrite the acceptance criteria around a fresh table with two or more disjoint ID ranges and verified source placement. Use a proposed `test_cas_move_partition_restart` integration test with paired local/local and local/CAS policies. Disable TTL and merge activity for the isolated control, seed identical parts on both replicas, move on one, and supervise the exact cut with a bounded failpoint handshake tied to that query.
Links: CAS-116 shares the physical move path and row/placement checks; its large-scale migration run is independent. No mandatory prerequisite. A separate regression commit is feasible once the cut is pinned.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-253
---
<!-- COMMENTS:END -->

## Final Summary

<!-- SECTION:FINAL_SUMMARY:BEGIN -->
2026-12-23, checked at 65159a3eefb0. Not a defect: S37 inserted the same 100 ids twice, so 200 rows over 100 ids was correct, and the checksum did not change across the kill. A kill between the part moves of one `MOVE PARTITION` has not been tested at a forced point.
<!-- SECTION:FINAL_SUMMARY:END -->
