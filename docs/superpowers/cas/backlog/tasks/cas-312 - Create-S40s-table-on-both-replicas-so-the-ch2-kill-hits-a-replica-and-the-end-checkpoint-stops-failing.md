---
id: CAS-312
title: Test the replica kill and report failed checkpoints
status: Done
assignee: []
created_date: '2026-09-26 14:44'
updated_date: '2026-12-23 04:26'
labels:
  - 'user-impact:none'
  - 'area:soak'
  - 'area:testing'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:soak'
  - 'impact:operability'
  - quick-win
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'estimate:1d'
milestone: m-8
dependencies: []
references:
  - utils/ca-soak/scenarios/cards/s40_insert_dedup_outage.py
  - utils/ca-soak/scenarios/framework/checkpoint.py
  - utils/ca-soak/scenarios/cards/s39_lease_fault_tolerance.py
priority: medium
type: bug
ordinal: 391000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** S40 kills a server that does not host the test table. Its end checkpoint can fail while the report says `pass`.

**Why.** S40 kills ch2 after creating the table only on ch1. The checkpoint reports `UNKNOWN_TABLE`.

**Goal.** Create both replicas and make checkpoint failures affect the verdict.

**Details.**
- S40 is the regression gate for the 2026-07-17 acked-then-lost INSERT (phantom dedup znode under an S3 outage plus a replica kill).
- It creates its `ReplicatedMergeTree` only on ch1 (`utils/ca-soak/scenarios/cards/s40_insert_dedup_outage.py:57`), then kills and restarts ch2, which holds no replica of the table. The shared end checkpoint quiesces every node, so every S40 run records
- `quiescence failed` (connection refused in 2026-07; `Table default.s40_dedup_outage does not exist` on ch2 on 2026-08-31 and 2026-09-01)
- and skips the quiesced part of the end checkpoint, while the row still reads `pass`.
- S39 had the same defect and was fixed by creating the table on every node (`8e39ea2fba4`).

- Root cause of the silent pass: `utils/ca-soak/scenarios/checkpoint.py:37` sets `result.add_inconclusive = True`, but `report.py` `finalize` looks only at `verdicts`, so the flag is never read.

- Provenance: utils/ca-soak/scenarios/BACKLOG.md#S40-20260717T090957-1, #S40-20260718T003637-1, #S40-20260719T000359-1; verified 2026-09-26 against 66087be0ffb (cas-gc-rebuild). The quiescence exception path is `framework/checkpoint.py:35-38`.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [x] #1 S40 creates its table on every node and waits for both replicas before the fault window, or its docstring states why one replica is intended and the end checkpoint is scoped to ch1
- [x] #2 An S40 run on HEAD records no `quiescence failed` anomaly and its row in `RUN_HISTORY.md` has an empty note
- [x] #3 A failed quiescence step downgrades the scenario verdict: `checkpoint.py` sets `result.add_inconclusive = True` but `report.py` `finalize()` never reads it, so the run must end as inconclusive (or fail) instead of `pass` when quiescence fails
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
Merged from u19d-soak (S40 end-checkpoint quiescence fails on ch2 (resolve to the CAS id u19c's `s40-card-replica-shape` gets at import)): Three more S40 records with the same cause: 2026-08-31 01:41 (dev), 2026-08-31 23:10 (ci), 2026-09-01 06:18 (dev). Each is status pass with `quiescence failed: ... Table default.s40_dedup_outage does not exist (UNKNOWN_TABLE)` on localhost:8124 (`RUN_HISTORY.md:577,651,702`).
The framework-level fix in u19d `quiesce-only-hosted-replicated-tables` would cure S40, S43 and S46 together. If it lands first, reassess the overlap. The replica topology and failed-verdict criteria still need their own verification.
Source: utils/ca-soak/scenarios/BACKLOG.md:3311, :3437, :3481.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: utils/ca-soak/scenarios/cards/s40_insert_dedup_outage.py:58 creates the table on node1 only; RUN_HISTORY.md:677 (2026-11-19, b92bd24789c9) still records status pass with 'quiescence failed ... s40_dedup_outage does not exist (UNKNOWN_TABLE)' on localhost:8124; framework/checkpoint.py:37 still sets result.add_inconclusive and grep finds no reader of it.. Changes: impact:operability; label quick-win. Links: Overlaps CAS-316 (framework-level fix of the same quiescence failure for S40, S43, S46); AC#3 here (add_inconclusive never read) is not covered by CAS-316.. Pointers stale: s40 card :57 is now :58..
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 5–8 h.
Assessment: size S, estimate 5–8 h (bucket 1d), complexity medium, risk low, certainty high.
Recommendation: stabilization PR: Restore the two-replica topology and make a failed required quiescence step produce a failing verdict.
Finding: ch2 has no S40 replica. Quiescence records only an anomaly and unused flag, so a failed checkpoint can pass.
Remaining work: AC1: create the same DDL on every configured node and verify the intended kill target participates before starting writers or faults. Require distinct active writable replicas sharing the expected Keeper path, with bounded readiness checks. After the outage, check readiness and sync on both nodes before checking the acked-ID set on each. Keep the byte-identical retry, outage, acknowledgement and fault-execution gates.
Links: CAS-316 overlaps end-checkpoint table discovery and can follow the common verdict change. It cannot alone satisfy the two-replica fault or verdict criteria. S39 and `tools/dl_probe.py` supply the setup pattern. No prerequisite.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-312
---
<!-- COMMENTS:END -->

## Final Summary

<!-- SECTION:FINAL_SUMMARY:BEGIN -->
2026-12-23, `utils/ca-soak` in the `cas-gc-rebuild` worktree, not committed yet. S40 creates the table on both nodes. The run 20261223T035647 passed and its `RUN_HISTORY.md` row has an empty note. A failed quiescence makes the verdict inconclusive at best, by unit test.
<!-- SECTION:FINAL_SUMMARY:END -->
