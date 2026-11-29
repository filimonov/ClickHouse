---
id: CAS-215
title: Budget soak convergence using measured scan and GC times
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-11-22 00:58'
labels:
  - 'user-impact:none'
  - 'area:soak'
  - 'confidence:solid'
  - 'origin:soak'
  - 'impact:operability'
  - quick-win
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:2-3d'
milestone: m-8
dependencies: []
references:
  - utils/ca-soak/soak/checker.py
  - utils/ca-soak/soak/run.py
  - utils/ca-soak/tests/test_checker_logic.py
priority: medium
type: bug
ordinal: 273000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A soak can time out while garbage collection is still converging.

**Example.** An AWS run hit its 300-second bound even though the pool converged 38 minutes later.

**Goal.** Size the convergence wait from measured scan and drain times, and report scan outcomes accurately.

**Details.**
- Real AWS, 8-minute no-chaos smoke `ca_live_20260904_aws_r1`: the checkpoint failed at its 300 s bound while the pool converged on its own 38 minutes later (`unreachable=0 dangling=0`; 4305 condemned = graduated = redeleted).
- Two defects besides the round-rate bound of CAS-93: 1. `poll_unreachable_to_stable` needs `stable=3` samples (`utils/ca-soak/soak/checker.py:279`) and each is a full fsck (~325 s at 4-5k objects), so it cannot fit 300 s at all; 2. `initial` is read once before the first condemning round (`:581-588`), so the backlog-scaled bound collapses to its floor while the backlog is still rising.
- Also the run JSON says `fsck_status: "skipped"` when three fscks ran and only the final one was not reached.
- Provenance: BACKLOG/testing-and-ci.md#soak-harness-bugs-2026-09-04 bullet 1; verified 2026-09-26 against 8b87aa15d21.
- Related: CAS-93 (CAS-93), CAS-63.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The bound is at least `stable` times the measured fsck duration plus a drain estimate from `pending_reclaim` and `cas_gc_log` round durations
- [ ] #2 The backlog used for the bound is read after the first condemning round
- [ ] #3 `fsck_status` distinguishes 'not reached' from 'skipped', and a unit test in `utils/ca-soak/tests` covers the new bound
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
First recorded: 2026-09-26 (b33dee93897, by 'soak-harness-bugs-2026-09-04')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:19
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: utils/ca-soak/soak/checker.py:279 poll_unreachable_to_stable still takes stable=3; :584-599 still reads `initial` once and scales fixpoint_timeout_s from it; soak/run.py:1176-1179 still returns 'skipped' for any fsck that could not run.. Changes: impact:operability; label quick-win. Pointers stale: checker.py :581-588 is now :584-599 region. worktree has no utils/ca-soak; checked master tree.. Would settle it: Did not read :575-600 to confirm `initial` is read before (not after) the first condemning round..
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 12–19 h + stand.
Assessment: size S -> M, estimate 12–19 h (bucket 2-3d), complexity medium, risk low -> medium, certainty high.
Recommendation: schedule: Land one measured convergence budget with CAS-93 and record the final-checkpoint and failure-dump scan outcomes independently.
Finding: The budget ignores scan latency and samples before a round barrier. Partial fsck counts can look stable.
Remaining work: Capture a pool/disk round baseline at workload quiescence. Wait for fresh successful led evidence of condemnation, or a separately proven empty pipeline, then sample backlog. Use fresh matching successful Finish rows for cadence and body-delete throughput, include stage lag, and match any seal totals to the same completed attempt. Use process-local `pending_reclaim` only with its scheduler identity and carry the validity scope into estimates.
Links: Same budget as CAS-93, which adds sanitizer sizing. CAS-63 overlaps the wait/error taxonomy and stale finding labels. This unblocks credible long-run convergence for CAS-221 and shares scan-cost work with CAS-140. Coordinate delivery with CAS-507.
Owner questions: 1. What maximum end-of-run verification budget should each soak profile use when the measured minimum exceeds its planned wall time: a configurable extension, or an explicit incomplete verdict at the profile cap?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-215
---
<!-- COMMENTS:END -->
