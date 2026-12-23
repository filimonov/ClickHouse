---
id: CAS-93
title: Scale the GC soak timeout for slow rounds
status: Done
assignee: []
created_date: '2026-08-04'
updated_date: '2026-12-23 04:26'
labels:
  - 'user-impact:none'
  - 'area:soak'
  - 'confidence:solid'
  - 'origin:soak'
  - quick-win
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:2-3d'
dependencies: []
references:
  - utils/ca-soak/soak/checker.py
priority: low
type: task
ordinal: 128000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Scale the GC soak fixpoint timeout for slow rounds and sanitizer builds.

**Why.** A fixed bound can expire while garbage collection is still making progress.

**Goal.** Use observed round duration and a sanitizer multiplier in the test bound.

**Details.**
- `fixpoint_timeout_s` (`utils/ca-soak/soak/checker.py:119`) assumes one reclaim round per `gc_interval_s` and a fixed reclaim rate, with a 300 s floor. Under TSan a converging GC can exceed it, and on real AWS 427 s and 328 s rounds broke the 300 s bound (`history=[3517, 2779]`) while GC was making progress. No sanitizer multiplier exists.
- Provenance: BACKLOG/gc.md [gc-checkpoint-timeout-tsan] and the AWS data point in #gc-pending-deletes-fan-out. Verified 2026-09-26 against 59494ebf366 (harness not on antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [x] #1 The bound takes a sanitizer multiplier and the observed round duration from `cas_gc_log`
- [x] #2 A unit test in `utils/ca-soak/tests` covers the scaled bound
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
First recorded: 2026-08-04 (b4420fe512a, by 'gc-checkpoint-timeout-tsan')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: soak/checker.py:119 fixpoint_timeout_s still has floor_s=300.0 and no sanitizer multiplier (grep for sanitizer/multiplier/asan/tsan in checker.py empty). Changes: label quick-win.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 7–10 h.
Assessment: size S -> M, estimate 7–10 h (bucket 2-3d), complexity medium, risk low -> medium, certainty high.
Recommendation: schedule: Add measured round pacing and sanitizer configuration to the harness alongside CAS-215's deadline accounting.
Finding: The scheduler adds round runtime to its tick. The checkpoint uses one backlog count and ignores round telemetry and sanitizer overhead.
Remaining work: Thread a validated multiplier through the live checkpoint path, including attached stands, and record it with the run settings. Use a bounded recent sample of scheduled successful `Finish` rows for the target disk across nodes, with a scoped log flush/read timeout.
Links: CAS-215 owns measured scan time, after-condemnation backlog and incomplete-scan semantics for the same wait. CAS-63 owns command/outer deadline consistency. No hard prerequisite for the pure helper. Share the production deadline change with CAS-215.
Owner questions: 1. How should sanitizer pacing be configured for attached stands: an explicit multiplier, or server build detection with an explicit override?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-93
---
<!-- COMMENTS:END -->

## Final Summary

<!-- SECTION:FINAL_SUMMARY:BEGIN -->
2026-12-23, `utils/ca-soak` in the `cas-gc-rebuild` worktree, not committed yet. The fixpoint bound uses the median GC round duration and `CA_SOAK_SANITIZER_MULTIPLIER`; the measured part is capped at 2 h. Unit tests cover it.
<!-- SECTION:FINAL_SUMMARY:END -->
