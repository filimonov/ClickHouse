---
id: CAS-216
title: Make soak warnings identify the real cause
status: Done
assignee: []
created_date: '2026-09-26'
updated_date: '2026-12-23 04:26'
labels:
  - 'user-impact:none'
  - 'area:soak'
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
  - 'complexity:small'
  - 'difficulty:low'
  - 'estimate:half-day'
milestone: m-8
dependencies: []
references:
  - utils/ca-soak/soak/run.py
  - utils/ca-soak/soak/pool.py
priority: low
type: chore
ordinal: 274000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Soak diagnostics can misstate a failure and hide why a pool-size probe returned no value.

**Why.** A routine checkpoint reported a fault window before any fault; another sample returned `pool_bytes=None`.

**Goal.** Name the actual checkpoint and log distinct probe failures.

**Details.**
- 1. `wait_for_pool_consistent` warns that the pool "did not HOLD dangling==0 ... after a fault window" (`utils/ca-soak/soak/run.py:1049-1054`), but on 2026-09-04 (phase 3, seed 20260904, binary `6ddaefbcc9e`) the flap happened in the routine `gc_checkpoint` before any fault. A real finding could be dismissed as the known post-restart flap. 2. `pool_size` returns `(None, None)` on empty stdout and on any exception, including a subprocess timeout, without logging (`soak/pool.py:70-76`), although its docstring says it logs. One `pool_bytes=None` sample under host I/O contention could not be attributed.
- Provenance: BACKLOG/testing-and-ci.md#soak-harness-bugs-2026-09-04 bullets 2-3; verified 2026-09-26 against 8b87aa15d21.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [x] #1 The flap warning names the stage it happened in and does not claim a fault window when there was none
- [x] #2 `pool_size` logs subprocess timeout and empty stdout as distinct causes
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
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: utils/ca-soak/soak/pool.py:70-80: pool_size still returns (None, None) on empty stdout and in a bare `except Exception` with no log; soak/run.py:1119 still emits the 'WARNING [B152/B185] ... did not HOLD' text.. Changes: impact:operability; label quick-win. Pointers stale: pool.py :70-76 is now :72-80; run.py :1049-1054 is now ~:1119. worktree has no utils/ca-soak; checked master tree..
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: XS -> S (label updated). Estimate: 1.5–2.5 h.
Assessment: size XS -> S, estimate 1.5–2.5 h (bucket half-day), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Add caller context and probe failure diagnostics in one harness patch, with no changes to checkpoint or throttle decisions.
Finding: Ordinary checkpoints inherit a fault claim, and an empty du result and a parent timeout are both silent.
Remaining work: Pass the actual checkpoint label and substage explicitly to the waiter, including post-GC recheck and failure dump. Describe the observed reads and the stability target in the warning. Mention fault recovery only where the caller supplies verified fault context. Correct the unconditional oracle claim and the parallel persistent diagnostic while preserving the predicate, returned reading and exception.
Links: No dependency. CAS-215 shares the physical-drain caller, and CAS-63 concerns the meaning of incomplete fsck results. Suitable for one harness stabilization commit.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-216
---
<!-- COMMENTS:END -->

## Final Summary

<!-- SECTION:FINAL_SUMMARY:BEGIN -->
2026-12-23, `utils/ca-soak` in the `cas-gc-rebuild` worktree, not committed yet. The flap warning names its stage. `pool_size` logs a timeout and an empty output as different causes.
<!-- SECTION:FINAL_SUMMARY:END -->
