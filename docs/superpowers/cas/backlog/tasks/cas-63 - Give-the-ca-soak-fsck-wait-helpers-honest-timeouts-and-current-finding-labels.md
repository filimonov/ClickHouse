---
id: CAS-63
title: Update fsck soak helper timeouts and labels
status: Done
assignee: []
created_date: '2026-07-26'
updated_date: '2026-12-23 04:26'
labels:
  - 'user-impact:none'
  - 'area:soak'
  - 'confidence:solid'
  - 'origin:2031-triage'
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
  - utils/ca-soak/soak/run.py
  - utils/ca-soak/soak/checker.py
priority: low
type: chore
ordinal: 77000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Update the fsck soak helpers’ timeouts and finding labels.

**Why.** The historical helpers could time out early and used an obsolete finding label.

**Goal.** Use honest timeouts and current labels in the harness.

**Details.**
- The main checkpoint gate already degrades honestly (600 s budget, `_fabricated` marker, `GATE-SKIPPED` line). Two helpers were not updated: `wait_for_pool_consistent` and `settle_fsck_for_dump` still default `timeout_s=180.0` (`utils/ca-soak/soak/run.py:997`, `:1079`), and their callers (`:1590`, `:1744`, `:1956`, `:2050`) pass none. On a large pool they time out where the main gate would not. Docstrings in `utils/ca-soak/soak/checker.py:108,292,545` still call the residual "M-F debris, B140", which the product now classifies as `AwaitingGc`.
- Provenance: BACKLOG/operability-and-introspection.md#fsck-large-pool-fixed (a), (b), (c) (2031-triage); verified 2026-09-26 against 59494ebf366 (cas-gc-rebuild) and 0dbbd797792 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [x] #1 Every `timeout_s` default in the harness is either sized for the current backlog or degrades to an explicit skipped-gate line, never to fabricated values
- [x] #2 No harness docstring uses the B140 label for `awaiting-gc`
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
First recorded: 2026-07-26 (a285b399be6, by 'fsck-large-pool-fixed')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: utils/ca-soak/soak/run.py:1067 and :1149 still default timeout_s=180.0; soak/checker.py:108,292,545 still label the residual B140. Changes: label quick-win. Pointers stale: run.py:997/:1079 moved to :1067/:1149.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 1.5–2.5 days.
Assessment: size S -> M, estimate 1.5–2.5 days (bucket 2-3d), complexity medium, risk low -> medium, certainty high.
Recommendation: schedule: Fix the deadline and result contract together so checkpoint text, metrics and failure dumps agree about what was measured.
Finding: The 180 s settle loop allows 600 s probes. Partial or skipped fsck can still feed false green logs, fixpoint checks and metrics.
Remaining work: Give the recovery waiter and failure dump an explicit monotonic total budget sized for the required reads. Cap each scan and poll sleep by remaining time and leave the server-side deadline inside the subprocess margin. Use summary scans for entry checks that only need dangling and status. Keep complete stable samples, persistent observed dangling, other hard findings, flapping, partial and unavailable outcomes distinguishable.
Links: No hard prerequisite. CAS-215 and CAS-93 own measured convergence budgets. Share deadline and outcome semantics with them, keeping profile sizing separate from the basic correction.
Owner questions: 1. At the final checkpoint, should exhausted fsck coverage fail the run, or finish with an explicit incomplete qualification verdict while preserving the workload result? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-63
---
<!-- COMMENTS:END -->

## Final Summary

<!-- SECTION:FINAL_SUMMARY:BEGIN -->
2026-12-23, `utils/ca-soak` in the `cas-gc-rebuild` worktree, not committed yet. The settle waits have 1260 s, room for two scans of 600 s. No docstring uses the `B140` label for `awaiting-gc`.
<!-- SECTION:FINAL_SUMMARY:END -->
