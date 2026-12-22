---
id: CAS-562
title: Test three CAS stop guarantees
status: Done
assignee: []
created_date: '2026-11-27 00:35'
updated_date: '2026-12-22 12:04'
labels:
  - 'user-impact:none'
  - 'area:testing'
  - 'origin:review'
  - 'confidence:solid'
  - 'complexity:small'
  - 'risk:low'
dependencies: []
references:
  - 'https://github.com/Altinity/ClickHouse/pull/2970'
  - tmp/intents/gaps/AB-FINAL-REVIEW-r5-astra.md
  - >-
    /home/mfilimonov/workspace/ClickHouse/cas-pr1/.superpowers/sdd/PLAN-STOP-WL/r5rest-report.md
priority: low
type: chore
ordinal: 667000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Three CAS stop guarantees lack direct regression tests.

**Why.** A future regression could pass the test gate.

**Goal.** Add focused tests for each guarantee.

**Details.**

- Three guarantees of PR 2970 have no direct test:
- The first unresolved `NETWORK_ERROR` (210) survives a later refused recovery stamp under a kill (`CasRefLedger::ensureRefTableRecovered`, `unresolved_error`). - A real multi-item ref-log flush hands each waiting caller its own copy of a shared failure, so annotating one caller's exception leaves the others unchanged (`rethrowOwnCopy`, ref-queue side).
  The existing manifest-follower test covers a different fan-out.
- Recovery stopped during its backoff after the first 200 ms slice starts no second slice.
  The hook that replaces the whole sleep cannot show this; use the sleep seam.
- Consequence: a regression in any of them passes the gate.
- Reported in `tmp/intents/gaps/AB-FINAL-REVIEW-r5-astra.md` (B13) and `/home/mfilimonov/workspace/ClickHouse/cas-pr1/.superpowers/sdd/PLAN-STOP-WL/r5rest-report.md` (skipped).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A gtest kills recovery after an unresolved stamp and then has a later stamp refused: the call ends with the first 210 and its "outcome unknown" text; the test fails if `unresolved_error` is ignored
- [ ] #2 A gtest flushes several ref-log items that share one failure, annotates one caller's exception and checks the others are unchanged
- [ ] #3 A gtest stops recovery during the first backoff slice and checks no second slice starts
<!-- AC:END -->

## Implementation Notes

<!-- SECTION:NOTES:BEGIN -->
2026-12-01: done in the stabilization branch work/antalya-26.8/cas-stabilization-small-clean, commit 7cf6ad0296e1; not pushed yet. Spec and reviews: tmp/stab/batch-06/.

The change is in draft pull request https://github.com/Altinity/ClickHouse/pull/3167 as commit `fa51a9c5d60e` (source commit `6acfffcfd5d1` on the local branch `work/antalya-26.8/cas-stabilization-small-2` never reached `antalya-26.8`). Set Done when that pull request merges.

2026-12-19: the history of pull request 3167 was rebuilt into 41 commits (head `0154d3bbd588`); the commit hash above no longer exists on the branch. The change itself is unchanged: find it in the pull request by its subject.

2026-12-22: pull request https://github.com/Altinity/ClickHouse/pull/3167 merged into `antalya-26.8` as `6501593e0a74` (2026-12-22 06:24 UTC). Done.
<!-- SECTION:NOTES:END -->
