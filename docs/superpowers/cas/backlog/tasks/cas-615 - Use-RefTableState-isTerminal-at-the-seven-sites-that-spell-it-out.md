---
id: CAS-615
title: 'Use RefTableState::isTerminal at the seven sites that spell it out'
status: Done
assignee: []
created_date: '2026-12-01 04:06'
updated_date: '2026-12-22 12:04'
labels:
  - 'area:ref-ledger'
  - 'risk:low'
  - 'difficulty:low'
  - 'stab-20261201:batch-5'
dependencies: []
priority: low
type: chore
ordinal: 720000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
`RefTableState::isTerminal` already means "lifecycle is not `Live` and a remove transaction id is set". `CasRefLedger.cpp` writes the same expression out at seven sites. Example: `rt.state.getLifecycle() != RefLifecycle::Live && rt.state.getRemoveTxnId().has_value()` in `refuseTerminalLife` becomes `rt.state.isTerminal()`. The change keeps each site under its current lock (site 7 reads the append leader's private copy) and does not change behavior.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `git grep -c 'getLifecycle() != RefLifecycle::Live && .*getRemoveTxnId().has_value()' -- <CasRefLedger.cpp>` finds no match, with seven direct substitutions and the adjacent birth check preserved.
- [ ] #2 `unit_tests_dbms` builds and the gate passes.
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
Split from CAS-474.

2026-12-01: done in the stabilization branch work/antalya-26.8/cas-stabilization-small-clean, commit 9cef96984002; not pushed yet. Spec and reviews: tmp/stab/batch-05/.

The change is in draft pull request https://github.com/Altinity/ClickHouse/pull/3167 as commit `0c88d5094739` (source commit `26bbba14a587` on the local branch `work/antalya-26.8/cas-stabilization-small-2` never reached `antalya-26.8`). Set Done when that pull request merges.

2026-12-19: the history of pull request 3167 was rebuilt into 41 commits (head `0154d3bbd588`); the commit hash above no longer exists on the branch. The change itself is unchanged: find it in the pull request by its subject.

2026-12-22: pull request https://github.com/Altinity/ClickHouse/pull/3167 merged into `antalya-26.8` as `6501593e0a74` (2026-12-22 06:24 UTC). Done.
<!-- SECTION:NOTES:END -->
