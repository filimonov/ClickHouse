---
id: CAS-614
title: Fix the hot-key leave comment and drop two unused test externs
status: Done
assignee: []
created_date: '2026-12-01 04:06'
updated_date: '2026-12-22 12:04'
labels:
  - 'area:testing'
  - 'risk:low'
  - 'difficulty:low'
  - 'stab-20261201:batch-5'
dependencies: []
priority: low
type: chore
ordinal: 719000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
A comment in `CasHotKeys.cpp` says the leave step "allocates nothing and cannot throw". `CasHotKeys::leave` is `noexcept`. Removing the queue item allocates nothing. Exceptions from post-unlock diagnostics go to `tryLogCurrentException`. Two tests declare events they never read: `CASRequestReissue` in `gtest_cas_ref_catalog.cpp` and `CASRequestConflictPause` in `gtest_cas_pool.cpp`. Fix the comment to say what is allocation-free, and delete the two declarations.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `unit_tests_dbms` builds with the two declarations removed and the gate passes.
- [ ] #2 The comment says: removing the queue item allocates nothing, and exceptions from post-unlock diagnostics go to `tryLogCurrentException`.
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
Split from CAS-70.5.

2026-12-01: done in the stabilization branch work/antalya-26.8/cas-stabilization-small-clean, commit 2afa9da92ef7; not pushed yet. Spec and reviews: tmp/stab/batch-05/.

The change is in draft pull request https://github.com/Altinity/ClickHouse/pull/3167 as commit `0ed9c351b2f7` (source commit `c8c5ed7ff538` on the local branch `work/antalya-26.8/cas-stabilization-small-2` never reached `antalya-26.8`). Set Done when that pull request merges.

2026-12-19: the history of pull request 3167 was rebuilt into 41 commits (head `0154d3bbd588`); the commit hash above no longer exists on the branch. The change itself is unchanged: find it in the pull request by its subject.

2026-12-22: pull request https://github.com/Altinity/ClickHouse/pull/3167 merged into `antalya-26.8` as `6501593e0a74` (2026-12-22 06:24 UTC). Done.
<!-- SECTION:NOTES:END -->
