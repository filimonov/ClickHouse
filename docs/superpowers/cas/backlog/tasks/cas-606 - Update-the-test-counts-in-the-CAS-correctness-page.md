---
id: CAS-606
title: Update the test counts in the CAS correctness page
status: Done
assignee: []
created_date: '2026-12-01 04:06'
updated_date: '2026-12-22 12:04'
labels:
  - 'area:docs'
  - 'risk:low'
  - 'difficulty:low'
  - 'stab-20261201:batch-5'
dependencies: []
priority: low
type: docs
ordinal: 711000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
`docs/en/antalya/cas/architecture/correctness.md` says "~1,900 test cases across ~130 files" and "10 dedicated `test_cas_*` suites". The tree has 4,274 declarations in `CAS`-prefixed unit-test suites across 184 files and 21 `tests/integration/test_cas_*` suites. Both counts are stale. State lower bounds so the numbers stay true as tests are added.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The unit and integration cells state lower bounds that the commands in the commit body reproduce.
- [ ] #2 `git grep -n "~1,900\|~130 files\|10 dedicated" -- docs/en/antalya/cas/architecture/correctness.md` finds nothing.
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
2026-12-01: done in the stabilization branch work/antalya-26.8/cas-stabilization-small-clean, commit fac2d8a7c03b; not pushed yet. Spec and reviews: tmp/stab/batch-05/.

The change is in draft pull request https://github.com/Altinity/ClickHouse/pull/3167 as commit `1953a0c35d35` (source commit `67072a139a91` on the local branch `work/antalya-26.8/cas-stabilization-small-2` never reached `antalya-26.8`). Set Done when that pull request merges.

2026-12-19: the history of pull request 3167 was rebuilt into 41 commits (head `0154d3bbd588`); the commit hash above no longer exists on the branch. The change itself is unchanged: find it in the pull request by its subject.

2026-12-22: pull request https://github.com/Altinity/ClickHouse/pull/3167 merged into `antalya-26.8` as `6501593e0a74` (2026-12-22 06:24 UTC). Done.
<!-- SECTION:NOTES:END -->
