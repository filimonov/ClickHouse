---
id: CAS-608
title: Fix the garbled comment of the currentRetiredSet test helper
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
type: docs
ordinal: 713000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
The comment of `currentRetiredSet` in `src/Disks/tests/cas_test_helpers.h` has a line that starts `///:` and describes history ("the round no longer writes a separate retired-list object"). It also names a `CondemnedRow` that the helper does not read. Rewrite the comment to say what the helper does: it reads the condemned blob entries for one shard from the fold seal named by `<pool-prefix>/gc/state`, returns an empty result when `<pool-prefix>/gc/state` is absent, `snap_generation` is zero, the seal is absent, or no matching shard run contains a `Condemned` row, and throws `CORRUPTED_DATA` for a run the seal names but the store lacks.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `git grep -n '^///:' -- src/Disks/tests/cas_test_helpers.h` finds nothing.
- [ ] #2 The comment states current behavior only, names the fields the code reads, and names the four empty-result cases (gc/state absent, `snap_generation` zero, seal absent, no `Condemned` row in a matching shard run) and the missing-run case.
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
2026-12-01: done in the stabilization branch work/antalya-26.8/cas-stabilization-small-clean, commit d69176abcd5c; not pushed yet. Spec and reviews: tmp/stab/batch-05/.

The change is in draft pull request https://github.com/Altinity/ClickHouse/pull/3167 as commit `8a739ca5813a` (source commit `19b2e393e770` on the local branch `work/antalya-26.8/cas-stabilization-small-2` never reached `antalya-26.8`). Set Done when that pull request merges.

2026-12-19: the history of pull request 3167 was rebuilt into 41 commits (head `0154d3bbd588`); the commit hash above no longer exists on the branch. The change itself is unchanged: find it in the pull request by its subject.

2026-12-22: pull request https://github.com/Altinity/ClickHouse/pull/3167 merged into `antalya-26.8` as `6501593e0a74` (2026-12-22 06:24 UTC). Done.
<!-- SECTION:NOTES:END -->
