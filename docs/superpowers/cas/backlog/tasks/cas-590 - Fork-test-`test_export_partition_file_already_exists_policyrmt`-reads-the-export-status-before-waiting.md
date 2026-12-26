---
id: CAS-590
title: >-
  Wait for export status in
  `test_export_partition_file_already_exists_policy[rmt]`
status: Done
assignee: []
created_date: '2026-11-29 21:59'
updated_date: '2026-12-26 13:28'
labels:
  - 'user-impact:none'
dependencies: []
priority: low
ordinal: 695000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Fix the fork test `test_export_partition_file_already_exists_policy[rmt]` to wait for export completion before checking the status.

**Why.** The replicated export status can still be `PENDING` when the test expects `COMPLETED`. This is a test issue, not a CAS issue.

**Goal.** Check the status only after the export completes.

**Details.**
- `tests/integration/test_export_partition_to_object_storage/test_lifecycle.py:41` asserts `COMPLETED` immediately after `ALTER ... EXPORT PARTITION`. Its wait comes later.
- On the development machine, the test failed in 4 of 4 release runs. It failed identically on a base binary without the upload-stop changes.
- The test passed under ASan and in CI. See `tmp/final-review-merge-stop/bisect` in `cas-pr1` and `GATES-2-report.md`.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [x] #1 Wait for `COMPLETED` before asserting the export status.
- [x] #2 The test passes for both replicated and non-replicated sources.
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
2026-12-23: code is on the local branch `fix/antalya-26.8/cas-backlog-tails` (`3c5f9020c4ca`). The test waits for `COMPLETED`. Criterion 2 needs a CI run with both kinds of source tables.

2026-12-26: the code is in `antalya-26.8` since 2026-12-24: PR 3188 (https://github.com/Altinity/ClickHouse/pull/3188), merge commit `a92b39a03c1f`. The CI run of that pull request passed `test_lifecycle.py` for both `mt` and `rmt` sources, including `test_export_partition_file_already_exists_policy`.
<!-- SECTION:NOTES:END -->
