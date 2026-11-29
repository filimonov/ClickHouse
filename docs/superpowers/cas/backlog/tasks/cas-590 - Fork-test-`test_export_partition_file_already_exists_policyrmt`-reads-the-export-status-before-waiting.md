---
id: CAS-590
title: >-
  Fork test `test_export_partition_file_already_exists_policy[rmt]` reads the
  export status before waiting
status: To Do
assignee: []
created_date: '2026-11-29 21:59'
labels: []
dependencies: []
priority: low
ordinal: 695000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
tests/integration/test_export_partition_to_object_storage/test_lifecycle.py:41 asserts COMPLETED right after ALTER ... EXPORT PARTITION; for a replicated source the status is still PENDING at that moment. Fails 4 of 4 on release builds on the development machine, identically on a binary of the base without any of the upload-stop changes; passes under ASan and in CI (tmp/final-review-merge-stop/bisect in cas-pr1; GATES-2-report.md). Not CAS. Fix: wait for the status before asserting.
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
