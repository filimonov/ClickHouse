---
id: CAS-640
title: Strengthen weak tests of the CAS introspection pull requests
status: To Do
assignee: []
created_date: '2026-12-16 17:17'
labels:
  - 'area:tests'
dependencies: []
priority: low
ordinal: 741000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
The GC drain wait in four stateless tests takes deleted bodies for a drained GC and awk turns an error text into zero (D11). `test_cas_gc_conditional_batch_delete` checks equations that share derived terms. No tests for refusals of `queueRebuild`, no SQL test "lose `gc/state`, then `REBUILD`", `06037` compares three sums of eight, two scheduler tests depend on time. Flaky `CASHotKeys.ABaseReadThatFailsGivesUpAsReadModifyWriteDoes`.

Source: review of pull requests 3121-3144 (2026-12-16), list `tmp/intro/recheck/OPEN-FINDINGS.md` and reports beside it. Owner rule of 2026-12-16: only defects that can hit a user are fixed in the pull requests; refactoring and rare corner cases wait here.
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
