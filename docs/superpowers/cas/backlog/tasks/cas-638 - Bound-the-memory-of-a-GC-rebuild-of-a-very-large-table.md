---
id: CAS-638
title: Bound the memory of a GC rebuild of a very large table
status: To Do
assignee: []
created_date: '2026-12-16 17:17'
labels:
  - 'area:gc'
dependencies: []
priority: medium
ordinal: 739000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
`rebuild_edge_budget` does not bound memory: the deltas of a whole table life are kept until the table is done. Measured 120 bytes per edge on top of 410 bytes per edge of a fold. A rebuild of a very large table fails on the memory limit on every retry; data stays intact. Finding D6.

Source: review of pull requests 3121-3144 (2026-12-16), list `tmp/intro/recheck/OPEN-FINDINGS.md` and reports beside it. Owner rule of 2026-12-16: only defects that can hit a user are fixed in the pull requests; refactoring and rare corner cases wait here.
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
