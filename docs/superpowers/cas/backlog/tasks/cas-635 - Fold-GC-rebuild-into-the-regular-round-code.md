---
id: CAS-635
title: Fold GC rebuild into the regular round code
status: To Do
assignee: []
created_date: '2026-12-16 17:17'
labels:
  - 'area:gc'
dependencies: []
priority: low
ordinal: 736000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
The rebuild has its own replay of the ref chains (`rebuildBaselineBody`, about 800 lines) and copies the owner and removal rules of the fold. Also: about 1000 lines of wrapper code, `gtest_cas_gc_pool_statistics.cpp` of 4135 lines, the eight sums listed by hand in 7-9 places. Findings D2, D16; plans in `pr6-umbrella/sub-02-arch.md` (19 rebuild-only branches) and `sub-16-residue.md`.

Source: review of pull requests 3121-3144 (2026-12-16), list `tmp/intro/recheck/OPEN-FINDINGS.md` and reports beside it. Owner rule of 2026-12-16: only defects that can hit a user are fixed in the pull requests; refactoring and rare corner cases wait here.
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
