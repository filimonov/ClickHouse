---
id: CAS-596
title: Reject a CAS blob read window whose offset plus size overflows
status: To Do
assignee: []
created_date: '2026-11-30 21:50'
updated_date: '2026-12-18 22:06'
labels:
  - 'area:read-path'
  - 'risk:low'
  - 'complexity:small'
  - 'difficulty:low'
  - 'confidence:solid'
  - 'origin:review'
  - 'user-impact:low'
dependencies: []
priority: low
ordinal: 701000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A read of a blob range computes the end of the window as offset plus size with no overflow check. A corrupt or hostile manifest entry can wrap the sum and pass the bounds check.

**Example.** An entry with an offset near the top of the 64-bit range and a small size: the sum wraps to a small number and looks in range.

**Goal.** The window is rejected with the error the neighbors use for a malformed locator, before any read.

**Details.**
- Split from CAS-270 on 2026-12-01: this is the `locate` overflow part, which is small and independent. CAS-270 keeps the GC key parsing and the generation and round wrap, which need their boundaries qualified together (see its notes).
- Evidence and the exact site: tmp/stab/batch-01/DOSSIER-A.md (section CAS-270) and tmp/stab/batch-02/SPEC-REVIEW-r1-sol.md.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A window whose offset plus size overflows is rejected before the read, with a unit test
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
2026-12-01: done in the stabilization branch work/antalya-26.8/cas-stabilization-small-clean, commit c937a01195ce; not pushed yet. Spec and reviews: tmp/stab/batch-02/.

Reopened 2026-12-18. The fix was committed only on the local branch `work/antalya-26.8/cas-stabilization-small-2` (never pushed, no pull request) and is not in `antalya-26.8` at `8d82ccf86e4c`. Owner decision 2026-12-18: a narrow corner case; it stays in the backlog and is not carried over with the cleanups, tests and docs of that branch. Source commit `6a673c25a304`; it still applies: no overflow check at `Pool/CasManifestReader.cpp:160`.
<!-- SECTION:NOTES:END -->
