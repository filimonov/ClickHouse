---
id: CAS-581
title: "Share repeated catalog admission and row checks"
status: To Do
assignee: []
created_date: '2026-11-28 18:21'
labels:
  - 'user-impact:none'
  - 'origin:review'
  - 'confidence:solid'
dependencies: []
priority: low
type: chore
ordinal: 686000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Consider sharing repeated catalog admission and exact-row checks.

**Why.** The same checks appear in four catalog functions.

**Goal.** Reduce duplication while preserving the order of outcomes.

**Details.**
- `beginRemoving`, `cancelStalledCreating`, `completeCreation` and `reconcileStaleCreator` each repeat the admission check and the full-row comparison.
- A helper `requireAdmittedExactEntry` would remove about 24 to 28 lines and add 12 to 14.
- Risk: which outcome wins when both checks fail must not change; the erase checks the row first and keeps that order.
- Source: master/tmp/ci-2974/HELPERS-sol.md, candidate 2.
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
