---
id: CAS-630
title: Skip the namespace view in the orphan sweep when the premise refuses the key
status: To Do
assignee: []
created_date: '2026-12-12 20:17'
labels:
  - 'area:gc'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:review'
dependencies:
  - CAS-629
references:
  - docs/superpowers/reports/2026-12-12-cas-writer-admission-paused/STATUS.md
priority: medium
type: enhancement
ordinal: 731000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Performance half of the PR 3011 split, spec docs/superpowers/specs/2026-12-10-cas-pr3011-rework-writer-and-sweep-design.md (section Decision, PR B): the orphan sweep skips building the namespace protection view when the deletion premise refuses the key for missing coverage or by rule 1. A held namespace keeps the old path and its counter. The saving is in the first GC round after a load with GC stopped.

Code: commit 3208f663f71a "Check the sweep premise before building the namespace view" (local branch pr-3011, part of closed PR 3011 at 6b746bd9b38f). To do: cherry-pick on top of the writer-admission branch (CAS-629), rerun the measurement the spec names (B3) at small volume, open as a draft PR with the measurement. Status of the whole story: docs/superpowers/reports/2026-12-12-cas-writer-admission-paused/STATUS.md.
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
