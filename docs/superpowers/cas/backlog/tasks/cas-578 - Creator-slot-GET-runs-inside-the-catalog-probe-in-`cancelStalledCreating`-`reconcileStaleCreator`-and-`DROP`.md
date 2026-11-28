---
id: CAS-578
title: >-
  Creator-slot GET runs inside the catalog probe in `cancelStalledCreating`,
  `reconcileStaleCreator` and `DROP`
status: To Do
assignee: []
created_date: '2026-11-28 18:21'
labels:
  - 'origin:review'
  - 'confidence:solid'
dependencies: []
priority: low
type: bug
ordinal: 683000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
A read and the conditional write conditioned on it are one probe; nothing may delay between them. These catalog decisions read the creator's mount slot (and `cancelStalledCreating` also `gc/state`) between the catalog read and the catalog write, so a rival committing during that GET refuses the write. A first attempt to probe before the lane was taken back out: the held read error masked `FencedOut` and `EntryChanged` and interacted badly with owner stops (review rounds 2 and 3). A fix must keep which outcome wins when the fence is lost or the row changed. Source: audit master/tmp/ci-2974/AUDIT-cas-probes.md and reviews master/tmp/ci-2974/FIX-REVIEW-astra-r{1,2,3,4}.md (branch fix/antalya-26.8/cas-conflict-retry-fresh-read).
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
