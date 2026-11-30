---
id: CAS-598
title: Run CASPoolRemount.* 50 times under TSan after the remount seam change
status: To Do
assignee: []
created_date: '2026-11-30 23:09'
labels:
  - 'user-impact:none'
  - 'area:testing'
  - 'area:mounts'
  - 'risk:low'
  - 'needs:measurement'
dependencies:
  - CAS-225
priority: low
ordinal: 703000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Repeat `CASPoolRemount.*` 50 times in a TSan build.

**Why.** CAS-225 made `scheduleRemountForTest` report the request it latched, which removes the stale-generation read behind a TSan flake. The unit gate runs each test once, so it cannot show the flake is gone.

**Goal.** Record a TSan run with `--gtest_repeat=50` of a branch that has the change, and fix any failure that remains.

**Details.**
- Split from CAS-225 on 2026-12-01 (that task keeps: the seam returns the request it latched, computed under the lock that bumps the generation).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `CASPoolRemount.*` passes 50 repetitions in a TSan build
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
