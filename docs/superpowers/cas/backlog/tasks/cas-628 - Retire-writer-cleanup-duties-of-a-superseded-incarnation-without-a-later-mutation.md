---
id: CAS-628
title: >-
  Retire writer cleanup duties of a superseded incarnation without a later
  mutation
status: To Do
assignee: []
created_date: '2026-12-12 15:35'
labels:
  - 'area:mounts'
  - 'area:write-path'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:review'
dependencies: []
priority: low
type: bug
ordinal: 729000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
After a self-remount, a writer cleanup duty queued by the earlier incarnation is retired only lazily: when a current caller in the same pool next drains that namespace's queue (duty epoch below the drainer's epoch). In a namespace that nobody writes to after the remount the duty stays queued. While it is queued it pins the pool's minimum active build sequence, which delays orphan-sweep eligibility for current-epoch builds, and it blocks a clean farewell in `Pool::~Pool` and `forgetDisk` (`FORGET`), so the next open may wait for lease expiry. Behaviour of the code at e33792c213b1 (branch fix/antalya-26.8/cas-precommit-superseded-build) and kept by spec docs/superpowers/specs/2026-12-12-cas-writer-admission-across-remount-design.md (section Abandon and the build floor: 'Keep lazy retirement'). Related: in a catalogued namespace the staged manifest body of a superseded never-precommitted build is reclaimed by the orphan sweep only after a record of a later epoch is folded in that namespace, so an idle namespace can keep it.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 After a successful self-remount, duties of an older epoch in the same pool are retired without waiting for a mutation of their namespace
- [ ] #2 FORGET and server shutdown after a remount give a clean farewell when the only pending duties belong to an older epoch
- [ ] #3 Retirement issues no store request and does not run for a defeated rearm
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
