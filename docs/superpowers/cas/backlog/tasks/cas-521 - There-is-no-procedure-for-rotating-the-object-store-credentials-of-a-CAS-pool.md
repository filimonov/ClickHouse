---
id: CAS-521
title: There is no procedure for rotating the object store credentials of a CAS pool
status: To Do
assignee: []
created_date: '2026-11-22 10:35'
updated_date: '2026-11-22 10:35'
labels:
  - docs
  - 'area:docs'
  - 'impact:operability'
  - 'origin:review'
  - 'ga-20261122:major'
dependencies: []
priority: medium
ordinal: 626000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
No procedure exists for rotating the store credentials. Because CAS settings are not applied on `SYSTEM RELOAD CONFIG` (CAS-66), rotation means restarting every server, but this is written nowhere.

Trigger: any scheduled or emergency credential rotation.

What would close it: a runbook that states the order (new key valid on both sides, rolling restart, old key removed) and its limits; it must also say that the bucket credential is the pool's trust boundary (CAS-245).

Not known: what happens to mount leases during a rolling restart with the new key.
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: ga-review-20261122
created: 2026-11-22 10:35
---
GA review 2026-11-22: MAJOR for moving CAS from Experimental to GA (item gap: credential rotation, gate G4: pool is operable and verifiable).
What a user meets: An operator who has to rotate the bucket credentials finds no procedure; the restart of every server is implied but not documented.
Trigger and evidence: Reasoned from the docs and CAS-66: settings need a restart; no procedure written.
Workaround today: None recorded.
This task's part: This task is the gap: one procedure. Related: CAS-66, CAS-245.
Needs: Just the work: a tested runbook.
---
<!-- COMMENTS:END -->
