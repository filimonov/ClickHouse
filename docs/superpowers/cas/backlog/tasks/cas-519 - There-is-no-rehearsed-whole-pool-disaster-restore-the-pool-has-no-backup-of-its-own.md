---
id: CAS-519
title: >-
  There is no rehearsed whole-pool disaster restore: the pool has no backup of
  its own
status: To Do
assignee: []
created_date: '2026-11-22 10:34'
updated_date: '2026-11-22 10:35'
labels:
  - docs
  - 'area:docs'
  - 'impact:data-loss'
  - 'origin:review'
  - 'needs:decision'
  - 'ga-20261122:major'
dependencies: []
priority: medium
ordinal: 624000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
The pool has no backup of its own. Restoring the tables into a new pool from SQL `BACKUP` was never rehearsed; CAS-115 (runbook for `BACKUP`/`RESTORE`, In Progress) covers part of it and the guide is not verified on the current build.

Trigger: loss or corruption of the bucket or of the pool's control objects (the repair tools are missing: CAS-506, CAS-32, CAS-56).

What would close it: a rehearsal on a real-size pool (restore the tables into a new pool from a `BACKUP`), with the measured time and a runbook; or a decision to state the pool-level backup as out of scope.

Not known: restore time at real volume, and whether `BACKUP` of a CAS database works on every supported store (issue #2760: fails on an empty object on RustFS).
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
GA review 2026-11-22: MAJOR for moving CAS from Experimental to GA (item М12, gap: disaster restore, gate G4: pool is operable and verifiable).
What a user meets: If the pool is lost or damaged, there is no rehearsed way to get the tables back into a new pool.
Trigger and evidence: Reasoned from the docs and tasks: no pool-level backup, SQL `BACKUP` restore not rehearsed. Related issue #2760 (https://github.com/Altinity/ClickHouse/issues/2760).
Workaround today: None recorded.
This task's part: This task is the gap: the rehearsal. Related: CAS-115, CAS-56, CAS-506.
Needs: An experiment: a rehearsed restore into a new pool; owner decision on pool-level backup.
---
<!-- COMMENTS:END -->
