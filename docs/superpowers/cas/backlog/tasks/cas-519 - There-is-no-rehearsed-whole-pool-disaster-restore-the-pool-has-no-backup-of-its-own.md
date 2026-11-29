---
id: CAS-519
title: "Rehearse restoring tables after loss of a CAS pool"
status: To Do
assignee: []
created_date: '2026-11-22 10:34'
updated_date: '2026-11-22 10:35'
labels:
  - 'user-impact:medium'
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
**Problem.** Operators have no rehearsed whole-pool disaster restore.

**Example.** If the bucket or its control objects are lost, an operator must restore tables into a new pool without a verified runbook.

**Goal.** Rehearse the restore at real size and document its time and steps, or decide that pool-level backup is out of scope.

**Details.**
- The pool has no backup of its own. A restore of tables to a new pool from SQL `BACKUP` has not been rehearsed at real size. The docs describe ordinary `BACKUP` and `RESTORE` for tables; they do not establish this rehearsal.
- CAS-115 covers part of the `BACKUP`/`RESTORE` runbook and was In Progress when this was filed. Its guide was not verified on the current build.
- Missing repair tools are tracked by CAS-506, CAS-32 and CAS-56.
- Restore time at real volume is unknown. It is also unknown whether `BACKUP` of a CAS database works on every supported store: issue #2760 reports failure on an empty object on RustFS.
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
