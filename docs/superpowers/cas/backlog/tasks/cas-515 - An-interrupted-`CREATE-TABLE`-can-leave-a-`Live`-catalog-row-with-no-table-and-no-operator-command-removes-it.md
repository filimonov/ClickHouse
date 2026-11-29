---
id: CAS-515
title: "Find and remove orphaned Live catalog rows"
status: To Do
assignee: []
created_date: '2026-11-22 10:34'
updated_date: '2026-11-22 10:34'
labels:
  - 'user-impact:low'
  - bug
  - gc
  - catalog
  - 'impact:operability'
  - 'area:gc'
  - 'origin:review'
  - 'needs:decision'
  - 'ga-20261122:major'
dependencies: []
priority: medium
ordinal: 620000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** An interrupted table creation may leave a `Live` catalog row with no table.

**Example.** A fault run found 23 such rows in 12 h; an older run found 5.

**Goal.** Identify the paths and provide safe operator visibility and cleanup.

**Details.**
- The original claim that any aborted `CREATE` triggers this is unverified; exact paths remain unknown. CAS-511 and CAS-512 have since received their `Creating` cleanup.
- Evidence and scope: A `CREATE` that is aborted (a kill, a soft restart, a failing constructor) can leave a `Live` row in `cas/ref_catalog` for a namespace that has no table.

Nothing shows such rows to the operator and no command removes the namespace.
- Originally suspected trigger: aborted `CREATE`; storage stalls may make it more common (CAS-405 family). Evidence: 23 such rows in 12 h under faults; an older run's store held 5 `Live` rows with no table, and what removes them was not established (noted in CAS-511).
- Related, not duplicates: CAS-511 covers stalled `Creating` rows of a restarted or fenced creator; CAS-512 covers a `Creating` row left on a live server. Neither covers `Live` rows with no table.
- What would close it: an operator-visible listing of such namespaces and a command that removes one safely, or a rule that makes them unreachable to leak. Estimate 2-5 d after the decision.
- Not known: which exact paths leave a `Live` row, and how GC treats it (the leak is cheap but has no repair).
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
created: 2026-11-22 10:34
---
GA review 2026-11-22: MAJOR for moving CAS from Experimental to GA (item М2, gap: `Live` rows, gate G3: space is reclaimed as fast as it accumulates).
What a user meets: Each aborted `CREATE` can leave a `Live` catalog row for good, and the operator can neither see it nor remove it.
Trigger and evidence: Observed: 23 such rows in 12 h under faults; 5 `Live` rows with no table in an older run. Cheap leak, no repair.
Workaround today: None recorded.
This task's part: This task is the gap: no task covers `Live` rows with no table. Related tasks: CAS-511, CAS-512.
Needs: Owner decision first (question 1: how an operator removes such a namespace), then the work, estimated 2-5 d.
---
<!-- COMMENTS:END -->
