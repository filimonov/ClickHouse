---
id: CAS-517
title: >-
  `cas-fsck` reports five finding classes (`stale_edge`, `unaccounted`,
  `chain_broken`, `corrupted_runs`, `lifeless_keys`) with no documented operator
  action
status: To Do
assignee: []
created_date: '2026-11-22 10:34'
updated_date: '2026-11-22 10:34'
labels:
  - docs
  - 'area:docs'
  - 'impact:operability'
  - 'origin:review'
  - 'needs:decision'
  - 'ga-20261122:major'
dependencies: []
priority: medium
ordinal: 622000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
The docs have an action table for the intent finding classes only. For `stale_edge`, `unaccounted`, `chain_broken`, `corrupted_runs` and `lifeless_keys` the only advice is `cas-gc-rebuild`, which does not start on pools where GC has run (CAS-506).

Trigger: any `cas-fsck` run that reports one of these classes; `stale_edge` was seen twice on 26.6.4 (issue #2659).

What would close it: a table in the operations docs with, per class, what it means, whether data is at risk, and what to do. Some rows depend on repair tools that do not exist yet (CAS-506, CAS-32, CAS-56); those rows must say so.

Not known: the right action for each class on 26.8 where repair is not available.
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
GA review 2026-11-22: MAJOR for moving CAS from Experimental to GA (item gap: fsck actions, gate G4: pool is operable and verifiable).
What a user meets: An operator who gets one of five `cas-fsck` finding classes has no documented action, except a rebuild that does not run.
Trigger and evidence: Reasoned from the docs: an action table exists only for the intent classes. `stale_edge` observed twice on 26.6.4 (issue #2659, https://github.com/Altinity/ClickHouse/issues/2659).
Workaround today: None recorded.
This task's part: This task is the gap: no task covers per-class actions. Related: CAS-506, CAS-32, CAS-56, CAS-118.
Needs: Owner decision on the action for the classes without a repair tool, then the docs.
---
<!-- COMMENTS:END -->
