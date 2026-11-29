---
id: CAS-517
title: "Document actions for five CAS fsck findings"
status: To Do
assignee: []
created_date: '2026-11-22 10:34'
updated_date: '2026-11-22 10:34'
labels:
  - 'user-impact:low'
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
**Problem.** Operators lack a complete action table for five `cas-fsck` findings.

**Example.** A scan reports `stale_edge`; the operator cannot find a specific repair procedure.

**Goal.** Explain each finding, its data risk and the available action, including when no repair exists.

**Details.**
- The classes are `stale_edge`, `unaccounted`, `chain_broken`, `corrupted_runs` and `lifeless_keys`. The docs now describe some meanings and hard findings, but the action table covers intent classes only.
- `cas-gc-rebuild` cannot start when a retained GC lease is held, including after GC has run on a migrated pool (CAS-506). It is not a general remedy.
- `stale_edge` appeared twice on 26.6.4 in issue #2659. Repair tools tracked by CAS-506, CAS-32 and CAS-56 are missing. State this in affected rows.
- The right action for each class on 26.8 without repair is not known and needs an owner decision.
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
