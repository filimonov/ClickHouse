---
id: CAS-520
title: "Write a tested CAS node replacement procedure"
status: To Do
assignee: []
created_date: '2026-11-22 10:35'
updated_date: '2026-11-22 10:35'
labels:
  - 'user-impact:medium'
  - docs
  - 'area:docs'
  - 'impact:operability'
  - 'origin:review'
  - 'ga-20261122:major'
dependencies: []
priority: medium
ordinal: 625000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** The steps for replacing a CAS node are scattered across the documentation.

**Example.** After a machine fails, an operator must work out the order of member removal and identity handling.

**Goal.** Provide one complete replacement runbook and test it on a replica.

**Details.**
- Cover `cas-drop-member`, returning the member and `server_uuid` handling. A replacement that takes over an existing data directory must retain its uuid and `cas_server_root_id`, as the migration guide now says.
- CAS-156 covers re-adding with a new `server_uuid` and is Done. CAS-163 covers a cloned running server keeping a lease on both copies.
- The exact order after a machine dies without a clean shutdown is not known.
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
GA review 2026-11-22: MAJOR for moving CAS from Experimental to GA (item gap: node replacement, gate G4: pool is operable and verifiable).
What a user meets: An operator replacing a node's machine has to assemble the steps from several pages.
Trigger and evidence: Reasoned from the docs: the steps exist separately; no single procedure.
Workaround today: None recorded.
This task's part: This task is the gap: one procedure. Related: CAS-156, CAS-163.
Needs: Just the work: a tested runbook.
---
<!-- COMMENTS:END -->
