---
id: CAS-520
title: Replacing the machine of a CAS node has no single documented procedure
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
ordinal: 625000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
The steps are scattered: drop the member from the pool (`cas-drop-member`), return it, and the `server_uuid` handling. There is no single procedure for replacing a node's machine.

Trigger: any hardware replacement or migration of a server that has a CAS disk.

What would close it: one runbook in the operations docs covering the whole sequence, tested on a replica. Related: CAS-156 (re-add with a new `server_uuid`, Done), CAS-163 (a cloned running server can keep a lease on both copies).

Not known: the exact order of steps for a machine that dies without a clean shutdown.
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
