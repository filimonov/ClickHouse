---
id: CAS-521
title: "Document how to rotate CAS object store credentials"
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
ordinal: 626000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Operators have no CAS-specific procedure for rotating object store credentials.

**Example.** During emergency rotation, an operator must decide how to restart the pool without losing access.

**Goal.** Publish and test the rotation sequence and its limits.

**Details.**
- CAS-66 tracks CAS settings not applied by `SYSTEM RELOAD CONFIG`; the earlier review inferred a restart of every server. Verify the credential provider's behavior before prescribing that for every configuration.
- Describe a new key valid on both sides, rolling restarts and removal of the old key. Explain the bucket credential trust boundary (CAS-245).
- The effect on mount leases during rolling restart with the new key is not known.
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
