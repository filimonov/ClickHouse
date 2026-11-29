---
id: CAS-518
title: "Document how to prepare for the one-way 26.6 upgrade"
status: To Do
assignee: []
created_date: '2026-11-22 10:34'
updated_date: '2026-11-22 10:34'
labels:
  - 'user-impact:medium'
  - docs
  - 'area:docs'
  - 'impact:operability'
  - 'origin:review'
  - 'needs:decision'
  - 'ga-20261122:major'
dependencies: []
priority: medium
ordinal: 623000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** An upgrade can pass a point where the older release cannot open the pool. Operators lack a complete rollback preparation procedure.

**Example.** After migration step M6, 26.6 refuses the pool even if the 26.8 upgrade fails later.

**Goal.** Document a safe rollback procedure, or state that none exists and explain preparation before M6.

**Details.**
- The old description said the first writable 26.8 mount raises `min_reader_generation`. Now the offline `cas-migrate-pool` tool raises it at M6, before the writable mount.
- The docs now state that the M6 changes cannot be undone. They do not explain a complete preparation and recovery procedure, such as a safe pool copy.
- CAS-117 covers future format moves. CAS-410 and CAS-490 record decisions on the one-way raise. Keep this guidance consistent with those decisions.
- Whether any safe rollback after M6 is possible remains an owner decision.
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
GA review 2026-11-22: MAJOR for moving CAS from Experimental to GA (item М3, gap: rollback, gate G5: supported storage and upgrade matrix).
What a user meets: A failed 26.8 upgrade cannot be undone: after the first writable mount the pool cannot be opened by 26.6.
Trigger and evidence: Documented: after step M6 26.6 cannot open the pool; no rollback procedure exists. No incident cited.
Workaround today: None recorded; the move is offline-only.
This task's part: This task is the gap: no rollback procedure. Related: CAS-117, CAS-410, CAS-490.
Needs: Owner decision (with CAS-410 and CAS-490), then the docs.
---
<!-- COMMENTS:END -->
