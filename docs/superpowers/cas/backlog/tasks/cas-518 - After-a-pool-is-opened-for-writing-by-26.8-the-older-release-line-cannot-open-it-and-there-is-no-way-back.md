---
id: CAS-518
title: >-
  After a pool is opened for writing by 26.8 the older release line cannot open
  it, and there is no way back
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
ordinal: 623000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
After migration step M6 (the first writable 26.8 mount raises `min_reader_generation`) 26.6 refuses to mount the pool. A failed upgrade cannot be rolled back, and there is no rollback procedure. CAS-117 covers only future format moves, CAS-410 and CAS-490 are owner decisions on the one-way raise.

Trigger: any upgrade from 26.6 to 26.8 that has to be undone after the first writable mount.

What would close it: a documented rollback procedure (or a documented statement that none exists and what to do before step M6, such as a pool copy), consistent with the decision in CAS-410 and CAS-490.

Not known: whether a safe rollback is possible at all after M6.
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
