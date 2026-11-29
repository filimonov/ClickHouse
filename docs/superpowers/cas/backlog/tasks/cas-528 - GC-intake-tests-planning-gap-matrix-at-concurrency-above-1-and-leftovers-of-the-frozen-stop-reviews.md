---
id: CAS-528
title: "Finish deferred GC intake test and specification cleanup"
status: To Do
assignee: []
created_date: '2026-11-23 20:18'
updated_date: '2026-11-24 20:18'
labels:
  - 'user-impact:none'
  - cas
  - gc
  - 'area:gc'
  - tests
dependencies: []
priority: low
ordinal: 633000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Complete the deferred garbage collection (GC) intake test and specification work.

**Why.** Some schedules and documentation details remain unchecked or stale.

**Goal.** Cover the remaining cases and correct the specification.

**Details.**
- Item 1 below was delivered in PR 2941 as `fef9834806b`: the planning-gap cells run at widths 1 and 16.

The other items remain.
- Evidence and scope: Deferred minors of the frozen intake stop change (spec docs/superpowers/specs/2026-11-23-cas-gc-frozen-intake-stop-design.md): (1) Before PR 2941, `CASInterleavePlanningGap` ran only at `gc_io_concurrency` 1 (`armBeforePlanning` asserts it); rule 4's parallel first-key hints at higher concurrency rested on the arithmetic-intake tests
- (2) the planning-gap suite does not cross the copy paths (Relink, Republish), Hops::Newborn and three drop kinds of CASInterleaveMatrix
- (3) BetweenNamespacesInPassOne/Two use the real clock
- (4) CASGCLog tests live in gtest_cas_gc_bounded_walk.cpp
- (5) ABodyBeyondTheRetentionCapIsReadAgainByTheWalk expects exactly 1 GET for sequences 2..11, true only while planning reads no interior key
- (6) spec text: section 1 says planRefStops takes the cursor and the open transition (it takes neither), rule 10 says a re-read is counted (the counter was removed), the plan names getRefLogBody (real path GcReadAhead::takeRead)
- (7) a malformed ref-log record now constructs two exceptions per round (planner and walk). Sources: the SDD ledger rulings and tmp/intents/frontier/final/REVIEW-opus.md section 7.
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
author: fixwave-20261123
created: 2026-11-23 22:36
---
2026-11-23: priority raised by two reviewers: the planning-gap cells ran only at gc_io_concurrency 1 while production uses 16. Being done in the review wave (branch of stream s8): the 64 cells at width 1 and at width 16 in two schedules (the second life's hinted first-key answer still outstanding / already served when the event runs), plus a test that at width 16 no ref-log GET, read-ahead included, is issued before the round's catalog read (a quiet life's stop is the result of a hinted read).
---

author: Claude
created: 2026-11-24 20:18
---
2026-11-24: item 1 (the planning-gap cells ran only at gc_io_concurrency 1) is delivered: fef9834806b in PR 2941 (merged as 5d403850d26) runs the cells at read-ahead widths 1 and 16. The other leftovers of this task are not covered by it.
---
<!-- COMMENTS:END -->
