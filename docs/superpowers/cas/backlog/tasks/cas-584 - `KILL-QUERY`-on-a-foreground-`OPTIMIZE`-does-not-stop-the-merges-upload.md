---
id: CAS-584
title: Stop a foreground OPTIMIZE upload when its query is killed
status: To Do
assignee: []
created_date: '2026-11-29 21:59'
updated_date: '2026-12-21 18:34'
labels:
  - 'user-impact:medium'
dependencies: []
priority: medium
ordinal: 689000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Killing a foreground `OPTIMIZE` query may leave its merge uploading.

**Example.** `KILL QUERY SYNC` waited 399 to 442 seconds in a shaped stand run.

**Goal.** Propagate the foreground query cancellation to its merge.

**Details.**
- A merge started by a foreground `OPTIMIZE` runs under its own task group; the query's kill does not reach it, and a shutdown with that connection open waits shutdown_wait_unfinished for it.
- Measured on the shaped stand: `KILL QUERY SYNC` on `OPTIMIZE` waits 399 to 442 s; a shutdown with the `OPTIMIZE` connected takes 120 s and leaves a stale mount lease (62 s to the first answer after start) (tmp/soak-2970/spike-port/REPORT.md, spike-port-2/REPORT.md S4).
- Not fixed by PR 2974 (documented limit).
- Upstream 6f270efd196 and 9c5b4155361 parent the merge's counters to the query but do not wire the kill; no upstream commit found that does.
- Needs a small design: compose the query's predicate into the merge task's group for a foreground `OPTIMIZE` (the helper `installCancellationPredicates` added for fetches and moves does exactly this composition).
- Workaround today: `SYSTEM STOP MERGES` <table>, which cuts the upload in about 0.1 s.
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->

## Implementation Notes

<!-- SECTION:NOTES:BEGIN -->
2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): open. Evidence: `installCancellationPredicates` used only for fetches and moves (`DataPartsExchange.cpp:1013`, `MergeTreeData.cpp:12528`); `troubleshooting.md:379` lists the limit with `SYSTEM STOP MERGES` as workaround. Left: Compose the query predicate into the merge task group. Priority high -> medium: the main defect is fixed or has a workaround.
<!-- SECTION:NOTES:END -->
