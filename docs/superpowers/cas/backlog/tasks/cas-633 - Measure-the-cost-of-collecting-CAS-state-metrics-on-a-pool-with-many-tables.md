---
id: CAS-633
title: Measure the cost of collecting CAS state metrics on a pool with many tables
status: To Do
assignee: []
created_date: '2026-12-13 22:18'
labels:
  - 'area:observability'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:plausible'
  - 'origin:review'
dependencies: []
priority: medium
type: enhancement
ordinal: 734000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Each asynchronous-metrics tick collects the CAS state metrics of every mounted pool. The state poll repeats the owning-disk lookup, `diskSnapshot` and `gcLiveState`, and `Pool/CasPool.cpp` calls `wedgedRefLaneCount`, which copies every current ref runtime under `ref_queue_mutex` and takes every `state_mutex` (`ContentAddressedMetadataStorage.cpp`, `src/Interpreters/ServerAsynchronousMetrics.cpp`). The work grows with the number of tables on the disk, and the locks are the ones the write path uses.

The effect is not measured. The stands of the observability evaluation had at most 600 tables, where the cost is invisible. The finding comes from reading code, not from an observation.

To do: a measurement, no product change.
- Stand with 10 000 and 50 000 tables on one CAS disk (local S3 emulator is enough).
- Time of one state collection; how long `ref_queue_mutex` and the `state_mutex` set are held; insert latency with collection on and off.
- From the figures decide: leave as is and document the cost, a light snapshot reused by both polls, counters maintained at the point of change, or a cache with a refresh interval. No code for any of them before the figures exist.

Source: final review of the observability branch, finding N3 (minor), `tmp/obs-eval/final-review/FINAL-REVIEW-astra-029401d4d2d5.md` (tree `029401d4d2d5`); the two reviewers disagreed (light snapshot versus leave). Owner decision 2026-12-13: measure after the observability PR, nothing in that PR.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Collection time and lock hold time are measured at 10 000 and 50 000 tables, with the tree SHA named
- [ ] #2 A written decision: leave, snapshot, maintained counters or cache, with the figures behind it
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
