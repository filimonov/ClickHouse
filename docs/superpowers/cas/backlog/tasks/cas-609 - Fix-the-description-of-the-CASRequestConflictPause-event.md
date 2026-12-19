---
id: CAS-609
title: Fix the description of the CASRequestConflictPause event
status: Done
assignee: []
created_date: '2026-12-01 04:06'
updated_date: '2026-12-19 00:15'
labels:
  - 'area:observability'
  - 'risk:low'
  - 'difficulty:low'
  - 'stab-20261201:batch-5'
dependencies: []
priority: low
type: docs
ordinal: 714000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
The description of `CASRequestConflictPause` says the pause is a "flat jitter instead of a growing backoff". Under default pacing the pause grows with the run of consecutive clean losses, up to a cap, and the first loss has zero pause and is not counted. A spaced policy uses the remaining jittered spacing instead. Rewrite the description in `src/Common/ProfileEvents.cpp` and the row in `docs/en/antalya/metrics_and_events.md` to say so, with the same text in both, and scope the counter to a lost race whose inner write had no ambiguous attempt.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `git grep -n "flat jitter" -- src docs` finds nothing.
- [ ] #2 The `description` of the `CASRequestConflictPause` row in `src/Common/ProfileEvents.cpp` and the same row in `docs/en/antalya/metrics_and_events.md` carry this text, byte for byte: `Number of admitted, positive-length pauses scheduled after a lost read-modify-write race whose inner write had no ambiguous attempt. With default pacing, the first clean loss in a run has zero pause when retried. Later pauses use a growing base capped before jitter is added. An attempt-spacing policy uses the remaining jittered spacing instead.`
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->

## Implementation Notes

<!-- SECTION:NOTES:BEGIN -->
2026-12-01: done in the stabilization branch work/antalya-26.8/cas-stabilization-small-clean, commit ac8530c9e631; not pushed yet. Spec and reviews: tmp/stab/batch-05/.

The `CASRequestConflictPause` event was removed by PR 3122. Source commit `38e4f6a55ca8` on the local branch `work/antalya-26.8/cas-stabilization-small-2` was not taken into https://github.com/Altinity/ClickHouse/pull/3167.
<!-- SECTION:NOTES:END -->
