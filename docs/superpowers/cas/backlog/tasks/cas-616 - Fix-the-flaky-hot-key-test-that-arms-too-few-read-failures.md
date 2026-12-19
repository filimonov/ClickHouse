---
id: CAS-616
title: Fix the flaky hot-key test that arms too few read failures
status: Done
assignee: []
created_date: '2026-12-01 05:26'
updated_date: '2026-12-19 00:15'
labels:
  - 'area:testing'
  - 'risk:low'
  - 'difficulty:low'
  - 'stab-20261201:batch-6'
dependencies: []
priority: medium
ordinal: 721000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
The unit test `CASHotKeys.ABaseReadThatFailsGivesUpAsReadModifyWriteDoes` fails about once in 700 runs at `gtest_cas_hot_keys.cpp:324`: the lane's result is `Committed` where the test expects `GaveUp`.

Why: the test arms 64 read failures and expects the read loop to reach its 120000 ms window first. Time is virtual and moves only by the engine's pauses, and each pause is a random draw from `Retry::backoff` (full jitter up to 5000 ms). When the first 63 draws sum to less than the window, the 65th read finds no armed failure and succeeds.

Example: 4 failures in 3000 repeats of the single test on an ASan build; 1 failure in a 300-repeat of `CASHotKeys.*` on a release build; one failure in a full unit gate run.

The product code is correct. Fix the test: arm far more failures than the window can consume (for example 4096), once, before both submits. Analysis: tmp/stab/batch-06/FLAKE-hotkeys.md.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The test arms enough read failures that the jittered pauses cannot outlast them within the request window; the comment says why the number is enough.
- [ ] #2 `--gtest_repeat=20000` of `CASHotKeys.ABaseReadThatFailsGivesUpAsReadModifyWriteDoes` passes with no failure on the release build.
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
2026-12-01: done in the stabilization branch work/antalya-26.8/cas-stabilization-small-clean, commit b6fed91dd5c3; not pushed yet. Spec and reviews: tmp/stab/batch-06/.

Superseded: base commit `be9b4ce5fafe` (2026-12-16) arms 1000 read failures, more than the source commit's 256; the test passed 300 of 300 runs. Source commit `becd37dbdf99` on the local branch `work/antalya-26.8/cas-stabilization-small-2` was not taken into https://github.com/Altinity/ClickHouse/pull/3167.
<!-- SECTION:NOTES:END -->
