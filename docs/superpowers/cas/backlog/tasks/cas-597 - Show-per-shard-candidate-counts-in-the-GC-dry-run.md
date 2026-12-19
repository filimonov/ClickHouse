---
id: CAS-597
title: Show per-shard candidate counts in the GC dry run
status: Done
assignee: []
created_date: '2026-11-30 21:59'
updated_date: '2026-12-19 00:15'
labels:
  - 'area:gc'
  - 'risk:low'
  - 'complexity:small'
  - 'user-impact:low'
dependencies: []
priority: low
ordinal: 702000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** `cas-gc-dryrun` prints one pool-wide `preview_deletes=N`. Print a candidate count for each GC shard too.

**Why.** On a pool with several GC shards an operator cannot see which shard holds the backlog.

**Goal.** One count per shard in the output, statuses unchanged.

**Details.**
- Split from CAS-143 on 2026-12-01 (CAS-143 keeps the help text and the status checks).
- Needs a per-shard field in `DeletePreview` and a new output line.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `cas-gc-dryrun` prints a candidate count for each GC shard and keeps the statuses
- [ ] #2 A gtest on a pool with two GC shards checks the printed counts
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
2026-12-01: done in the stabilization branch work/antalya-26.8/cas-stabilization-small-clean, commit 1d4c01fd4291; not pushed yet. Spec and reviews: tmp/stab/batch-06/.

The base help already has the per-shard `blobs_previewed` line (`CommandCaGcDryRun.cpp:31`). Source commit `e5b4d7cea768` on the local branch `work/antalya-26.8/cas-stabilization-small-2` was not taken into https://github.com/Altinity/ClickHouse/pull/3167.
<!-- SECTION:NOTES:END -->
