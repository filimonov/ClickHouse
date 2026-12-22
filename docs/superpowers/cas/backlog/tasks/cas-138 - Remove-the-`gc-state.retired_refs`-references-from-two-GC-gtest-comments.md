---
id: CAS-138
title: Correct obsolete garbage collection test comments
status: Done
assignee: []
created_date: '2026-08-04'
updated_date: '2026-12-22 12:04'
labels:
  - 'user-impact:none'
  - 'area:testing'
  - 'area:gc'
  - 'complexity:trivial'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - quick-win
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:1h'
dependencies: []
references:
  - src/Disks/tests/gtest_cas_gc_ack_floor.cpp
  - src/Disks/tests/gtest_cas_gc_round_defer.cpp
priority: low
type: chore
ordinal: 180000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Two test comments refer to a deleted garbage collection structure.

**Why.** The comments still mention `retired_refs` after the `RetiredSet` family was removed.

**Goal.** Describe the current fixture inputs.

**Details.**
- Current correction: the first comment is at `gtest_cas_gc_ack_floor.cpp:82`, and the second is at `gtest_cas_gc_round_defer.cpp:495`. The historical `CasFsck.cpp:827` note is absent; the current expected result is zero hits.
- `retired_refs` was deleted with the `RetiredSet` family in `37813b4ea75` (retired-in-snapshot T7). Two test comments still describe lookups through it: `src/Disks/tests/gtest_cas_gc_ack_floor.cpp:88` and `src/Disks/tests/gtest_cas_gc_round_defer.cpp:494`.

- Provenance: residue found while verifying BACKLOG/gc.md [retired-refs-map-staleness] (dropped as obsolete). Verified 2026-09-26 against d4be7f7045a and 0dbbd797792.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `git grep retired_refs -- src` returns no hits; the old exception was the historical note at `CasFsck.cpp:827`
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
First recorded: 2026-08-04 (f08734d17df, by 'retired-refs-map-staleness')

2026-12-01: done in the stabilization branch work/antalya-26.8/cas-stabilization-small-clean, commit 602aa7392947; not pushed yet. Spec and reviews: tmp/stab/batch-04/.

The change is in draft pull request https://github.com/Altinity/ClickHouse/pull/3167 as commit `1e9077e64598` (source commit `6849ca3216b3` on the local branch `work/antalya-26.8/cas-stabilization-small-2` never reached `antalya-26.8`). Set Done when that pull request merges.

2026-12-19: the history of pull request 3167 was rebuilt into 41 commits (head `0154d3bbd588`); the commit hash above no longer exists on the branch. The change itself is unchanged: find it in the pull request by its subject.

2026-12-22: pull request https://github.com/Altinity/ClickHouse/pull/3167 merged into `antalya-26.8` as `6501593e0a74` (2026-12-22 06:24 UTC). Done.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: grep retired_refs src (cas-pr1): gtest_cas_gc_round_defer.cpp:494 and gtest_cas_gc_ack_floor.cpp:82 still mention it; no other hit.. Changes: label quick-win. Pointers stale: gtest_cas_gc_ack_floor.cpp:88 is now :82. CasFsck.cpp:827 historical note no longer exists, so AC#1 now means zero hits..
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: XS (unchanged). Estimate: 25–40 min + CI.
Assessment: size XS, estimate 25–40 min (bucket 1h), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Correct both fixture comments to describe their existing fold-seal and walk-plan inputs.
Finding: Two stale comments remain. The fixture reads adopted runs, and deferral uses the seal summary and ref-life walk plan.
Remaining work: Describe `currentEntryFor` as a shard-0 lookup of condemned rows from the adopted fold seal's runs. Describe `IdleRoundDefersUnderShardedGc` as idle deferral with no due entries in the adopted summary and no changed ref-life rows in the walk plan. Keep it comment-only. No new tests or user docs are needed. Confirm zero hits under `src` on the intent branch and only the historical fsck note on a release port.
Links: No prerequisite, dependent or same-fix task found. Suitable for a small stabilization commit.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-138
---
<!-- COMMENTS:END -->
