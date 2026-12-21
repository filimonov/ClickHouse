---
id: CAS-89
title: Design incremental GC snapshot runs
status: To Do
assignee: []
created_date: '2026-08-04'
updated_date: '2026-12-21 18:34'
labels:
  - 'user-impact:none'
  - 'area:gc'
  - 'risk:high'
  - 'touches:on-s3-format'
  - 'confidence:plausible'
  - 'needs:spec'
  - 'origin:otel-demo-audit'
  - 'origin:canary'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'complexity:large'
  - 'difficulty:high'
  - 'estimate:2w'
dependencies:
  - CAS-29.10
references:
  - CA/Gc/CasBlobInDegree.cpp
documentation:
  - docs/superpowers/reports/2026-09-25-otel-demo-cas-s3-budget-audit.md#f29
  - >-
    docs/superpowers/specs/2026-09-25-cas-gc-rounds-in-minutes-design.md#c4-not-in-c
priority: medium
type: design
ordinal: 124000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Design incremental runs for the GC snapshot.

**Why.** Each round rewrites the full run, increasing storage traffic as the pool grows.

**Goal.** Specify a compatible layout and measure when it pays off.

**Details.**
- Every round rewrites and re-reads the in-degree run, O(universe): 11-12 MiB per round on otel.demo, 125 MiB with a backlog,
1.0 to 2.6 GiB/day of snapshot writes (audit F29). It is the dominant remaining byte cost; streaming reads and
reference-parent runs are done, log-structured incremental runs are not. Stage C's short rounds pay it many more times per day,
and at 100M blobs it becomes the round's floor.
  Spec C4 defers a graduation-cursor variant.
A new run layout is an on-S3 format change: it needs a new format version and a compatibility path (decision-4).

- Provenance: BACKLOG/gc.md#gc-snapshot-log-structured-runs. Roadmap §2 GC 'Log-structured snapshot runs (later)'.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A spec gives the run layout, compaction rule, recovery and the format-version upgrade path, reviewed to no MAJOR
- [ ] #2 The spec states the per-round byte cost as a function of delta size and the measured break-even pool size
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
First recorded: 2026-08-04 (b4420fe512a, by 'gc-snapshot-log-structured-runs')

2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): open. Evidence: No spec on log-structured/incremental runs under `docs/superpowers/specs`; fold still rewrites full shard run. Left: Cost baseline, then a reviewed layout spec. Priority high -> medium: the main defect is fixed or has a workaround.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:25
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: no spec on log-structured / incremental in-degree runs in docs/superpowers/specs (ls | grep log-structured|incremental|in-degree: empty); the fold still rewrites the whole shard run each round (CasBlobInDegree.cpp:977, see CAS-88). Changes: none. Links: depends on CAS-29.10 (already stated); related CAS-88 (same run-rewrite cost). Would settle it: task text and the file listing only; not checked whether any worklog or report holds a draft design.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: XL -> L (label updated). Estimate: 7–10 d design.
Assessment: size XL -> L, estimate 7–10 d (bucket 2w), complexity high, risk high, certainty high.
Recommendation: schedule: Split the design into a current cost baseline and a reviewed versioned layout, with implementation estimated separately.
Finding: Pure carry skips quiet shards. Busy shards still rewrite fully and the adopted seal allows one run per shard.
Remaining work: Measure per-shard read/write bytes, changed keys, retired/pending rows, request count and fixed cost at matched cadence and retention. Compare today's full-shard baseline against bounded immutable delta levels with exact checksum-backed range/index lookups and against copy-on-write nonoverlapping ranges.
Links: CAS-29.10 sets pacing and compaction constraints for final measurement. Baseline instrumentation can start sooner.
Owner questions: 1. Which workload should set the primary crossover threshold, the current otel.demo workload or a separately specified larger target pool?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-89
---
<!-- COMMENTS:END -->
