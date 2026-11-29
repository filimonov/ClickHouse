---
id: CAS-105
title: "Measure a 256-partition insert after the publish change"
status: To Do
assignee: []
created_date: '2026-07-06'
updated_date: '2026-11-22 01:00'
labels:
  - 'user-impact:none'
  - 'area:write-path'
  - 'risk:low'
  - 'confidence:plausible'
  - 'needs:measurement'
  - 'origin:soak'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'estimate:2-3d'
milestone: m-2
dependencies:
  - CAS-176
references:
  - src/Storages/MergeTree/ReplicatedMergeTreeSink.cpp
documentation:
  - docs/superpowers/reports/2026-09-25-otel-demo-cas-s3-budget-audit.md
priority: low
type: research
ordinal: 143000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** A large partitioned insert can take several seconds while parts publish serially.

**Why.** S11 full recorded about 10 s for 256 partitions, or about 40 ms per part.

**Goal.** Measure the remaining cost and inform the stage-2 decision.

**Details.**
- The zero-`GET` common path shipped in PR 2831, commit `0aa837e942e`; it is no longer merely scheduled. The 40 ms figure is wall time divided by parts, not measured publish latency. Compare matched fresh pools and builds, including first parent `2b84369e24d`, with the S11 Wide `PARTITION BY bucket` distribution. Add intermediate builds if attributing individual gains. `CAS-287` and `CAS-77` can reuse the results.
- Historical record, as originally reported; current corrections are above:

A 256-partition INSERT took ~10 s (~40 ms per part), because each partition's part is published serially.
Concurrent per-partition commit (stage 2) is postponed by user decision (`DRAFT-2`); the zero-GET publish (decision-5, audit F31) cuts per-part latency and is scheduled.
Measure what is left after it before reopening stage 2.

Provenance: BACKLOG/performance.md#scale-findings [partitioned-INSERT O(partitions)]. Verified 2026-09-26 against dd0ed2f263a.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Record wall time and per-part publish latency for matched 256-partition `INSERT` runs before and after the zero-`GET` change.
- [ ] #2 Attach the result to the stage-2 draft as its go/no-go input.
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
First recorded: 2026-07-06 (4abf5b743ed, by 'partitioned-INSERT O')

Merged from u19b-soak (merge into CAS-105): From the soak ledger's partitioned-INSERT entry (2026-07-06, S11 full, 256 buckets): 4-5 INSERTs per minute. Fix direction recorded then: when the parts of one INSERT share a namespace, publish them in one combined flush; check whether the ref-lane combine window (CAS-287) already covers multi-partition INSERTs before reopening stage 2.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: the prerequisite landed (PR 2831, 0aa837e942e, ancestor of the checked branch; CAS-176 notes: no catalog/_ckpt/manifest read on a lone INSERT); no 256-partition measurement is recorded in the task or in docs/superpowers/reports. Changes: none. Links: related CAS-287 (ref-lane combine window); prerequisite CAS-176 is partly delivered, its 'no GET' part is merged. Pointers stale: AC1 asks for a 'before' number; the pre-2831 baseline must come from the 10 s / 40 ms-per-part figure in the description. Would settle it: the before/after wall time and per-part publish latency of a 256-partition INSERT on the post-2831 code (nothing recorded yet).
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 7–11 h + stand time.
Assessment: size S -> M, estimate 7–11 h (bucket 2-3d), complexity medium, risk low, certainty high.
Recommendation: schedule: Run a matched 256-partition comparison and attach the remaining serial publish cost to DRAFT-2.
Finding: Both sinks commit partitions serially. Warm appends are one PUT each, and July wall time divided by 256 is not publish timing.
Remaining work: Reuse S11's Wide `PARTITION BY bucket` distribution (`utils/ca-soak/scenarios/cards/s09_s11_mutations.py:550–560,581–604`) in a bounded insert-only fixture. Compare fresh pools on matched builds bracketing the generation-3 warm read removals (PR 2831 first parent `2b84369e24d` is a bundle-level baseline). If attributing the gain to individual changes, add intermediate builds.
Links: CAS-176's delivered warm common path is sufficient to start. CAS-176.4 and the remaining exception-path acceptance are independent. CAS-287 can reuse the measurements for multi-client combining. CAS-77 overlaps request budgets.
Owner questions: 1. What p95 wall-time budget for a warm 256-partition production-shaped insert should trigger DRAFT-2 review: an absolute latency target or a relative target against an agreed control?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-105
---
<!-- COMMENTS:END -->
