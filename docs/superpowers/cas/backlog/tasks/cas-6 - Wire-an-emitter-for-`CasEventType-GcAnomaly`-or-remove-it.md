---
id: CAS-6
title: Resolve the unused GC anomaly event name
status: Done
assignee: []
created_date: '2026-08-04'
updated_date: '2026-12-19 00:14'
labels:
  - 'user-impact:low'
  - 'area:observability'
  - 'area:gc'
  - 'complexity:trivial'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:review'
  - 'impact:operability'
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
milestone: m-7
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Primitives/CasEvent.h
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Primitives/CasEvent.cpp
priority: low
type: chore
ordinal: 12000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** The GC anomaly event name has no producer. An operator looking for those events could find none even when anomalies occur.

**Example.** `system.cas_log` never receives a `gc_anomaly` row from the current implementation.

**Goal.** Either emit and test the event or remove its unused name. Keep the existing anomaly counts available.

**Details.**
- Current `cas-pr1` references are `CA/Primitives/CasEvent.h:30` and `CA/Primitives/CasEvent.cpp:49`; no emitter was found under `src/`.
- `GcAnomaly` exists only in `CA/Primitives/CasEvent.h:29` and its string mapping `CasEvent.cpp:46` on both branches; no call
site constructs one. A reader of `system.cas_log` looking for anomaly rows will never find any, which is the trap S16 fell
into with `BlobReuseResurrect`. GC anomalies (fold clamps) are already counted in `cas_gc_log.anomalies`, so emitting one row
per anomaly is optional. Decide which, then make the vocabulary honest.
- Provenance: BACKLOG/operability-and-introspection.md#gc-anomaly-never-emitted (deep-verification batch-006); verified 2026-09-26 against aefe80eba98 (cas-gc-rebuild) and 0dbbd797792 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Either every GC anomaly produces a `gc_anomaly` row in `system.cas_log`, covered by a test, or the enum member and its mapping are gone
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
First recorded: 2026-08-04 (967849c785b, by 'gc-anomaly-never-emitted')

2026-12-01: done in the stabilization branch work/antalya-26.8/cas-stabilization-small-clean, commit 640061b28a97; not pushed yet. Spec and reviews: tmp/stab/batch-02/.

The `GcAnomaly` event name was removed by `c5c154e06fd0` (PR 3122). Source commit `60ab2d8f602d` on the local branch `work/antalya-26.8/cas-stabilization-small-2` was not taken into https://github.com/Altinity/ClickHouse/pull/3167.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 grep GcAnomaly in src: only CasEvent.h:30 and CasEvent.cpp:49, no emitter. Changes: impact:operability; label quick-win. Pointers stale: CasEvent.h:29 is :30, CasEvent.cpp:46 is :49.
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: XS (unchanged). Estimate: 25–40 min + gates.
Assessment: size XS, estimate 25–40 min (bucket 1h), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Remove the unused event name and its stale comment in one small commit.
Finding: Both release refs and HEAD have only the unused enum and mapping. Round counts and hold details use other events.
Remaining work: Delete the member and its attached comment in `CasEvent.h` and the corresponding switch arm in `CasEvent.cpp`; that fulfills the removal arm of AC1. Verify the spelling is absent from tracked sources and that surviving string mappings remain identical. Use the existing CAS gtest and ASan gates, including the clamp coverage in `src/Disks/tests/gtest_cas_gc_rebuild.cpp:669–706`. Removal needs no new test fixture.
Links: No hard dependencies or unblocks. CAS-8 shares the event payload header, so land separately or coordinate adjacent edits.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-6
---
<!-- COMMENTS:END -->
