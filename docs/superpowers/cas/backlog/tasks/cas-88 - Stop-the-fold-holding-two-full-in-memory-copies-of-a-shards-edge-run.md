---
id: CAS-88
title: Reduce peak memory while writing a GC shard run
status: Done
assignee: []
created_date: '2026-08-21'
updated_date: '2026-12-26 13:28'
labels:
  - 'user-impact:high'
  - 'area:gc'
  - 'complexity:medium'
  - 'risk:medium'
  - 'confidence:solid'
  - 'origin:issue'
  - 'origin:canary'
  - 'origin:2031-triage'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'estimate:1d'
dependencies:
  - CAS-29.1
references:
  - CA/Gc/CasBlobInDegree.cpp
  - docs/superpowers/cas/2031-triage.md#cas-035
documentation:
  - docs/superpowers/reports/2026-09-25-otel-demo-cas-s3-budget-audit.md#f29
priority: medium
type: enhancement
ordinal: 123000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** GC holds two full copies of a shard run in memory.

**Example.** A measured run reached 125 MiB, so the two copies alone could use about 250 MiB.

**Goal.** Keep one run plus a bounded buffer while preserving its bytes and checksum.

**Details.**
- `foldDeltasIntoGeneration` (`CA/Gc/CasBlobInDegree.cpp:358`) writes the whole shard run into a `WriteBufferFromOwnString`
(`:398`) and then copies it (`run_bytes = out.str()`, `:688`) for the checksum and `putDeterministicArtifact`. At the default
`gc_shards = 1` that is the whole pool twice; on otel.demo the run grew to 125 MiB per round with the backlog (audit F29).
Same O(pool)-per-round class as the snapshot rewrite.
  The old caveat "the enumeration cannot be skipped because the defer
signal comes from it" predates spec B1 and must be re-examined once B1 lands.

- Provenance: BACKLOG/gc.md#fold-edge-run-memory (2031-triage CAS-035). Verified 2026-09-26 against 59494ebf366 and 0dbbd797792.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Peak fold memory for one shard run is at most one run plus a bounded buffer, measured by a gtest or a MemoryTracker check
- [ ] #2 The run bytes and checksum are identical to today's for the same input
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
First recorded: 2026-08-21 (e811b3d68f4, by 'CAS-035')

2031-triage CAS-035: label added; LIST half is CAS-29.1.

2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): open. Evidence: `DB::WriteBufferFromOwnString out` (`Gc/CasBlobInDegree.cpp:522`) then `const String run_bytes = out.str();` (`:1160`) copied for checksum and `putDeterministicArtifact` (`:1164-1166`). Left: Bind by reference; pin bytes/checksum in a gtest; native bound is separate. Priority high -> medium: the main defect is fixed or has a workaround.

2026-12-23: code is on the local branch `fix/antalya-26.8/cas-backlog-tails` (99e27d1a0f56). The fold moves a finished shard run instead of copying it. The peak was measured in the release build only. The `CAS*` unit gate is green on 88cdde0aa2f3, release and ASan. Set Done after the merge.

2026-12-26: the code is in `antalya-26.8` since 2026-12-24: PR 3188 (https://github.com/Altinity/ClickHouse/pull/3188), merge commit `a92b39a03c1f`.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:24
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: Gc/CasBlobInDegree.cpp:480 WriteBufferFromOwnString out and :977 `const String run_bytes = out.str();` then checksum and putDeterministicArtifact (:981-983): the shard run is still built in a string buffer and copied. Changes: none. Links: depends on CAS-29.1 (already stated). Pointers stale: CasBlobInDegree.cpp:358/398/688 moved to :480/:977. Would settle it: not confirmed that WriteBufferFromOwnString::str() copies in this tree (it does in upstream); no memory measurement.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: M (unchanged). Estimate: 4–7 h first patch; 4–6 d for native bound.
Assessment: size M, estimate 4–7 h (bucket 1d), complexity medium, risk medium, certainty high.
Recommendation: stabilization PR: Remove the redundant reducer copy independently and track the stricter end-to-end memory bound as follow-up work.
Finding: The caller copies a string reference. Upload and conflict resolution can separately materialize the full body.
Remaining work: Bind the finalized string by const reference through checksum and synchronous create. Pin old wire bytes and checksum with a mixed marker multi-block fixture in `gtest_cas_blob_indegree.cpp`. The current deterministic and chunked tests compare executions of the same writer (:123–147,807–859), and the replay and divergence checks (:172–199) should still pass.
Links: Remove the CAS-29.1 dependency for the copy fix. It changes enumeration and a separate memory cost. CAS-89 overlaps on serialization and rewrite volume and can reuse the measurements.
Owner questions: 1. Should AC #1 cap output serialization memory alone, or peak through native upload and exact replay resolution?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-88
---
<!-- COMMENTS:END -->
