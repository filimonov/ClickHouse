---
id: CAS-452
title: Count hits and misses of the CAS manifest decode cache
status: Done
assignee: []
created_date: '2026-11-11 12:59'
updated_date: '2026-12-19 00:14'
labels:
  - 'user-impact:low'
  - 'area:observability'
  - 'area:read-path'
  - 'touches:settings'
  - 'complexity:small'
  - 'impact:operability'
  - 'impact:cost'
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
  - 'risk:low'
  - 'estimate:1d'
dependencies: []
priority: low
type: enhancement
ordinal: 556000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Operators cannot tell whether a larger manifest decode cache would save object-store requests. The cache has no hit, miss, or eviction counters.

**Example.** On `otel.demo`, the cache was at its 128 MiB budget, but its reuse was unknown.

**Goal.** Measure cache reuse and use a day of data to assess the default.

**Details.**
- On 2026-11-11, `otel.demo` running 26.6.8 had `CASManifestDecodeCacheBytes` 134003276 and 2204 entries, about 61 KB each. The setting is `cas_manifest_decode_cache_bytes`.
- The indirect signals were `CASPartFolderViewMisses` 663590 and `CASPartFolderManifestGets` 663260, representing the first read of each new part. View misses cannot measure decode reuse.
- `CAS-297` lists the default as doubtful (audit F25); its defaults review could neither confirm nor reject it. Report: `docs/superpowers/reports/2026-11-11-cas-defaults-review.md` (branch `cas-297-defaults-review`).
- Count enabled lookups at `readManifestShared`, including misses before I/O even if validation throws. Coordinate with `CAS-285` and `CAS-2`.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Document ProfileEvents for decode-cache hits, misses and evictions.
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
2026-12-01: criterion 2 (one day of otel.demo data and the decision on the 128 MiB default) moved to CAS-595. This task is now the counters only.

2026-12-01: done in the stabilization branch work/antalya-26.8/cas-stabilization-small-clean, commit 3d370e4e7477 ("Count manifest decode cache hits, misses and evictions"); not pushed yet. Spec and reviews: tmp/stab/batch-01/.

The base has the manifest decode cache counters at `ProfileEvents.cpp:891-893`. Source commit `5894b84672a2` on the local branch `work/antalya-26.8/cas-stabilization-small-2` was not taken into https://github.com/Altinity/ClickHouse/pull/3167.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:25
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1: the decode cache exists (Pool/CasManifestReader.cpp, ContentAddressedSettings.cpp) and grep of src/Common/ProfileEvents.cpp for CAS*Decode* events finds no hit, miss or eviction counter. Changes: size unset -> small (S): three counters at the cache, docs line and a gtest; impact:operability; impact:cost; label quick-win. Size: S.
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 5–8 h + canary day.
Assessment: size S, estimate 5–8 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Ship the counters and their semantics as one commit, then use the canary data to decide the budget under CAS-297 and CAS-285.
Finding: Reader lacks decode counters. LRU already exposes per-victim callbacks, and view misses cannot measure decode reuse.
Remaining work: Register three events in `ProfileEvents.cpp`. Count each enabled lookup at the existing `readManifestShared` probe, counting misses before I/O even when validation later throws.
Links: No implementation dependency. Supplies CAS-285 AC1 and the evidence for CAS-297. Coordinate event ownership and reader documentation with CAS-2. CAS-285's view-miss target needs revision if it is intended to measure decode-cache benefit.
Owner questions: 1. What warrants a higher default on the target release, a material reduction in manifest-body GETs within a fixed memory allowance or a fixed hit-rate target?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-452
---
<!-- COMMENTS:END -->
