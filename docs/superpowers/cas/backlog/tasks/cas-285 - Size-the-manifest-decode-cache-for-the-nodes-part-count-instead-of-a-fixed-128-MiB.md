---
id: CAS-285
title: Size the manifest cache for the number of parts
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-12-21 18:34'
labels:
  - 'user-impact:medium'
  - 'area:read-path'
  - 'touches:settings'
  - 'confidence:solid'
  - 'needs:measurement'
  - 'origin:otel-demo-audit'
  - 'origin:canary'
  - 'theme:parity'
  - 'impact:cost'
  - 'impact:operability'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:2-3d'
milestone: m-2
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/ContentAddressedSettings.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasManifestReader.cpp
  - src/Common/CurrentMetrics.cpp
documentation:
  - docs/superpowers/reports/2026-09-25-otel-demo-cas-s3-budget-audit.md#f25
  - docs/superpowers/reports/2026-09-25-otel-demo-cas-s3-budget-audit.md#f9
  - docs/en/antalya/cas/configuration.md
priority: low
type: enhancement
ordinal: 357000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A fixed-size manifest cache can evict entries on nodes with many parts.

**Example.** A canary stayed at its 128 MiB limit for a week.

**Goal.** Measure cache effectiveness and choose a suitable size.

**Details.**
- On the canary `CASManifestDecodeCacheBytes` sat at its 128 MiB cap all week with 1.9-3.3k entries on a node with ~1,700 parts
of 7-17 KB manifests, plus the other replica's manifests read by GC (audit F25). Part-folder view rebuilds on merges (F9, 2.9 per merge)
come partly from this eviction.
Default: `manifest_decode_cache_bytes = 128ULL << 20` (`CA/ContentAddressedSettings.cpp:80`, `CA/Pool/CasPool.h:77`); the entry cap
16384 is hard-coded (`CA/Pool/CasManifestReader.cpp:40`).
The cache has no hit or miss counters, only the bytes and entries metrics (`src/Common/CurrentMetrics.cpp:236-237`), so its effect
cannot be read today.
Options: raise the default, or size it from the local part count with a floor and a ceiling.
Neighbours: CAS-22 (part-folder view weight), CAS-176.4 (seed the view after commit).

- Provenance: umbrella-roadmap.md section 2 bullet 'Manifest decode cache'; filed 2026-09-26 (user decision). Verified 2026-09-26 against c16a2589f56 (cas-gc-rebuild) and 8d62c314ec1 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The manifest decode cache counts hits, misses and evictions in `ProfileEvents`
- [ ] #2 On a node with the canary's part count the cache no longer sits at its cap, and the part-folder view misses per merge fall, measured before and after
- [ ] #3 The new default or sizing rule is documented in `configuration.md` with the memory it costs per 1,000 parts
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
First recorded: 2026-09-26 (filed during the Backlog.md migration; no earlier trace in docs/superpowers history)

Identifier trace: the earliest docs mention of `CasManifestReader` is 2026-07-15 (416c982b5d6); the finding itself has no record before this migration, so the creation date stays 2026-09-26.

2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): partly done. Evidence: AC1 met: `src/Common/ProfileEvents.cpp:891-893` `CASManifestDecodeCacheHits/Misses/Evictions`, used in `Pool/CasManifestReader.cpp:11-13`; documented in `docs/en/antalya/metrics_and_events.md:229-231`. AC2/AC3 not: `ContentAddressedSettings.cpp:89` default still `128ULL << 20`, `configuration.md:122` has no memory-per-1000-parts figure, no before/after measurement exists. Left: Measure on a canary-sized part count, choose default or sizing rule, document it. Priority high -> low: what is left is a measurement, a stand run, a test or diagnostics.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: ContentAddressedSettings.cpp:88 default still 128ULL << 20; no ManifestDecodeCache ProfileEvents in src/Common/ProfileEvents.cpp. Changes: impact:cost; impact:operability. Pointers stale: ContentAddressedSettings.cpp:80 now :88.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: the sizing and metrics work is valid, but its acceptance metric belongs to a different cache and current GC bypasses this cache.
Size: S -> M (label updated). Estimate: 1.75–2.75 d for measured budget.
Assessment: size S -> M, estimate 1.75–2.75 d (bucket 2-3d), complexity medium, risk low -> medium, certainty high.
Recommendation: rewrite the task: Instrument the decode cache and qualify a measured per-pool budget using manifest fetches and memory as the primary outcomes.
Finding: Decode eviction can add GETs to a view rebuild. It cannot cause that rebuild or explain current GC fold reads.
Remaining work: Count enabled lookups as hit/miss at `CasManifestReader::readManifestShared`; make disabled behavior explicit and count overflow evictions through a CAS-local `CacheBase::onEntryRemoval` override (`src/Common/CacheBase.h:81–95,434`, `src/Common/LRUCachePolicy.h:231–264`). Define oversized insertion explicitly so its immediate removal and any displaced residents are interpretable. Keep identity checks and error propagation.
Links: CAS-22 owns view weight and CAS-176.4 owns publish seeding. Coordinate measurements because either can change retained memory and GETs. Shares the parity objective of CAS-321.
Owner questions: 1. Should this deliver operator sizing guidance and a measured fixed default where justified (recommended), or commit to automatic per-pool resizing after attachment?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-285
---
<!-- COMMENTS:END -->
