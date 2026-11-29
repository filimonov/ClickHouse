---
id: CAS-304
title: >-
  Run garbage collection once per pool when a cache wraps a CAS disk
status: To Do
assignee: []
created_date: '2026-09-26 12:54'
updated_date: '2026-11-22 00:59'
labels:
  - 'user-impact:medium'
  - 'area:gc'
  - 'area:observability'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - 'impact:operability'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:1d'
milestone: m-7
dependencies: []
references:
  - src/Interpreters/InterpreterSystemQuery.cpp
  - src/Disks/DiskObjectStorage/DiskObjectStorageCache.cpp
  - src/Storages/System/StorageSystemContentAddressedMounts.cpp
  - src/Interpreters/ServerAsynchronousMetrics.cpp
  - 'https://github.com/Altinity/ClickHouse/issues/2031'
documentation:
  - docs/en/sql-reference/statements/system.md
priority: medium
type: bug
ordinal: 383000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A cache disk and its underlying CAS disk can make one pool appear twice. The operator sees duplicate health signals and waits for two garbage collection (GC) rounds.

**Example.** `SYSTEM CAS GC RUN` without a disk name runs one round for each disk. An `otel.demo` round's global LIST alone took about 1575 s in audit F19.

**Goal.** Run one round and show one set of health signals per shared metadata storage. Use the base disk name consistently.

**Details.**
- `DiskObjectStorage::wrapWithCache` gives the cache disk the same CA metadata storage (`src/Disks/DiskObjectStorage/DiskObjectStorageCache.cpp:29-31`, since `3ed0e5f5030`). `ContentAddressedMetadataStorage::tryFromDisk` matches both disks.
- The no-disk branch of `InterpreterSystemQuery::runContentAddressedGcRun` iterates `getDisksMap` and runs a synchronous round for each match (`src/Interpreters/InterpreterSystemQuery.cpp:2676-2680`; formerly `src/Interpreters/InterpreterSystemQuery.cpp:2550-2560`). It returns two rows and the second round reclaims nothing useful.
- The same fan-out gives the cache disk its own `system.cas_mounts` rows (`src/Storages/System/StorageSystemContentAddressedMounts.cpp:122`) and `CASGC*_<disk>` asynchronous metrics (`src/Interpreters/ServerAsynchronousMetrics.cpp:381`). Alert sums double-count them.
- Deduplicate by metadata-storage identity, or skip cache layers using `getCacheLayersNames`. The code was identical on `antalya-26.6`. Decide how explicit cache-disk calls label their result.
- Provenance: issue #2031 'New this round' CAS-136 (absent from `docs/superpowers/cas/2031-triage.md`); 2031-triage CAS-136; verified 2026-09-26 against `cae9288ee65` (`cas-gc-rebuild`) and `8d62c314ec1` (`altinity/antalya-26.6`). Found by code reading, so formerly capped at Medium.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 With a cache disk configured over a CAS disk, `SYSTEM CAS GC RUN` without a disk name runs exactly one round and returns one row for that pool
- [ ] #2 `system.cas_mounts` and the `CASGC*` asynchronous metrics show the pool once, not once per cache layer
- [ ] #3 `SYSTEM CAS GC RUN <cache disk>` either runs the base disk's round or refuses with a message naming the base disk; the chosen behaviour is documented
- [ ] #4 An integration test with a `<type>cache</type>` disk over a CAS disk covers the three points above
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 Interpreters/InterpreterSystemQuery.cpp:2676-2686: no-disk branch loops getDisksMap and runs runGarbageCollectionRoundNow per tryFromDisk match, no dedup by metadata storage and no cache-layer skip. Changes: impact:operability. Pointers stale: InterpreterSystemQuery.cpp:2550-2560 (now :2676-2686).
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 5.5–8 h.
Assessment: size S, estimate 5.5–8 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Canonicalize each shared CAS metadata instance to its configured backing disk in the three operator surfaces.
Finding: One metadata instance backs both disks. The command and health surfaces duplicate it; the GC log already names the base.
Remaining work: Expose the configured backing name from CAS metadata and use one CAS-specific canonical selection for the no-name command, mount table and CAS metrics. Group by metadata instance on the same disk-map snapshot and use the backing name even when a wrapper sorts earlier. Keep explicit wrapper names accepted, with the result labeled by the base disk, and document the name contract in the SQL reference and monitoring pages.
Links: CAS-303 tracks audit CAS-136 and CAS-296.2 owns the wider SQL reference. CAS-1 and CAS-289.4 should use the same backing identity for health. CAS-24 can reuse the fixture and has independent cache invalidation work. No prerequisite.
Owner questions: 1. Should explicit alias calls return the base disk name for consistency with the GC log, or keep the requested alias for result compatibility?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-304
---
<!-- COMMENTS:END -->
