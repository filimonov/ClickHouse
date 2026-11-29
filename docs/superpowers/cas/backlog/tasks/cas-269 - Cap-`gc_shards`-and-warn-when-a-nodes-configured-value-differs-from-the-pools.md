---
id: CAS-269
title: Limit GC shard counts and warn about ignored settings
status: To Do
assignee: []
created_date: '2026-08-21'
updated_date: '2026-11-22 01:01'
labels:
  - 'user-impact:medium'
  - 'area:gc'
  - 'area:formats'
  - 'touches:settings'
  - 'confidence:solid'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:owner-decision'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:2-3d'
milestone: m-7
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/ContentAddressedSettings.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasPool.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasPoolMeta.cpp
priority: low
type: enhancement
ordinal: 334000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** An excessive GC shard count can exhaust resources, and a changed local setting may be silently ignored.

**Example.** An operator changes `<gc_shards>` on an existing pool; the pool value silently replaces it.

**Goal.** Choose a supported limit and warn when a configured value differs from the pool value.

**Details.**
- Current review: Pool/CasPoolMeta.cpp:156 checks only zero; Pool/CasPool.cpp:633,679,1151 overwrites the local value.
- Historical account and provenance (the earlier line numbers and claims reflect the recorded review):
  - `gc_shards` is checked for `!= 0` at the setting (`CA/ContentAddressedSettings.cpp:62`, `:231-236`), at pool-meta creation (`CA/Pool/CasPoolMeta.cpp:112-113`) and at decode, never for an upper bound, while it sizes per-round vectors.
  - A typo at pool creation or a planted `_pool_meta` makes every GC round die in allocation.
  - Fails closed; no corruption.
  - Pool authority is the design, but `Pool::open`/`openForDecommission` overwrite the configured value with no signal (`CA/Pool/CasPool.cpp:540`, `:959`), so an operator who edits `<gc_shards>` on an existing pool sees nothing.
  - Provenance: BACKLOG/formats-and-storage.md [gc-shards-no-upper-bound] and #gc-shards-config-override-silent; verified 2026-09-26 against 8b87aa15d21 (cas-gc-rebuild) and 8d62c314ec1 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The setting and `decodePoolMeta` refuse a `gc_shards` above a documented ceiling
- [ ] #2 Opening a pool whose `gc_shards` differs from the configured value logs one WARNING naming both values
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
- First recorded: 2026-08-21 (bab19a3de54, by 'gc-shards-config-override-silent')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:19
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 ContentAddressedSettings.cpp:262 and Pool/CasPoolMeta.cpp:156 check only gc_shards == 0, no ceiling; Pool/CasPool.cpp:632 and :678 assign config.gc_shards = meta.gc_shards with no warning. Changes: none. Pointers stale: ContentAddressedSettings.cpp:62/:231-236 (now :67/:262); CasPoolMeta.cpp:112-113 (now :156); CasPool.cpp:540/:959 (now :632/:678/:1150).
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 10–17 h + CI.
Assessment: size S -> M, estimate 10–17 h (bucket 2-3d), complexity medium, risk low -> medium, certainty high.
Recommendation: needs owner decision: Agree on a supported ceiling and handling for existing pools above it before tightening admission.
Finding: The pool silently overrides local shards. High counts also consume seal capacity. A compatible ceiling needs a census.
Remaining work: Set one named ceiling based on supported pool inventory, fold/rebuild overhead and per-shard seal reservation, including remaining namespace capacity. Reuse one range validator at settings parse, direct pool-config admission before probe or catalog writes, and pool-meta encode/decode. Use input and persisted-data error codes appropriate to each boundary.
Links: CAS-297 owns the default inventory, CAS-66 owns reload handling, and CAS-90 may change future per-shard costs. No implementation prerequisite once supported counts are known. The warning and docs alone are suitable for one stabilization commit.
Owner questions: 1. Which shard counts are deployed or supported, and should pools above the chosen ceiling need an offline compatibility procedure before release, or can the upgrade refuse them outright after a census?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-269
---
<!-- COMMENTS:END -->
