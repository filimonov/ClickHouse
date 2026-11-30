---
id: CAS-139
title: Show manifest bodies missing from the catalog
status: To Do
assignee: []
created_date: '2026-07-13'
updated_date: '2026-11-30 21:06'
labels:
  - 'user-impact:low'
  - 'area:fsck'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'estimate:1d'
  - 'stab-20261201:skipped'
milestone: m-7
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Tools/CasFsck.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasPool.cpp
priority: medium
type: bug
ordinal: 181000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** The checker can omit leftover manifest objects whose namespace has no catalog row.

**Example.** A deleted catalog row can leave a manifest body absent from the report and byte counts.

**Goal.** Discover and report manifest debris independently of catalog namespace enumeration.

**Details.**
- Historical task detail and provenance follow:

fsck's manifest-debris pass lists `manifests/<ns>/` only for namespaces returned by `Pool::listNamespaces`
(`src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Tools/CasFsck.cpp:1093-1122`). That function derives namespaces
from the catalog alone (`Pool/CasPool.cpp:1875-1903`). A namespace whose catalog row is gone but whose manifest bodies remain
is never listed. Its bodies appear in no fsck class and no byte count, so fsck under-reports exactly the debris GC's
orphan sweep and the janitor are meant to reclaim.

Provenance: BACKLOG/gc.md#gc-observability [fsck oracle gaps]. Sibling fsck blind spot for `gc/gen/` is CAS-34. Verified 2026-09-26 against d4be7f7045a and 0dbbd797792 (CasFsck.cpp identical).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 fsck lists the `manifests/` root, attributes every body to a catalog life or reports it as lifeless debris with count and bytes
- [ ] #2 A gtest deletes a namespace's catalog row, leaves one manifest body, and sees it in the fsck report
- [ ] #3 The summary (non-detail) path gains no per-namespace request; the added LIST is paged and deadline-checked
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
First recorded: 2026-07-13 (45a6c8ee2b6, by 'fsck oracle gaps')

2026-12-01, stabilization batch 1: not taken as a small fix. Changes report semantics and the SQL schema (40 to 80 lines); several stateless tests assert fsck_unreachable 0. Evidence: tmp/stab/batch-01/DOSSIER.md.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: cas-pr1 CasFsck.cpp:1726 manifest-debris pass still iterates store.listNamespaces(namespace_prefix). Changes: none. Pointers stale: CasFsck.cpp:1093-1122 is now about :1726. Would settle it: whether Pool::listNamespaces still derives namespaces from the catalog alone.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 6–8 h + CI.
Assessment: size S, estimate 6–8 h (bucket 1d), complexity medium, risk low, certainty high.
Recommendation: stabilization PR: Replace full-scan manifest-debris discovery with a deadline-bound physical root walk and add an advisory rowless count and byte total.
Finding: Catalog-only enumeration misses rowless manifests. They can be active staging, so report their observed bytes as advisory.
Remaining work: Replace the full-scan terminal pass in `runFsckImpl` with one paged scan of `Layout::casManifestsPrefix` using the existing bounded LIST pattern at `Tools/CasFsck.cpp:50–95`. Parse keys with `Layout::parseManifestKey`, keep the committed-owner exclusion and existing advisory treatment of known-name unowned bodies, and join observed names against one post-list catalog cut under the same tool deadline.
Links: No prerequisite. CAS-34 is the separate `gc/gen/` inventory gap. CAS-358's sweep optimization does not fix FSCK. CAS-55 owns whole-tool deadline propagation; bound the new requests here.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-139
---
<!-- COMMENTS:END -->
