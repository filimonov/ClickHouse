---
id: CAS-25
title: Avoid repeated part-file lookups when opening a read
status: To Do
assignee: []
created_date: '2026-08-21'
updated_date: '2026-11-22 00:59'
labels:
  - 'user-impact:low'
  - 'area:read-path'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - 'theme:parity'
  - 'impact:cost'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:2-3d'
dependencies:
  - CAS-16
references:
  - src/Disks/DiskObjectStorage/DiskObjectStorage.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/ContentAddressedMetadataStorage.cpp
  - docs/superpowers/cas/2031-triage.md#cas-118
priority: low
type: enhancement
ordinal: 31000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Opening a part file repeats in-memory path routing and view lookups. This adds CPU and lock traffic.

**Example.** A blob open resolves the path twice. A marks size check can add another lookup.

**Goal.** Derive the route and view once per open and reuse the result.

**Details.**
- `DiskObjectStorage::prepareRead` calls `prepareInManifestRead` and then `getBlobViewPlan`. The old `src/Disks/DiskObjectStorage/DiskObjectStorage.cpp:812` and `:826-829` pointers are now `:896-898`. File size is resolved separately.
- The original estimate was up to three parses, routes and view lookups per open. Blob open resolves twice; inline open resolves once. Marks add a size lookup; wide data size comes from checksums. Repeats hit a warm in-memory cache and do not add object-store requests.
- Pass one view and route to both callees. Schedule after request-count work in `CAS-16`. F31/`CAS-176` view seeding reduces rebuilds, not per-open derivation. `CAS-321.7` covers measurement.
- Provenance: `BACKLOG/performance.md#read-path-repeated-view-lookup-per-open` (2031-triage `CAS-118`). Verified 2026-09-26 against `aefe80eba98` and `0dbbd797792`.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A counter or gtest verifies one path parse and one view lookup per part-file open.
- [ ] #2 The CA stateless suite shows unchanged read results.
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
First recorded: 2026-08-21 (b9a1774ba4e, by 'read-path-repeated-view-lookup-per-open')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:26
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: cas-pr1 src/Disks/DiskObjectStorage/DiskObjectStorage.cpp:896-898 still calls prepareInManifestRead(path, ...) and then getBlobViewPlan(path) as two separate path-taking calls. Changes: removed non-label 'CAS-16'; label 'src/Disks/DiskObjectStorage/DiskObjectStorage.cpp' moved to references; removed non-label '>-'; label 'docs/superpowers/cas/2031-triage.md#cas-118' moved to references; impact:cost. Links: depends on CAS-16 per its dependencies field. Pointers stale: DiskObjectStorage.cpp:812 and :826-829 are now :896-898. Would settle it: Did not count path parses and view lookups inside the two callees to confirm the repeat still happens..
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 11–17 h + CI.
Assessment: size S -> M, estimate 11–17 h (bucket 2-3d), complexity medium, risk low -> medium, certainty high.
Recommendation: schedule: Consolidate committed CAS read planning and use the same plan for marks size validation.
Finding: Blob open resolves twice, inline once. Marks add a separate size lookup; wide data size comes from checksums.
Remaining work: Replace the two read-only exchange calls with a CAS plan for memory bytes, a blob window or a loose object. In `ContentAddressedMetadataStorage`, classify once, retain one paired pool/facade snapshot (`:1220–1239`), route once and dispatch from a single entry. Keep missing part entries typed and preserve table verbatim and loose-file handling, as well as probe semantics if extending `readFileIfExists`.
Links: CAS-16 is a scheduling dependency for benchmarking priorities. Request reduction and F31/CAS-176 view seeding are separate implementation work. CAS-321.7 is the related stage-5 measurement.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-25
---
<!-- COMMENTS:END -->
