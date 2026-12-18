---
id: CAS-64
title: "Avoid false namespace findings for loose mountpoint objects"
status: Done
assignee: []
created_date: '2026-07-30'
updated_date: '2026-11-22 01:00'
labels:
  - 'user-impact:none'
  - 'area:fsck'
  - 'area:formats'
  - 'risk:low'
  - 'confidence:solid'
  - 'needs:decision'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:obsolete'
  - 'deep-20261122:close-obsolete'
  - 'deep-20261122:certainty-high'
  - 'complexity:trivial'
  - 'difficulty:low'
  - 'estimate:1h'
milestone: m-7
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Formats/CasLayout.h
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Formats/CasLayout.cpp
priority: low
type: bug
ordinal: 78000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** The former layout could mistake a loose mountpoint object for a namespace file.

**Example.** A loose `roots/<srid>/_files/x` object was expected to produce `lifeless_keys` and block decommission.

**Goal.** Keep loose objects separate from namespace files.

**Details.**
- The previous claim below describes the old layout. The current namespace and loose-object trees are disjoint; decommission drains the loose tree separately.
- Historical task detail and provenance follow:

`Layout::mountpointObjectKey` (`CA/Formats/CasLayout.h:312-316`) checks only that the path is clean; the `_files` reservation is a comment
(`:310-311`), not a check. A loose object at `roots/<srid>/_files/x` satisfies `parseNamespaceFileKey`'s necessary condition, so `ca-decommission`
refuses fail-closed and `ca-fsck` posts a hard `lifeless_keys` finding against a key that is not damage. The direction is safe (refuse or report,
never delete), but a false hard finding trains operators to disbelieve hard findings.
Open choice: enforce the reservation in `mountpointObjectKey` (makes its comment true) or narrow the classifier.

Provenance: BACKLOG/operability-and-introspection.md#loose-mountpoint-object-as-corrupt-namespace-file; verified 2026-09-26 against 59494ebf366 (cas-gc-rebuild) and 0dbbd797792 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The choice is recorded in the task
- [ ] #2 A test with a loose object at `roots/<srid>/_files/x` shows either the write refused or no `lifeless_keys` finding and no decommission refusal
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
2026-11-30 review: closed, the namespace tree is `cas/ns/state/` while loose files are under `roots/` (Formats/CasLayout.h:191-192, 310-323, 363-369); decommission selects namespaces from the catalog and drains loose files separately (Tools/CasDecommission.cpp:346-356, 463-466).
First recorded: 2026-07-30 (d0f195fbaa7, by 'loose-mountpoint-object-as-corrupt-namespace-file')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 Formats/CasLayout.h:361-367 mountpointObjectKey checks only a clean relative path, no _files reservation. Changes: none. Pointers stale: CasLayout.h:312-316 is now :361-367.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> obsolete (high), CHANGED: the writer still accepts the path, but namespace files and loose files now live in disjoint trees and decommission selects namespaces from the catalog.
Size: S -> XS (label updated). Estimate: 15–30 min.
Assessment: size S -> XS, estimate 15–30 min (bucket 1h), complexity low, risk low, certainty high.
Recommendation: close as obsolete: Record the opaque-life layout as the resolution and keep the existing hard findings for malformed keys inside the namespace tree. (no obsolete status exists in this backlog: status unchanged, label only)
Finding: Fsck lists cas/ns, while loose files live in roots. Catalog-based decommission just drains the loose file under the victim claim.
Remaining work: Record the layout-based resolution for AC1. AC2's behavior is established by the call paths, while the exact combined case lacks a fixture. If a closure regression is required, seed `p/roots/victim/_files/x` in `gtest_cas_fsck.cpp` and assert zero `lifeless_keys`, then add the same key to a clean victim drain in `gtest_cas_decommission.cpp` and assert successful retirement and removal.
Links: No dependencies or unblocks. CAS-357 covers legacy mount-ID prefix ambiguity, a distinct issue in selecting the victim. No production fix for stabilization.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-64
---
<!-- COMMENTS:END -->
