---
id: CAS-319
title: Avoid redundant directory probes when loading part checksums
status: To Do
assignee: []
created_date: '2026-09-27 07:37'
updated_date: '2026-11-30 22:53'
labels:
  - 'user-impact:low'
  - 'area:upstream'
  - 'area:read-path'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:review'
  - 'upstream:not-found'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:1d'
  - 'stab-20261201:skipped'
dependencies: []
priority: medium
ordinal: 398000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Part loading performs a directory probe for every checksum entry.

**Example.** A part with many files causes many extra metadata lookups on restart.

**Goal.** Avoid the probe for ordinary filenames and preserve projection checks.

**Details.**
- The generic probe remains at `MergeTreeDataPartChecksum.cpp:69`.
  Since CAS-95.1, resolved CAS parts answer from their folder view (`ContentAddressedMetadataStorage.cpp:1787-1796`), so the historical per-file S3 LIST claim below no longer describes that case.

- Historical report: checkSize (src/Storages/MergeTree/MergeTreeDataPartChecksum.cpp:66-80) starts with 'if (storage.existsDirectory(name)) return;' (comment: 'This is a projection, no need to check its size') and is called from checkConsistencyBase for every entry of checksums.txt of every part at load (IMergeTreeDataPart.cpp:2646-2666).
  The only directory-shaped checksum entries are projections, and they are always written with the .proj suffix (MergedBlockOutputStream.cpp:224-229, DataPartsExchange.cpp:537-550); checkConsistencyBase already relies on that suffix to mark a projection broken (:2654-2660).
  So the directory probe per file duplicates what the name says: one stat per part file on a local disk, one metadata lookup per file on object-storage disks, and on a CAS disk one S3 LIST of the table's _files/ prefix per file (the restart storm of https://github.com/Altinity/ClickHouse/issues/2439: 77k LISTs in 3 minutes for 1,672 parts).

- Historical report: Proposed change: decide by name first, 'if (name.ends_with(".proj")) return;' (or probe existsDirectory only for such names), before any disk access.
  Upstream master already takes the same shape for gin files (isGinFile early return) ahead of the probe.
  Complementary to CAS-95.1 (the CAS-side PartFile shape, which also covers checkDataPart, load diagnostics and recursive part copy); with both, a restart never reaches a directory probe.
  Proposed by codex round 9 of spec 2026-09-26-cas-directory-probes-no-list-design.md (review_r9.md, 'Simpler alternatives').

- Historical report: Shape: a self-contained upstream PR to ClickHouse/ClickHouse with the motivation 'avoid one directory probe per part file at load on every disk', carried in the fork until merged.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Every source of a directory-shaped checksum entry is enumerated and shown to carry the .proj suffix (old part formats, CLEAR PROJECTION, fetched parts, projections in compact/wide parts)
- [ ] #2 checkSize decides by name before touching the disk; a stateless test with projections (load, fetch, broken projection marked as before) stays green
- [ ] #3 Upstream PR opened with the per-disk motivation; fork patch applied to antalya until it merges
- [ ] #4 On a CAS disk a restart with N parts issues no _files/ LIST from checkSize (measured with CASRootList, together with or independently of CAS-95.1)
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
2026-12-01, stabilization batch 3: not taken as a small fix. One line in an upstream file with no test that fails before; criterion 1's enumeration is not done and criterion 3 needs an upstream pull request first. Evidence: tmp/stab/batch-03/SPEC.md.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:25
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: src/Storages/MergeTree/MergeTreeDataPartChecksum.cpp:69 still starts with storage.existsDirectory(name) on this branch and in upstream master (same line :69); no .proj name check. Changes: none. Pointers stale: cited :66-80 matches (:69). Upstream: not-found.
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: the upstream optimization remains, but CAS-95.1 already removed the per-file LIST for resolved parts on both release lines.
Size: S (unchanged). Estimate: 6–8 h + CI.
Assessment: size S, estimate 6–8 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: rewrite the task: Frame the patch as removal of a redundant directory probe on regular filenames and treat the CAS restart budget as a regression check.
Finding: CAS-95.1 removed LISTs for resolved parts on both lines. The generic directory probe remains.
Remaining work: In `MergeTreeDataPartChecksum::checkSize`, gate the existing `existsDirectory` call on the `.proj` suffix. This preserves current handling of absent directories and suffix-looking files through the remaining file checks. Keep ordinary file existence and size errors, projection loading, on-disk layout, and all other callers intact.
Links: CAS-95.1 already delivers the resolved-part LIST fix. CAS-95 owns the end-to-end restart measurement, CAS-95.3 owns separate directory probes, and CAS-322 documents the earlier startup budget symptom. No implementation prerequisite.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-319
---
<!-- COMMENTS:END -->
