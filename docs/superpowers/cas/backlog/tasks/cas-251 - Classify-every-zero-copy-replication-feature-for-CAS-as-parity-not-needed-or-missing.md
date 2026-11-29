---
id: CAS-251
title: Map zero-copy replication features to CAS
status: To Do
assignee: []
created_date: '2026-09-03'
updated_date: '2026-11-22 00:58'
labels:
  - 'user-impact:none'
  - 'area:replication'
  - 'complexity:medium'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'estimate:2-3d'
dependencies: []
references:
  - src/Storages/MergeTree/MergeTreePartsMover.cpp
  - src/Storages/StorageReplicatedMergeTree.cpp
  - src/Storages/MergeTree/DataPartsExchange.cpp
  - tests/integration/test_cas_replicated_relink/test.py
priority: medium
type: research
ordinal: 316000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** List every zero-copy replication feature and classify its CAS support.

**Why.** The unlisted paths may hide gaps in CAS replication.

**Goal.** Give each site a supported, unnecessary, or missing verdict with evidence.

**Details.**
- CAS keeps `supportZeroCopyReplication()` false by design (`src/Disks/DiskObjectStorage/DiskObjectStorage.h:54-58`), so every MergeTree path behind it silently takes the non-zero-copy branch on a CA disk. Nobody has listed which of those paths CAS already covers by construction and which it lacks. Scope: every site behind `allow_remote_fs_zero_copy_replication`, `supportZeroCopyReplication`, the `*SharedData*` family, `tryToFetchIfShared`, `remote_fs_metadata` and the ten `*zero_copy*` MergeTree settings. Known parity: metadata-only fetch (relink), same-pool `ATTACH`/`REPLACE PARTITION` (`05025_cas_attach_partition_cross_disk`), queue-clone relink (`test_cas_replicated_relink`), the three `disable_*_for_zero_copy_replication` guards (`05024_cas_freeze`). Known missing, already filed: one replica merges while others relink (CAS-103), `MOVE` relink (`move-to-ca-relink-from-replica`). The prerequisite forced-relink-on-fetch design landed (`b794a1517dd`).
- Provenance: BACKLOG/replication.md#zero-copy-parity-audit; verified 2026-09-26 against 8b87aa15d21 (cas-gc-rebuild) and 8d62c314ec1 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A table with one row per site lists the verdict (parity / not needed / missing) and the code or test that proves it
- [ ] #2 Every `missing` verdict not already filed has its own backlog task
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
First recorded: 2026-09-03 (9be5befc3ec, by 'zero-copy-parity-audit')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: docs/en/antalya/cas has no parity table (zero-copy named only in roadmap.md, index.md, design-history.md); AC1 table absent. Changes: none. Would settle it: a table with one row per site is not found; location outside docs/en/antalya/cas not searched.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: M (unchanged). Estimate: 2–3 d.
Assessment: size M, estimate 2–3 d (bucket 2-3d), complexity medium, risk low, certainty high.
Recommendation: schedule: Finish the per-call-site inventory before choosing CAS-specific coordination or filing new feature gaps.
Finding: Fetch and ownership have CAS paths. Peer MOVE and mutation coordination differ, and the per-site matrix is open.
Remaining work: Write the version-pinned matrix with one row per call site and one per setting, including helper callers such as `getSharedDataReplica`, drop/cleanup, copy identity, export, and backup. Record the test oracle and release applicability per row. Link confirmed move and merge gaps to existing work, then search open tasks before filing any remaining mutation, backup or holder-visibility gap.
Links: Forced relink behavior is already present. Unblocks the scope decision on CAS-103. CAS-273 covers peer-assisted MOVE, CAS-274 covers the local same-pool MOVE, and CAS-111 covers the separate forced-copy setting.
Owner questions: 1. Which branch scope should the matrix promise, intent HEAD with a 26.6 compatibility appendix or separate full inventories for both Antalya lines?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-251
---
<!-- COMMENTS:END -->
