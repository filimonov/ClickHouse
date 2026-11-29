---
id: CAS-255
title: "Fail closed when stored transaction metadata disappears"
status: To Do
assignee: []
created_date: '2026-09-17'
updated_date: '2026-11-22 00:58'
labels:
  - 'user-impact:medium'
  - 'area:upstream'
  - 'touches:upstream-code'
  - 'confidence:plausible'
  - 'origin:review'
  - 'upstream:not-found'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'risk:high'
  - 'estimate:2-3d'
milestone: m-8
dependencies:
  - CAS-177
references:
  - src/Interpreters/MergeTreeTransaction/VersionMetadataOnDisk.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/Local/MetadataStorageFromDiskTransactionOperations.cpp
  - 'https://github.com/Altinity/ClickHouse/pull/2396'
  - 'https://github.com/Altinity/ClickHouse/issues/2344'
documentation:
  - >-
    docs/superpowers/specs/2026-09-16-transaction-metadata-store-best-effort-design.md
priority: medium
type: bug
ordinal: 320000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A part can reload missing transaction metadata as if it were never transactional.

**Example.** A failed replacement and failed undo can leave no `txn_version.txt`.

**Goal.** Reject confirmed loss when the live part knows the file was stored.

**Details.**
- The live version check prevents the originally claimed immediate snapshot visibility change. Cold restart needs durable evidence of prior persistence; decide that scope separately. `VersionMetadataOnDisk.cpp:56-100,220-243` still synthesizes and version-checks the record.

- Historical report: `VersionMetadataOnDisk::loadMetadata` (`src/Interpreters/MergeTreeTransaction/VersionMetadataOnDisk.cpp:48-95`) returns `NonTransactionalTID`/`NonTransactionalCSN` when neither `txn_version.txt` nor its `.tmp` exists. That is right for a part that never had the file and wrong for one whose file was stored and then lost. `ReplaceFileOperation::execute` (`src/Disks/DiskObjectStorage/MetadataStorages/Local/MetadataStorageFromDiskTransactionOperations.cpp:428`) can lose the destination when both the move and its undo fail.
  With the bounded retry of PR #2396, a retried `setAndStoreRemovalTID(EmptyTID)` reloads the synthesized record and accepts it, so a running snapshot can see a part created after it.
  Fix: if the in-memory info says a record was stored (`storing_version > 0`) and no file is found, throw a `CORRUPTED_DATA`-class error, not `LOGICAL_ERROR` (input-reachable).
  Generic MergeTree code, upstream-portable; a separate PR after #2396.

- Historical report: Provenance: BACKLOG/formats-and-storage.md#version-metadata-reload-fail-closed; found by a codex review of the retry branch.
  Verified 2026-09-26 against 8b87aa15d21 (cas-gc-rebuild).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A fault test where replacement and undo both fail makes the reload throw instead of returning a non-transactional record
- [ ] #2 Parts that never had the file still load as non-transactional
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
First recorded: 2026-09-17 (bbba96594a7, by 'version-metadata-reload-fail-closed')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:25
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: VersionMetadataOnDisk.cpp has no CORRUPTED_DATA path at all and still synthesises NonTransactional records (:98); no upstream PR found. Changes: none. Pointers stale: loadMetadata line range :48-95 not re-checked. Would settle it: read loadMetadata :48-95 to confirm the no-file branch still returns NonTransactional without checking storing_version. Upstream: not-found.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: the lost-file retry is real, but the stated live visibility effect is blocked by the version check and cold restart needs durable evidence.
Size: S -> M (label updated). Estimate: 9.5–14.5 h + CI.
Assessment: size S -> M, estimate 9.5–14.5 h (bucket 2-3d), complexity medium, risk medium -> high, certainty high.
Recommendation: rewrite the task: Make known-persisted disappearance fail closed in the live object and track cold recovery from destructive replacement separately.
Finding: Lost-file rollback can return success, but the live version check preserves memory. Cold load still loses history.
Remaining work: Make the on-disk metadata read or refresh reject confirmed absence for a part known to have had a durable final file. Use observed persistence under `persisted_info_mutex` and audit the flag's semantics through deferred state, first write, and intentional stripping (`MergeTreeData.cpp:8008–8022`, `IMergeTreeDataPart.cpp:2124–2133`). Put the check before tmp-only synthesis and before the version-check retry can relabel the loss.
Links: CAS-177's #2396 retry has landed on both Antalya lines and suffices as the prerequisite. Its remaining CAS post-repoint cleanup is a different failure window. The local metadata replacement durability follow-up is independent.
Owner questions: 1. Is the intended guarantee limited to live objects with observed persistence, or must a follow-up also preserve evidence across cold restart by making local metadata replacement recoverable?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-255
---
<!-- COMMENTS:END -->
