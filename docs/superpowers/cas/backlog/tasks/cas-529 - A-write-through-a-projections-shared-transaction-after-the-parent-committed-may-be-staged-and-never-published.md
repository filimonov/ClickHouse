---
id: CAS-529
title: "Check writes through committed projection transactions"
status: To Do
assignee: []
created_date: '2026-11-23 22:17'
labels:
  - 'user-impact:medium'
  - cas
  - correctness
  - 'area:write-path'
dependencies: []
priority: medium
ordinal: 634000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A projection write after its parent commits may be staged without being published. No such caller has been confirmed.

**Example.** A projection metadata write could use the parent’s already committed transaction.

**Goal.** Trace callers, test reachable cases, and guard or fix any unsafe path.

**Details.**
- Found while reviewing release of CAS copy sources after commit. In `src/Storages/MergeTree/DataPartStorageOnDiskFull.cpp`, projection part storage retains a `shared_ptr` to its parent's transaction for the part's lifetime.
- Its `beginTransaction` and `commitTransaction` return early on `has_shared_transaction`. Its `writeFile` uses the shared pointer. So do the in-flight overlays in `DataPartStorageOnDiskBase.cpp`: `tryGetInFlightFileSize`, `hasInFlightDirectory`, `listInFlightDirectory`, `tryGetInFlightStorageObjects`, and `tryReadFileInFlight`.
- If `IMergeTreeDataPart::writeMetadata` runs on a projection after the parent commits, `beginTransaction` does nothing. `writeFile` could stage data in a committed `ContentAddressedTransaction` with nothing left to publish it. No such caller was found or excluded.
- Trace all projection `writeMetadata` and `writeFile` callers after parent commit. Check ALTER metadata version, transaction version files, and MODIFY / MATERIALIZE on parts with projections. Add a CAS-disk stateless test for each reachable case.
- Then guard `ContentAddressedTransaction::stagingFor` and the staged-source branch of `moveDirectory` with `LOGICAL_ERROR`, including a death test on a full `DiskObjectStorage`, or fix the caller.
- A guard without the trace was written and withdrawn on 2026-11-23 because it could abort debug builds on an untraced path. Related: CAS-508.
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
