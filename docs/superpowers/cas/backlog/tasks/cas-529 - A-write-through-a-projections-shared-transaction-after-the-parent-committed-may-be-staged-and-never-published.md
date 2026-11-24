---
id: CAS-529
title: >-
  A write through a projection's shared transaction after the parent committed
  may be staged and never published
status: To Do
assignee: []
created_date: '2026-11-23 22:17'
labels:
  - cas
  - correctness
  - 'area:write-path'
dependencies: []
priority: medium
ordinal: 634000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Found by tracing while reviewing the release of CAS copy sources after commit. In src/Storages/MergeTree/DataPartStorageOnDiskFull.cpp a projection's part storage keeps a shared_ptr to its parent's transaction for the part's lifetime; its beginTransaction and commitTransaction return early on has_shared_transaction; its writeFile, and the in-flight read overlays in DataPartStorageOnDiskBase.cpp (tryGetInFlightFileSize, hasInFlightDirectory, listInFlightDirectory, tryGetInFlightStorageObjects, tryReadFileInFlight), go through that shared pointer. Not ruled out by reading: IMergeTreeDataPart::writeMetadata called on a projection part AFTER the parent's commit: its beginTransaction would do nothing and its writeFile would stage into the committed ContentAddressedTransaction, where nothing publishes it: a silently lost write on a CAS disk. No caller doing this was found, none was excluded. To do: find every caller of writeMetadata / writeFile on a projection part after the parent's commit (ALTER metadata version, transaction version files, MODIFY / MATERIALIZE on parts with projections); a stateless test on a CAS disk for each; then either a guard in ContentAddressedTransaction::stagingFor and the staged-source branch of moveDirectory (LOGICAL_ERROR, with a death test built on a full DiskObjectStorage) or a fix of the caller. A guard without the trace was written and withdrawn on 2026-11-23 (it could abort debug builds on an untraced path). Related: CAS-508.
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
