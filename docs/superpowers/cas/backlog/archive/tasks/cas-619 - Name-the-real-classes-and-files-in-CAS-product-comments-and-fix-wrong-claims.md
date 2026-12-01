---
id: CAS-619
title: Name the real classes and files in CAS product comments and fix wrong claims
status: To Do
assignee: []
created_date: '2026-12-01 05:26'
labels:
  - 'area:docs'
  - 'risk:low'
  - 'difficulty:low'
  - 'stab-20261201:batch-7'
dependencies: []
priority: low
type: docs
ordinal: 724000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Comments name `CasRefLogCodec`, `CasRefSnapshotCodec`, `CasStagingSweeper.h` and `CasManifestId.h`, and none exists. The real names are `CasRefLogFormat`, `CasRefSnapshotFormat`, `CasServerRoot.h` (`sweepOwnMountStaging`) and `CasTypes.h` (`manifestOrdinalFileName`). Nearby claims are also wrong: `applyOp` is said to mirror a switch shape the log format does not have, `replay` is said to apply through `applyRefLogTxn`, the mount sweeper is called the sole reclaimer of staging objects, and the snapshot format is said to enforce only sortedness. Replace the eleven comments with the spec's text.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 the diff changes exactly these eleven comments and nothing else. `CasRefProtocol.cpp`: (1) above `checkRemoveNamespaceOrdering` (old last line "`CasRefLogCodec` deliberately does not check this shape"); (2) end of `RefTableState::applyOp` (old "Reachable only through a hand-corrupted RefOpKind"); (3) in `snapshotOf` (old "matching CasRefSnapshotCodec's required precommit sort order exactly."). `CasRefProtocol.h`: (4) above `stateFromSnapshot` (old "One check this does that the codec does NOT"); (5) in the `applyRefLogTxn` comment (old "`CasRefLogCodec`/`CasRefSnapshotCodec` already use"); (6) above `snapshotOf`; (7) above `replay`; (8) above `admits`, second paragraph; (9) the `remove_namespace` bullet of the `applyRefLogTxn` precondition list. `CasLayout.h`: (10) the second paragraph above `blobsPrefix`. `CasCodecUtil.h`: (11) above `checkManifestRef` (old "`CasManifestId.h`"). Also: `git grep -nIw "CasRefLogCodec\|CasRefSnapshotCodec" -- src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasRefProtocol.h src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasRefProtocol.cpp` finds nothing; the diff is comment lines only; `clickhouse` and `unit_tests_dbms` build. Out of scope: the `CasPartWriteTxn.cpp` site and the logger name `"CasStagingSweeper"`.
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
