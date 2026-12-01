---
id: CAS-621
title: Delete 24 unused extern declarations from four CAS sources
status: To Do
assignee: []
created_date: '2026-12-01 05:26'
labels:
  - 'area:cleanup'
  - 'risk:low'
  - 'difficulty:low'
  - 'stab-20261201:batch-7'
dependencies: []
priority: low
type: chore
ordinal: 726000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
`CasPool.cpp` declares 18 `ProfileEvents` and 3 `ErrorCodes` names that it never uses. `CasRefProtocol.cpp` (`NOT_IMPLEMENTED`), `PartFolderAccess.cpp` (`ABORTED`) and `ContentAddressedSettings.cpp` (`UNKNOWN_SETTING`) declare one unused error code each. Delete the 24 declarations and keep the neighbors the files read. Example: `extern const Event CASRefBatchFlushes;` in `CasPool.cpp` has no other occurrence in the file; the event stays defined in `ProfileEvents.cpp` and incremented in `CasRefLedger.cpp`.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The diff deletes exactly these 24 declaration lines and changes nothing else, includes included. `CasPool.cpp`: `FILE_DOESNT_EXIST`, `LIMIT_EXCEEDED`, `LOGICAL_ERROR`, `CASPartFolderManifestGets`, `CASRefBatchFlushes`, `CASRefBatchedMutations`, `CASRefBatchScopeCuts`, `CASRefQueueWaitMicroseconds`, `CASRefRecoveryRestarts`, `CASRefRecoveryRetries`, `CASRefAppendWedged`, `CASRefAppendUnwedged`, `CASRefAppendDefiniteFailure`, `CASRefSweepDeferred`, `CASRefSweepRearmed`, `CASRefStalePrecommitsReclaimed`, `CASRefTableEvictions`, `CASRefSnapshotPutBytes`, `CASRefSnapshotTailLogs`, `CASRefSnapshotPublishDispatched`, `CASRefSnapshotPublishBackoff`. `CasRefProtocol.cpp`: `NOT_IMPLEMENTED`. `PartFolderAccess.cpp`: `ABORTED`. `ContentAddressedSettings.cpp`: `UNKNOWN_SETTING`.
- [ ] #2 `unit_tests_dbms` and `clickhouse` build.
- [ ] #3 The CAS unit gate passes.
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
