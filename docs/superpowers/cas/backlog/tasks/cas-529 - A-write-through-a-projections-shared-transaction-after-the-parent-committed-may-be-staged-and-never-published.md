---
id: CAS-529
title: Check writes through committed projection transactions
status: Done
assignee: []
created_date: '2026-11-23 22:17'
updated_date: '2026-12-26 13:28'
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

## Implementation Notes

<!-- SECTION:NOTES:BEGIN -->
2026-12-19 trace (code reading, tree 7023cfaa6679; report docs/superpowers/cas/reports/2026-12-19-cas-529-566/CAS-529-TRACE.md): no reachable loss found. Every loop over projection parts and every getProjection / getProjectionPartBuilder call site was enumerated: after the parent's commit they only read, call changeRootPath on rename, or set the broken reason in memory. Not settled: writes that reach a parent part after its commit FAILED. Not covered: CAS fetch with to_remote_disk, ReplicatedMergeTreeSink and MutateFromLogEntryTask commit order (grep only). The transaction still has no guard on the committed state: a part-file writeFile, inline createHardLink / moveFile, unlinkFile and a second commit are silently staged or dropped; PR 3142 guards only the released-blob moveFile / createHardLink case. Proposed guard: LOGICAL_ERROR in stagingFor, the part-file branch of writeFile, createHardLink, both staging branches of moveDirectory, and commit (about 20 lines, death tests, updates the expected message of MoveFileAfterCommitRejectsReleasedBlob). Upstream (docs/.../UPSTREAM-REPORT.md): nothing merged or open resets or guards the shared transaction; upstream has the same shape. Side finding, size not measured: the projection's retained pointer keeps the parent's whole staged entry vector, inline bytes included (up to 16 MiB per manifest), for the life of the part object.

2026-12-19: the memory side observation of the trace is measured and tracked as CAS-652 (same cause: projection storage keeps the parent's transaction). Report: reports/2026-12-19-cas-529-566/RETAINED-TXN-MEMORY-REPORT.md.

PR 3142 merged 2026-12-21 (`04d1413e6eea`). Left after its review: after a successful commit, `writeFile` / `unlinkFile` on the published part are dropped silently and a second `commit` is accepted (no SQL path found); the `CASTransactionFinished` gtest suite is instantiated as `Transfers/...`, so the `CAS*` filter skips its 16 cases.

2026-12-22: linked to the umbrella task CAS-654 (CAS disk transaction interface, hard to break across release lines).

2026-12-23: code is on the local branch `fix/antalya-26.8/cas-backlog-tails` (5f3e26da3d52, de4e298f43f5, 2746b4139aa6). Use of a CAS transaction after its commit throws `LOGICAL_ERROR`. Two reviewers traced the callers and found no legal path to it. The `CAS*` unit gate is green on 88cdde0aa2f3, release and ASan. Set Done after the merge.

2026-12-26: the code is in `antalya-26.8` since 2026-12-24: PR 3188 (https://github.com/Altinity/ClickHouse/pull/3188), merge commit `a92b39a03c1f`.
<!-- SECTION:NOTES:END -->
