---
id: CAS-654
title: >-
  Make the CAS disk transaction interface hard to break across release lines
  (umbrella)
status: To Do
assignee: []
created_date: '2026-12-22 12:13'
updated_date: '2026-12-22 14:45'
labels:
  - 'area:write-path'
  - 'complexity:epic'
  - 'theme:upstream-coupling'
dependencies:
  - CAS-198
  - CAS-177
  - CAS-529
  - CAS-112
  - CAS-111
  - CAS-508
  - CAS-652
  - CAS-539
  - CAS-113
  - CAS-259
  - CAS-15
  - CAS-26
  - CAS-417
  - CAS-347
  - CAS-83
  - CAS-321.6
  - CAS-318
  - CAS-80
  - CAS-370
  - CAS-565
  - CAS-566
  - CAS-567
  - CAS-569
  - CAS-232
  - CAS-655
  - CAS-656
  - CAS-657
priority: medium
ordinal: 757000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
The CAS disk transaction (`ContentAddressedTransaction` behind `DiskObjectStorageTransaction`) is easy to break when CAS moves between release lines. CAS rebuilds the intent of the shared `MergeTree` code from the order of calls and from the shape of paths (`tmp_`, `delete_tmp_`, `.tmp_proj`, `detached`, `moving`), and the invariants it relies on are written nowhere the compiler or a test can check. A change in the shared code that keeps every signature can still leave a staged entry unpublished, publish a file under the wrong part, or end the server in a `noexcept` callback.

Goal: an interface where a broken invariant fails a test or a build at the place of the change, not a soak run weeks later.

Evidence that it breaks:
- Temporary projection parts left files in the parent part's manifest (https://github.com/Altinity/ClickHouse/pull/3142).
- The port of the series from 26.6 to 26.8 (https://github.com/Altinity/ClickHouse/pull/2647, https://github.com/Altinity/ClickHouse/pull/2704) dropped whole behaviours; record in `docs/superpowers/specs/2026-10-07-cas-antalya-26.8-port-regressions-design.md`.
- CAS-414 (done): plain merge and mutation committed first and renamed after; the replicated path did it in the other order.

Constraint: no CAS fields in shared structures and the smallest possible diff in shared code; a change to a shared interface must be acceptable upstream.

Linked tasks, by kind (all are dependencies of this task):

Contract with the shared code
- CAS-198 tests for the provider contract and the CAS dispatch through `DiskObjectStorageTransaction` (suggested first step: without contract tests every later change stays fragile)
- CAS-177 a CAS write failure inside `noexcept` `MergeTree` transaction callbacks
- CAS-529 writes through a projection's shared transaction after the parent committed
- CAS-112 encrypted disk over a CAS disk
- CAS-111 `always_use_copy_instead_of_hardlinks` on a CAS table

State of staged entries inside a transaction
- CAS-508 staged entries carry their provenance
- CAS-652 free staged entries after commit
- CAS-539 a failed staging finalize leaves a pending record
- CAS-113 record a durable publish before post-commit work that can throw
- CAS-259 `createHardLink` or `moveFile` of a staged inline entry
- CAS-15 one manifest for a single-file write on a committed part
- CAS-26 index `PartStaging::entries` by path

Rename, removal and temporary names
- CAS-417 a `Move` whose acknowledgement and verifying read were both lost
- CAS-347 precommit stays open for temporary part names
- CAS-83 the `delete_tmp_` repoint before a removal
- CAS-321.6 remove the parts of a dropped table in one namespace transaction

Meaning guessed from a file name or a path
- CAS-318 `Join` and `Set` tables: `tmp/n.bin` parsed as a part file
- CAS-80 `partFileMustStayBlob` and default file names
- CAS-370 late writes to namespace `_files/`

For upstream
- CAS-565, CAS-566, CAS-567, CAS-569, CAS-232
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The invariants CAS relies on in the shared transaction calls are listed in one place and each has a test that fails when it is broken
- [ ] #2 No CAS decision depends on parsing a file name or a path where the caller can state the intent
- [ ] #3 Every linked task is done or closed with a reason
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
## Upstream state of the transaction code (research of 2026-12-22)

Refs: `upstream/master` `d8137f941c22` (2026-12-16), fork base `antalya-26.8` `b2454e80ad52`, merge-base `94a1553123bb` (2026-08-24). Merges after 2026-12-16 were read through the pull request pages only. PR numbers below are in https://github.com/ClickHouse/ClickHouse. Full report with `file:line` evidence: `tmp/upstream-txn/REPORT.md` in the master worktree (not committed).

### Activity

- Upstream changes this area fast: 64 merged PRs in the disk and metadata transaction code and 76 in the part storage code from 2026-03 to 2026-12. 38 of them changed the interface headers (`IDiskTransaction.h`, `IMetadataStorage.h`, `IDataPartStorage.h`, `DiskObjectStorageTransaction.h`). The peak was September to November.
- Recurring authors: `alexey-milovidov`, `groeneai`, `Algunenano`, `Michicosun`, `alesapin`, `CheSema`, `murphy-4o`, `tuanpach`.
- Reviewers who own the area: disks and metadata storage `Michicosun`, `CheSema`, `alesapin`, `alexey-milovidov`; caches `kssenii`; part storage and transactions `Algunenano`, `CurtizJ`, `tuanpach`, `murphy-4o`.
- Many PRs are named "Sync ... from private": cloud code moves into open code under `#if CLICKHOUSE_CLOUD` (#104248, #126875, #129752).

### Direction

1. **`plain_rewritable` becomes a transactional metadata storage for shared use.** Snapshot isolation (#110948, #111353), path locks, preconditions and undo with retries (#119235), real hard links on by default (#119304, #126226), compact snapshot (#121431). Leader election for plain `MergeTree` on shared storage merged on 2026-12-21 (#144646): a lease object guarded by `If-Match`, no Keeper, a server token in temporary part names.
2. **The part storage transaction gets an explicit undo and explicit outcomes.** `IDataPartStorage::undoTransaction` is a public pure virtual (#122610) and runs when a temporary part is removed (#131162, also adds `hasSharedTransaction`). A metadata rollback runs to completion and reports a partial rollback (#123888). Open: `hasAbandonedRollback`, `registerPathSharedWithOtherServers`, `ISharedPathWriter` with a writer epoch (#144647); `getDirectoryIdentity`, `expectDirectoryIdentity` as a conditional commit, `pinSharedStorageIdentity` (#144648).
3. **One call order is the upstream contract: rename first, then commit the storage transaction inside `MergeTreeData::Transaction::commit`** (`MergeTreeData.cpp:14441-14470` at `d8137f941c22`). CAS commits first and then renames with one `Move` (CAS-414). Every new upstream failure path assumes the upstream order (#122375, #131162, #144242).
4. **Removal moves to queues.** No synchronous wait for blob removal, a persistent removal log on by default (#131413); a batch removal API (#134531); no blob killer for disks that never queue (#118662).
5. **fsync everywhere** (#111391, #111414, #111861, #111426, #144242; open #111392, #111405, #111375).
6. **More part formats and writers.** Packed spill (#125468); open: Parquet part format (#126604), `SimpleReplicatedMergeTree` (#136245).
7. **Projections: an explicit API is proposed, not merged.** Draft #113278 adds `createProjection`, `renameProjection`, `removeProjection` to `IDataPartStorage`; drafts #113296 and #108443 propose the flat layout `<part>.<name>.proj`.
8. **Cancellation in cleanup is fixed upstream:** `QueryCancellationBlocker` in `DiskObjectStorageTransaction::undo` (#130818).
9. No work on retiring zero-copy replication was found.

### Collisions on the next merge of upstream into the fork

86 relevant upstream PRs are not in the base. A trial merge conflicts in 1193 files under `src/`: 9 conflicts in `DataPartStorageOnDisk*`, 3 in `DiskObjectStorageTransaction.cpp`, 65 in `MergeTreeData.cpp`, 16 in `StorageMergeTree.cpp`, 12 in `MutateTask.cpp`, 10 in `MergeTask.cpp`, 10 in `IMergeTreeDataPart.cpp`, 7 in `MergeTreeTransaction.cpp`.

| Severity | PR | What it changes | Effect on CAS |
|---|---|---|---|
| breaks an invariant | #111414 | `IMergeTreeDataPart::writeMetadata` drops its transaction: it writes `<file>.<tid>.tmp`, then calls `replaceFile`. Callers: `loadChecksums` repair, `CHECK TABLE`, `loadColumns` rebuild | Two autocommit manifest rewrites of a committed part and a `.tmp` name in a committed manifest (CAS-15, CAS-80). **No textual conflict: it merges silently.** Keep the single transaction when `supportsAtomicFileWrites` is true |
| needs care | #122375 | After a failed `renameParts` or `commit` of empty covering parts: rollback, `undoTransaction`, removal through `delete_tmp_` | The fork commits the empty part before `renameParts`, so the undo is a no-op and the removal hits a committed ref. Keep the fork order; add a CAS test with `mt_throw_after_renaming_empty_parts` |
| needs care | #131162, #122610 | `removeIfNeeded` undoes the transaction of a temporary part; the contract says the undo removes uploaded blobs | CAS never fills `written_blobs`; the undo drops the `ContentAddressedTransaction` and leaves blobs to GC. The in-flight `exists` overlay answers differently after the reset. Document and test (CAS-198) |
| needs care | #112824 | Path joins rewritten; new `DataPartStorageIteratorOnDisk` whose `isFile` calls `disk->existsFile` | 7 conflicts in `DataPartStorageOnDiskFull.cpp`, 12 in `...Packed.cpp`, 5 in `...Base.cpp`, most at the CAS overlay calls. The new iterator bypasses the in-flight overlay |
| needs care | #116288 | IO scheduling leaves `DiskObjectStorageTransaction` | Conflict in `writeFile`. Not verified that CAS writes still get workload scheduling |
| needs care | #111391 | Sync intent through `WriteBufferInlineOrBlob`, `setSyncMetadata` in `commit` and `tryCommit` | Conflicts with the eager-queue check in `tryCommit`. No-op defaults are right for CAS; keep both blocks |
| needs care | #125468 | Packed spill, `setTemporaryDataForTransaction` | Only where CAS allows packed parts |
| needs care | #117822, #123134, #142607 | `TransactionLog` split; retry of the transaction metadata write | 7 conflicts in `MergeTreeTransaction.cpp`. #123134 is the fork's own change: take the upstream copy |
| not classified | many | `MergeTreeData.cpp`, `StorageMergeTree.cpp`, `MutateTask.cpp`, `MergeTask.cpp`, `IMergeTreeDataPart.cpp` | Needs a separate pass; the fork's ordering changes of CAS-414 live there |
| trivial | #133549 | `chmod` and `supportsChmod` removed | CAS overrides stop compiling; delete them |
| trivial | #131413 | `DiskObjectStorageTransaction` constructor loses `blob_killer` and `wait_blob_removal` | Constructor call sites |
| trivial | #118662 | `hasDeadBlobsQueue`, `hasMissingBlobsQueue`, default `true` | Override both to `false`, or the blob killer task wakes every second for nothing |
| trivial | #119304, #126226 | `supportsHardLinks` moved to `IMetadataStorage` | Move the CAS branch into a CAS override |
| trivial | #126158, #123888, #126865 | `[[nodiscard]]`; `rollback` signature; whole-part rewrite on a storage type change | Mechanical |
| trivial now | #130796, #144646 | Merge checkpoints (inert without a backend); server token in temporary part names for `leader_election` tables | Watch `PartPathParser` `tmp_` shapes |

### Risks from open upstream work

| PR | Chance to merge | Effect on CAS |
|---|---|---|
| #144647 to #144655, the `leader_election` stack (6 to 16 thousand lines each) | high | Large conflict surface in the files CAS patches most, for months. Possible new call orders on `detached/` and partition commands: re-check `PartPathParser` and CAS-321.6 after each part lands. It also gives upstream a vocabulary (directory identity, conditional commit, writer epoch, abandoned rollback) that CAS can implement |
| #113278, #113296 projection rework (drafts) | medium to low | Makes projection intent explicit: helps CAS-529, CAS-347 and the `.tmp_proj` parsing. The flat layout breaks the nested-projection assumption of `PartPathParser` |
| #144752 transaction code sync | high | Conflicts in `MergeTreeTransaction.cpp`; re-check `txn_version.txt` handling |
| #121708, #133703, #123196 failure paths of `TRUNCATE`, `DROP/MOVE PARTITION`, `DETACH` | medium | Each adds a path written for "uncommitted until `Transaction::commit`". Needs one CAS test per path |
| Merge checkpoint backend (after #130796) | low in open code | A temporary part committed under a non-`tmp_` name before the final rename (CAS-347) |
| #126604 Parquet part format | medium | A new whole-file part file: check `partFileMustStayBlob` and the inline thresholds |
| #136245 `SimpleReplicatedMergeTree` | medium to low | Another driver of part writes and removals |
| #113321, #120046 packed spill | low | Signature change of `beginTransaction` on `IDataPartStorage` |

### What to offer upstream

Each item makes explicit something that is implicit for every non-default metadata storage, not only for CAS.

| Offer | Implicit today | Upstream effort to join |
|---|---|---|
| Capability "a single-file write is atomic" (`supportsAtomicFileWrites`, already in the fork), used by `writeMetadata` and `VersionMetadataOnDisk` | #111414 forces a temp file plus `replaceFile` where one write is already atomic, `plain_rewritable` included | Follow-ups of #111414; the fsync series |
| Part-level intent in place of path shapes: "this transaction builds part X for insert, merge, mutation, fetch or clone", "this removal drops the whole part X" | Parsing of `tmp_`, `delete_tmp_`, `.tmp_proj`, `detached`, `moving`; leader election depends on names too (`delete_tmp_<name>_takeover<epoch>`) | `prefersRecursiveRemoval` (#123303, merged) shows that a capability-style change is accepted; #129752; #144648 |
| An explicit commit point of the part storage transaction relative to `renameParts` | The rename-then-commit order is assumed in `MergeTreeData::Transaction::commit` and in every new failure path | #122375, #131162, open #121708, #133703 |
| Undo contract for a storage that must not delete what it wrote (deduplication, GC) | `undoTransaction` is documented as removing uploaded blobs | `hasAbandonedRollback` in #144647 already models "blobs must stay" |
| Blob key immutability in place of `areBlobPathsRandom` as the cache-safety test | Page cache, distributed cache and the encryption header cache read "random path" as "the path never rebinds" | #119978 |
| Read-your-writes inside a deferred `IDiskTransaction` (5 virtuals in the fork) | A deferred transaction cannot answer `exists` or `read` for its own staged files; #113278 describes the same defect | #113278 |

State of the linked upstream tasks:
- CAS-565: fixed upstream by #130818; open follow-up #130811.
- CAS-566: #128083 and #112874 merged; open #128189.
- CAS-569: #139739 merged; open #143423 refactors temporary tables.
- CAS-567: no upstream effort found.

### Consequences for this task

- Build the hardening on the vocabulary of the `leader_election` series (directory identity, conditional commit, abandoned rollback), not on a vocabulary of our own: a change in those terms can be accepted upstream.
- #111414 needs its own guard and test before the next merge of upstream: it breaks an invariant without a conflict.
- The contract tests of CAS-198 should cover the cases upstream now writes code for: undo of a temporary part, failure after `renameParts`, removal through `delete_tmp_`, repair writes to a committed part.

### Not determined

- Which of the 65 `MergeTreeData.cpp` conflicts touch CAS ordering.
- Whether CAS backend IO keeps workload scheduling after #116288.
- Whether parts 3 to 10 of the `leader_election` stack change the projection layout.
- Chances to merge are judged from activity and reviewers; no maintainer statement was found.

## Failure-path findings of an external fault-injection run (2026-12-22)

Three confirmed defects have the shape this task is about: a durable step in shared code, then a CAS write that can fail or end unknown, with a rollback in memory only. Linked as dependencies: CAS-655 (mutation file runs after a reload), CAS-656 (a failed insert loses rows through a covering merge), CAS-657 (`DETACH PART` leaves the part active and detached).

Common cause: an unknown outcome of a ref-log append is settled by nobody in the background. The next ref-log write of the same table sends the kept bytes again, so the failed operation becomes durable, while `MergeTree` has already undone it in memory and sees the result only at the next table load.

Ten more sequences of the same shape in shared code (merge and mutation commit, `ATTACH`, `REPLACE PARTITION`, `MOVE PARTITION`, `FREEZE`), each with its `ReplicatedMergeTree` exposure, are listed in `tmp/vz-feedback/REPORT-A.md`, section "Same-shape sequences in shared code" (master worktree, not committed). The contract tests of CAS-198 should cover them.
<!-- SECTION:NOTES:END -->
