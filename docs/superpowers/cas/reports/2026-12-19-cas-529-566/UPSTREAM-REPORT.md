# Upstream search: CAS-566 (killed query read as part damage) and CAS-529 (projection shared transaction)

Searched 2026-12-19, `ClickHouse/ClickHouse` master (read-only `gh`), against the fork base `antalya-26.8`
(worktree `tmp/review_3142/wt`, HEAD 7023cfaa66790). Downloaded upstream files and diffs are in this directory (`up_*`, `pr_*.diff`).

## Defect A (CAS-566): verdict = partly fixed upstream, the rest is open work

- Fixed and already in the fork: PR 128083, the readers only (`MergeTreeReaderWide`, `MergeTreeReaderCompactSingleBuffer`, `MergeTreeSequentialSource`).
  It adds the same `isQueryCancellation` with codes 394, 735, 159. The fork carries it as commit f1e6889510f6 "Backport #128083 to 26.8"; the function text is identical to upstream master.
- Not fixed on upstream master: every damage action in `checkDataPart.cpp` (serialization.json `CORRUPTED_DATA` wrap, projection marked broken),
  `ReplicatedMergeTreePartCheckThread::checkPartImpl` (`TryFetchMissing`), `IMergeTreeDataPart::loadColumnsChecksumsIndexes` / `loadProjections`,
  `MergeTreeData::loadDataPart` and the restore classification. Upstream issue 134143 (open, 2026-11-24) states exactly this ("derived from the code, not reproduced"). No fix is merged.
- Open work, two PRs, each covers one half:
  - PR 112918 (open, CHANGES_REQUESTED, +50 commits, ~3000 diff lines, mostly JSON prefix cancellation): applies `isQueryCancellation` at the callers listed in CAS-566:
    `checkDataPart` serialization.json and projection handlers and the outer catch, `ReplicatedMergeTreePartCheckThread::checkPartImpl`, `loadColumnsChecksumsIndexes`, `loadProjections`, `loadDataPart` (`should_rethrow`), restore classification (`classifyAndRecordRestoreError`). Its description says "A cancelled ATTACH TABLE, RESTORE or CHECK TABLE ... no longer marks the part or its projection as broken". It moves `isQueryCancellation` into `PrefixReadCancellationChecker.h`.
  - PR 113423 (open, no review yet, 475 lines): makes `isQueryCancellation` also accept the code of the exception the query was cancelled with
    (`isCodeOfCancelledQuery`: `query_status->throwIfKilled()` and compare codes). This is the "other stored cause" half. It does not touch the callers. Issue 128199's thread names it as the sibling of 128083.
  - PR 116257 (open): reader/prefetch cancellation, relies on the 128083 logic. PR 128189 (open): polls the stop flag inside part-check reads (different problem: shutdown latency).
- Neighbouring merged fixes, not the cancellation case: 112874 (rethrow retryable errors from `checkDataPart` instead of empty checksums), 119381 (`CHECK TABLE` aborted by shutdown fails instead of reporting broken), 127381 (retry part load on EIO), 112871 (Azure transient errors). Their relation to the fork is in the table.

| PR / issue | State | Merged | First release | What it changes | Covers CAS-566 | In fork base |
|---|---|---|---|---|---|---|
| 128083 | merged | 2026-11-05 | 26.11 (also on 26.12, master; not on 26.9/26.10) | `isQueryCancellation`; readers skip `reportBroken` | partly (readers only) | yes (backport f1e6889510f6) |
| 112874 | merged | 2026-11-25 | 26.12 | `checkDataPart` rethrows retryable errors | no (cancellation codes are deliberately not retryable) | no (no `check_data_part_retryable_error` failpoint in the fork file) |
| 119381 | merged | 2026-10-07 | 26.10 | `CHECK TABLE` aborted by shutdown fails, `ABORTED` is retryable | no (shutdown only) | not checked |
| 127381 | merged | 2026-10-24 | 26.11 | EIO during part load retried; adds `isIOErrorException` | no | no (`isIOErrorException` absent in the fork's `checkDataPart.cpp`) |
| 112871 | merged | 2026-08-12 | 26.8 | Azure transient errors not "broken" | no | yes (26.8) |
| 113939, 128185 | merged | 2026-11-02, 2026-11-06 | 26.11 | merges/mutations observe cancellation in S3 retry loop; stop other reads of a failed merge | no (merge side) | not checked |
| 134143 | issue, open | - | - | reports this exact defect | the defect description | - |
| 112918 | open | - | - | callers of `isQueryCancellation` | yes for the listed callers; not for stored causes | no |
| 113423 | open | - | - | stored-cause match in `isQueryCancellation` | the stored-cause half | no |
| 116257, 128189, 130811 | open | - | - | reader cancellation, stop-flag polling, S3 backoff cancellation | no | no |

Diff evidence: upstream `checkDataPart.cpp` lines 195-213 equal the fork's lines 165-183 (function body and comment). Upstream `isQueryCancellation` callers on master: only `MergeTreeSequentialSource.cpp:404` plus the readers; none in `checkDataPart.cpp`, `ReplicatedMergeTreePartCheckThread.cpp` (line 454 tests `isRetryableException` only), `MergeTreeData.cpp`, `IMergeTreeDataPart.cpp`.

Cherry-pick into a 26.8 fork: not as a PR; port by hand. The needed hunks of 112918 are about 40 lines in 6 files, but the PR depends on `isIOErrorException` (from 127381, absent in the fork) and on `PrefixReadCancelledException`/`PrefixReadCancellationChecker.h` (it moves the function there; take only the call-site hunks and keep `isQueryCancellation` where it is). 113423's `isCodeOfCancelledQuery` is a self-contained ~30-line hunk in `checkDataPart.cpp` and applies cleanly. Per CAS-566, a targeted test per damage action is still needed, since neither PR tests the replicated `CHECK TABLE` fetch path on a plain S3 disk.

Searches without a new hit (beyond the table): `"looks broken" cancelled`, `CHECK TABLE killed query broken part`, `broken projection cancelled query`, `part check thread cancellation`, `detached broken part timeout killed query`, `isRetryableException checkDataPart`, `"lost forever" single replica` (only 132832, a host-crash NO_REPLICA_HAS_PART issue, unrelated), `reportBroken query cancelled`, `QUERY_WAS_CANCELLED broken part detached`, `killed query healthy part detached`, `max_execution_time CHECK TABLE broken part`, `reportBroken S3 error killed`, `checkIfNotCancelled part broken`, `isQueryCancellation`.
Commit history since 2026-03 for `checkDataPart.cpp/.h`, `ReplicatedMergeTreePartCheckThread.cpp`, `MergeTreeSequentialSource.cpp`, `MergeTreeReaderWide.cpp`, `MergeTreeReaderCompactSingleBuffer.cpp` is in `hist_a.txt`; searches in `search_a.txt`.

## Defect B (CAS-529): verdict = nothing found (open drafts do not address it)

- No merged change and no open PR resets, guards or rejects a write through a projection storage that still holds the parent's committed transaction.
- Upstream master still has the shape: `DataPartStorageOnDiskBase` ctor sets `has_shared_transaction(transaction != nullptr)`; `DataPartStorageOnDiskFull::getProjection` passes `use_parent_transaction ? transaction : nullptr`;
  `getProjectionPartBuilder` passes `!is_temp_projection`. The parent's `commitTransaction` does `transaction->commit(); transaction.reset();`, which clears only the parent's pointer, so a `.proj` storage keeps the committed transaction.
  `DiskObjectStorageTransaction` has no committed-state guard (`commit` ends with `operations_to_execute.clear()`; a later `writeFile` would queue operations nobody runs). So the hazard is latent upstream as well. Nobody reported a caller.
- Differences in the fork (not upstream changes): `use_parent_transaction = !is_temp_projection || isContentAddressed()` (`IMergeTreeDataPart.cpp:1634`, `MergeTask.cpp:607`); `beginTransaction`/`commitTransaction` return early for `has_shared_transaction`, where upstream throws `LOGICAL_ERROR` ("Cannot commit shared transaction"); pause/fail failpoints around commit. Upstream's `LOGICAL_ERROR` on commit of a shared transaction means upstream cannot reach "commit through the projection" at all, while the fork's no-op can.
- PR 89658 (merged 2026-07-30, 26.8): object-storage disks use native deferred metadata transactions instead of the fake ones. It is already in the 26.8 base, and it is the reason deferred writes exist. It did not touch projection storage.
- Open drafts, all unmerged:
  - 113278 "Rework projection part storage around an owned-set descriptor API" (draft, +2113/-664, 27 files): fixes "mutations lost projections on object-storage disks" (`FILE_DOESNT_EXIST` on a vacated `tmp_mut_*` path) by keeping an owned projection set in the write path, because a disk probe cannot see a queued rename. It renames `getProjection` to `getProjectionStorage` and keeps `use_parent_transaction ? transaction : nullptr`. It does not reset or guard the shared transaction after the parent commits. Different bug (object-storage rename visibility), same area.
  - 108443 "Add new projection storage format" (draft, experimental FLAT layout, +5781/-653): same renames, builds on 113278. No guard.
  - 113865 "Part manifest prep" (draft, WIP, +640/-332): extracts storage facets. No transaction change.
  - Related but not on the question: 94774 "Storage with manifest" (open), 111392 "Fsync projection parts" (open), 142607 (merged 2026-12-17, `persist_version_metadata` flag, unrelated).
- Nearby merged work: ea9f08e4dee (2026-11-12, "Do not leak the objects of a temporary part removed before its disk transaction is committed"; touches `IDataPartStorage.h`, `DataPartStorageOnDiskBase.h`) and adf65afb314 (2026-09-30, "Undo the empty covering part's storage transaction if the removal throws"). Both deal with transaction lifetime of a part, neither with projection sharing. Not checked whether the fork has them.
- Old issues 44054 and 44212 (2022, closed): "Cannot commit shared transaction" LOGICAL_ERROR when a projection commits; led to `has_shared_transaction`. No later report.

Cherry-pick into a 26.8 fork: nothing to take. 113278 is the only candidate for the "mutations lose projections" symptom; it is a draft with 27 files and format-neighbouring changes, and conflicts with the fork's CAS edits in `DataPartStorageOnDiskFull.cpp` (216 diff lines) and `IDataPartStorage.h` (196). Not recommended. The CAS-529 guard has to be written locally (trace plus `LOGICAL_ERROR` in `ContentAddressedTransaction`), as the task already says.

Searches without a hit: `has_shared_transaction`, `use_parent_transaction`, `shared transaction projection`, `projection lost mutation object storage`, `"Cannot commit shared transaction"`, `projection part storage transaction committed`, `projections lost mutation tmp_mut FILE_DOESNT_EXIST`, `deferred transaction object storage projection`, `DataPartStorageOnDiskFull transaction projection`, `projection disk transaction commit after parent`, `getProjectionPartBuilder`, `mutation projection missing object storage disk transaction rename`.
History since 2026-03 for the five storage files is in `hist_b.txt`; searches in `search_b.txt`; PR diffs `pr_113278.diff`, `pr_108443.diff`, `pr_113865.diff`.
