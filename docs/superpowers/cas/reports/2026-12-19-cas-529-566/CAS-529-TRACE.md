# CAS-529 trace: writes through a projection's committed transaction

Tree: `tmp/review_3142/wt` at `7023cfaa6679` (antalya-26.8 tip `5f80481dbc1b` + PR 3142).
Paths below: `CAT` = `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/ContentAddressedTransaction.cpp`,
`MT` = `src/Storages/MergeTree/`. Line numbers are for this tree; symbols are the durable reference.
Labels: [READ] = I read the full path; [GREP] = enumeration by grep, call sites read; [INF] = inferred.

## Verdict

**No reachable loss found. Trace of writers is complete for the enumeration below; the failure-path arm (writes after a FAILED commit) is NOT SETTLED.**

- Every projection part object that outlives its parent's commit does hold the parent's committed
  `ContentAddressedTransaction` (insert, merge, mutation, fetch). [READ]
- No code path issues a mutating call through such a projection storage after the commit. All post-commit
  uses are reads, in-memory state (`setBrokenReason`), or `changeRootPath`. [READ+GREP]
- Reads through the retained overlay return the committed bytes, or miss and fall through to the disk. No stale
  read found. [READ]
- The transaction itself has NO post-commit guard: a write would be silently staged and never published.
  PR 3142 turns one shape (`moveFile`/`createHardLink` of a released Blob) into a `LOGICAL_ERROR`; all other
  shapes remain silent. [READ]
- Side observation (CODE, memory, magnitude NOT SETTLED): the retained committed transaction keeps the parent's
  whole staged entry vector, including inline bytes (cap 16 MiB per manifest), for the life of the parent part object.

## 1. What a finished `ContentAddressedTransaction` does per operation

State after a successful `commit` (`CAT:799-892`): `committed = true` (882); `parts` is NOT cleared; each
`PartStaging` has `published = true` and `build` reset (`publishStaging`, 638-639, 763, 795-796);
staged payloads released (`releaseStagedFiles`, 888, 254-258); `borrowed_blob_sources_by_path` and
`copy_sources_by_part` cleared (884-886). `st.entries` survive intact on the promote path (790-796); on the repoint
path they are moved-from (739-740) [INF: moved-from `std::string` path is empty in libc++, so lookups miss].
No operation checks `committed`; only `commit` checks `failed` (801-803). The destructor skips abandoning builds
when `committed` (162-163).

| Operation after commit | Behaviour | Class | Cite |
|---|---|---|---|
| `writeFile`, non-part file (table/mountpoint) | Durable at finalize, commit not involved | correct | `CAT:1238-1269` |
| `writeFile`, part file -> `registerFinalizedPartFile` -> `stagingFor` | Reuses the published `PartStaging` (no check), opens a NEW build (`buildFor`), stages the entry. Nothing publishes it: a second `commit` skips `published` stagings. The new build is never abandoned (destructor returns early) and lives until the transaction dies, i.e. the projection part's life. | **silent loss** | `CAT:1068-1093`, `188-207`, `209-217`, `638-639`, `162-163` |
| `stagingFor` (new key) | `getView` + new unpublished staging; would be published only by another `commit` | silent (no caller commits again) | `CAT:188-207` |
| `createHardLink`, source staged in this txn, Blob | payload and source released -> `adoptEvidence` on a new dst build -> `putEntryForHardLinkOrMove` throws `LOGICAL_ERROR` (PR 3142; was `UNREACHABLE`) | throws | `CAT:1548-1563`, `355-356` |
| `createHardLink`, source staged, Inline | `putCopiedInlineEntry` | **silent** | `CAT:349-352` |
| `createHardLink`, source not staged | `resolveCopySource` + borrowed entry staged | **silent** | `CAT:1571-1589` |
| `moveFile` / `replaceFile`, source staged, Blob | `LOGICAL_ERROR` (PR 3142, test `CASTransactionStagedCopies.MoveFileAfterCommitRejectsReleasedBlob` + death twin) | throws | `CAT:1984-2005`, `355-356`; `src/Disks/tests/gtest_ca_transaction.cpp:2229, 2257` |
| `moveFile`, source staged, Inline | re-key inside published stagings; durable state unchanged | **silent no-op** | `CAT:1984-2005` |
| `moveFile`, source not staged | `LOGICAL_ERROR` "moveFile source not staged" | throws | `CAT:2011` |
| `unlinkFile`, part file staged here | `eraseEntry` from published staging; committed file stays | **silent no-op** | `CAT:2049-2056` |
| `unlinkFile`, part file not staged | `content_removed.insert` into published staging; never applied | **silent no-op** | `CAT:2057-2078` |
| `removeDirectory` / `removeRecursive` of a part dir | `dropRefIfPresent` immediately (durable at call) + `discardStagingOf` | correct (call-time durable) | `CAT:1405-1410`, `1501-1506` |
| `removeRecursive` of a projection subdir | no-op by design (even before commit) | no-op | `CAT:1507-1510` |
| `createDirectory*`, `setLastModified`, `setReadOnly` | admission gate only | no-op | `CAT:1358-1369`, `1592-1610` |
| `moveDirectory` `.tmp_proj`->`.proj`, staging found | re-keys entries inside the published staging | **silent no-op** | `CAT:1685-1709` |
| `moveDirectory` `.tmp_proj`->`.proj`, no staging | falls through -> `LOGICAL_ERROR` "unsupported shape" | throws | `CAT:1886-1887` |
| `moveDirectory` part dir, published staged source | moves entries into a new unpublished dst staging, erases src, then the committed src ref is not `ours` (new part: no base) and has top-level files -> ownership conflict exception. The re-key already happened. | throws (state mutated first) | `CAT:1716-1856` |
| `moveDirectory` part dir, source not staged | `renameCommittedRef` immediately | correct (call-time durable) | `CAT:1881-1883` |
| `commit` again | no check on `committed`; skips published stagings, publishes stagings created after the first commit | silent / partial | `CAT:799-892`, `638-639` |
| `tryGetInFlightFileSize`, `tryGetInFlightStorageObjects`, `tryReadFileInFlight`, `hasInFlightDirectory`, `listInFlightDirectory` | answer from retained `st.entries`: Blob entries without payload resolve via `locate` to the published body; Inline entries serve retained bytes; moved-from entries never match | equals committed content (see 2.3) | `CAT:927-1061` |

After a FAILED commit (`failed = true`, 867): same table, except `commit` throws `LOGICAL_ERROR`
"retrying a failed content-addressed transaction is not supported". Stagings may be partially published and
rolled back (877-879). `DataPartStorageOnDiskFull::commitTransaction` does not reset `transaction` when
`commit` throws (`MT/DataPartStorageOnDiskFull.cpp:291-292`), so the PARENT also keeps a failed transaction.

PR 3142 changes for this question: only `putEntryForHardLinkOrMove` `UNREACHABLE` -> `LOGICAL_ERROR` (`baf7e5d446e0`)
plus the after-commit `moveFile` test. It also removes `file_registration_mutex` and documents that callers serialize
finalizations and `commit` (`ContentAddressedTransaction.h:47-48`); irrelevant here.

## 2. Callers

### 2.1 Who holds the committed pointer [READ]

- `DataPartStorageOnDiskBase` ctor: `has_shared_transaction = transaction != nullptr` (`MT/DataPartStorageOnDiskBase.cpp:146-153`).
- `DataPartStorageOnDiskFull::getProjection(name, use_parent_transaction = true)` copies the parent's
  `transaction` AT CALL TIME (`MT/DataPartStorageOnDiskFull.cpp:52-58`); same for Packed (`MT/DataPartStorageOnDiskPacked.cpp:73-81`).
  The const overload `getProjection(name) const` passes no transaction (`MT/DataPartStorageOnDiskFull.cpp:60-63`).
- Parent drops its pointer after commit: `transaction->commit(); transaction.reset();`
  (`MT/DataPartStorageOnDiskFull.cpp:291-292`; Packed `:572-577`). Projection copies stay.
- `begin`/`commitTransaction` return early on `has_shared_transaction` (Full `:257-278`; Packed `:526-561`).
  `writeFile` and `executeWriteOperation` go to `transaction` when non-null (Full `:173-182`; `MT/DataPartStorageOnDiskBase.h:283-289`).
- `hasActiveTransaction` stays `true` on such a projection storage after the parent commits
  (`MT/DataPartStorageOnDiskBase.cpp:1369-1372`). No caller asks a projection storage (grep of the callers listed in 2.2).

Projection part objects built from a parent with an OPEN transaction, which then commits while they live:

| Creation site | Parent txn at creation | Lives after commit | Cite |
|---|---|---|---|
| INSERT: `writeProjectionPart` -> `getProjectionPartBuilder(..., CreateFresh, is_temp=false)` | open (`writeTempPart` `beginTransaction`) | yes, in `projection_parts` for the parent object's life | `MT/MergeTreeDataWriter.cpp:936, 1072, 1131`; `MT/IMergeTreeDataPart.cpp:1626-1663` |
| Merge with projection rebuild: final `.tmp_proj` part renamed to `.proj`, `addProjectionPart` | open (CA: `use_parent_transaction` for temp too) | yes | `MT/MergeTask.cpp:603-611`; `MT/MergeProjectionPartsTask.cpp:58-68` |
| Mutation: `loadProjections` on the new part | open (`MutateTask` `beginTransaction`) | yes | `MT/MutateTask.cpp:2009, 3070, 4409` |
| Fetch: `loadColumnsChecksumsIndexes` -> `loadProjections` | open when `!to_remote_disk` | yes [INF: CAS fetch shape not traced further] | `MT/DataPartsExchange.cpp:1320, 1431` |

Built WITHOUT a transaction (cannot hold a committed one): startup load (`MT/MergeTreeData.cpp:2725`), attach from
detached (`:8181`), `ATTACH PARTITION FROM`/`REPLACE`/clone: `cloneAndLoadDataPart` commits at `:11885-11886` BEFORE
`loadColumnsChecksumsIndexes` at `:11897`; the `tmp_clone_` mutation then begins a NEW parent txn
(`MT/MutateTask.cpp:4264`) that projections loaded earlier do not share. CHECK TABLE uses the const overload
(`MT/checkDataPart.cpp:186, 403`). Backup of non-loaded projections builds from a parent whose txn is already reset
(`MT/MergeTreeData.cpp:9285-9294`).

### 2.2 What runs on those objects after commit

Enumeration: every iteration over `projection_parts`/`getProjectionParts()` in `src/` (GREP: `MT/MergedBlockOutputStream.cpp:233`,
`MT/StorageFromMergeTreeProjection.cpp:142`, `MT/MergeTreeIndexReadResultPool.cpp:543-645`, `MT/checkDataPart.cpp:392`,
`MT/MutateTask.cpp:3476-3498`, `MT/DataPartsExchange.cpp:418, 558`, `MT/IMergeTreeDataPart.cpp:758, 812, 2776, 2825, 3125, 3532, 3540`,
`MT/MergeTask.cpp:1438`, `MT/Compaction/PartProperties.cpp:59`, `MT/MergeTreeData.cpp:9264, 10167, 10256, 11870`,
`MT/MergeTreeDataWriter.cpp:451`, `src/Processors/QueryPlan/Optimizations/projectionsCommon.cpp`,
`src/Storages/System/StorageSystemParts.cpp`, `src/Interpreters/ServerAsynchronousMetrics.cpp`), plus every
`getProjection`/`getProjectionNoInitialize`/`getProjectionPartBuilder` call site.

| Candidate (from the task) | Runs on a projection object holding the committed txn after commit? | Verdict |
|---|---|---|
| `IMergeTreeDataPart::writeMetadata` (`writeChecksums`, `writeColumns`) | Only from `loadChecksums`/`loadColumns` when the file is missing (`MT/IMergeTreeDataPart.cpp:2268-2269, 2572`), i.e. during `loadProjections`, while the parent txn is still OPEN (mutation, fetch) or absent (startup, attach). Never called again on a loaded projection. | UNREACHABLE [READ] |
| `writeMetadataVersion` | No caller in `src/` | UNREACHABLE [GREP] |
| Transaction version files (`setAndStore*`, `appendCSN`, removal TID) | `MergeTreeTransaction` and `MergeTreeData` act on top-level parts only (`src/Interpreters/MergeTreeTransaction.cpp:191-476`); `MergedBlockOutputStream.cpp:80` stores the creation TID of a projection at stream construction, before commit. Parent writes go through the parent storage, whose txn is reset -> disk one-shot. | UNREACHABLE [GREP+READ] |
| `ALTER ... MODIFY`, `MATERIALIZE PROJECTION`, lightweight delete, `UPDATE` | Mutation builds a NEW part; source projections are read through the const overload (`MT/MutateTask.cpp:2923, 3243`, source is `DataPartPtr`) | UNREACHABLE [READ] |
| Column TTL / `writeColumns` | new part via mutation/merge | UNREACHABLE |
| `removeDeleteOnDestroyMarker`, `removeVersionMetadata` | parent only, at attach (`MT/MergeTreeData.cpp:8183-8184`) | UNREACHABLE |
| Broken projection marking | `setBrokenReason` is in-memory only (`MT/IMergeTreeDataPart.cpp:3566-3574`); no marker file exists in this tree | UNREACHABLE (no write) [READ] |
| Patch parts | separate parts, own storages | UNREACHABLE [INF] |
| `loadProjections` after commit | `if_not_loaded` loads only missing projections, on mutation parts BEFORE commit (`MT/MutateTask.cpp:2009, 3070`) | UNREACHABLE |
| `renameTo` on the parent | parent storage (txn null) renames on disk; projections get `changeRootPath` only (`MT/IMergeTreeDataPart.cpp:2772-2779`) | no write |
| `renameTo` on a projection | only the temp projection in `MergeProjectionPartsTask::executeStep`, parent txn open (`MT/MergeProjectionPartsTask.cpp:63`) | before commit |
| `makeCloneInDetached`, `freeze`, `clonePart` | parent storage; own `owned_transaction` committed in the function (`MT/DataPartStorageOnDiskBase.cpp:620-697, 777-846`) | not the projection's txn |
| `backup` | reads via `disk` directly (`MT/DataPartStorageOnDiskBase.cpp:485-600`; temp hard links refused on CAS) | no write |
| Part moves between disks | `MergeTreePartsMover` clones to a new part; loads with its own state (`MT/MergeTreePartsMover.cpp:306, 320`) | no write on old projections [INF] |
| `ATTACH` | loaded without txn | n/a |
| Replication fetch | projection written into the fetch txn before commit | before commit |
| `remove()` of a projection | throws `LOGICAL_ERROR` unless `is_temp` (`MT/IMergeTreeDataPart.cpp:2820-2821`); parent `remove` on CAS calls `disk->removeSharedRecursive` directly (`MT/DataPartStorageOnDiskBase.cpp:1053-1057`) | no write via projection txn |
| `removeIfNeeded` of a projection | non-temp projections are `Active` -> returns after `clearCaches` (`MT/IMergeTreeDataPart.cpp:1148-1149`) | no write |
| Temp projection parts (`.tmp_proj`) | removed when `selected_parts` leaves scope inside `executeStep`, parent txn open; the last one is renamed to `.proj` (`MT/MergeProjectionPartsTask.cpp:36-130`) | before commit (removal content is the leftover topic, not this one) |
| `clearCaches` | cache eviction only (`MT/IMergeTreeDataPart.cpp:1100-1113`) | no write |

Write buffers finalized after commit (a buffer opened before commit, finalized later, would register into a
published staging): insert finishes every stream including projection streams before `commitTransaction`
(`MT/MergeTreeDataWriter.cpp:1076-1101`, `:440-455`, `MT/MergeTreeSink.cpp:311-313`); merge finalizes before
`MergePlainMergeTreeTask` commits (`MT/MergeTask.cpp:2419`, `MT/MergePlainMergeTreeTask.cpp:157`). [READ for these;
ReplicatedMergeTree and mutation sinks: GREP only]

### 2.3 Overlay reads after commit [READ]

- Insert and merge commit BEFORE the tmp->final rename (`MT/MergeTreeSink.cpp:311-317`, `MT/MergePlainMergeTreeTask.cpp:157`), so
  `parts` is keyed by the tmp name. After the rename `changeRootPath` routes projection paths to the final ref, which is not
  in `parts`: every overlay query misses and falls to the disk.
- If the part is renamed back to the tmp name (`MT/ReplicatedMergeTreeSink.cpp:1138, 1155`), the overlay hits again and
  serves the entries published under that name: same bytes as the committed manifest (Blob via `locate`, Inline retained).
- Projection files of a committed part are never rewritten in place (2.2), so no newer content can sit behind the retained
  entries. Repoint-path entries are moved-from and never match.
- No stale read found.

## 3. Sequences

No reachable loss, so no failing sequence. Regression sequence that drives every post-commit consumer of a projection
object created with the shared transaction; under a guard (section 5) any untraced write would surface as an exception
(debug: abort):

```sql
CREATE TABLE t (k UInt64, v UInt64, PROJECTION p (SELECT k, sum(v) GROUP BY k))
ENGINE = MergeTree ORDER BY v SETTINGS storage_policy = '<cas>';
INSERT INTO t SELECT number % 10, number FROM numbers(1000);       -- insert projection holds committed txn
SELECT k, sum(v) FROM t GROUP BY k ORDER BY k SETTINGS force_optimize_projection = 1;
CHECK TABLE t;
ALTER TABLE t DELETE WHERE k = 1 SETTINGS mutations_sync = 1;     -- mutation reads source projection
ALTER TABLE t MATERIALIZE PROJECTION p SETTINGS mutations_sync = 1;
INSERT INTO t SELECT number % 10, number FROM numbers(1000);
OPTIMIZE TABLE t FINAL;                                            -- merge rebuild, final .proj holds committed txn
SET allow_experimental_transactions = 1;                          -- only with a transactions-enabled config
BEGIN TRANSACTION; INSERT INTO t VALUES (3, 3); COMMIT;            -- txn_version.txt rewrite on the parent
ALTER TABLE t DETACH PARTITION tuple(); ALTER TABLE t ATTACH PARTITION tuple();
DETACH TABLE t; ATTACH TABLE t;                                    -- reload from the pool
SELECT k, sum(v) FROM t GROUP BY k ORDER BY k SETTINGS force_optimize_projection = 1;  -- compare with optimize_use_projections = 0
```

Expected today: all succeed; projection results equal the non-projection results before and after the reload.

## 4. Broken-projection marking

`loadProjections` (`MT/IMergeTreeDataPart.cpp:1724-1743`), CHECK TABLE (`MT/checkDataPart.cpp:428-446`) and the
checksum-size path (`MT/IMergeTreeDataPart.cpp:3027-3034`, `markProjectionPartAsBroken`) all end in
`setBrokenReason`, which only sets `is_broken`/`exception`/`exception_code` under a mutex. No file is written, so no
storage or transaction is involved. CHECK TABLE reads the projection through the const `getProjection`, which carries
no transaction. Repair happens by a later merge/mutation into a new part.

## 5. Recommendation

**A guard, now.** The trace covers every post-commit consumer of a projection object; no write was found, so a
`LOGICAL_ERROR` guard on the `committed` state should not fire on SQL paths.

- Where: one private check at the entry of every MUTATING overlay path that does not take effect at call time:
  `stagingFor`; the part-file branch of `writeFile` (at buffer open, so the error precedes the write instead of firing in a
  finalize callback); `createHardLink`; both `moveDirectory` staging branches (`.tmp_proj` re-key uses `findStaging`, part-dir
  re-key uses `parts` directly; neither goes through `stagingFor`); `commit` itself when `committed`. Not on overlay reads
  (projection reads use them after commit), not on part-dir `removeDirectory`/`removeRecursive` (durable at call time).
- Error: `LOGICAL_ERROR` "ContentAddressed: {op} on {path} after the transaction was committed".
- Tests: one release-build throw test plus a `*DeathTest` twin per shape (part `writeFile`, `createHardLink` Inline,
  `unlinkFile`, `.tmp_proj` re-key, part-dir `moveDirectory`, second `commit`). `MoveFileAfterCommitRejectsReleasedBlob` from
  PR 3142 then fails with a different message and must be updated. Plus the stateless test of section 3 on the CAS lane.
- Size: about 20 lines of code, 12 gtests, one stateless test.
- `failed` state: guarding it is the same class (staging into a dead transaction), but the trace of what touches a PARENT
  after its commit throws is partial (MergeTreeSink, MergePlainMergeTreeTask, `remove()` read; others not). Either add
  `failed` after tracing those, or guard `committed` only.
- Do NOT "fix" by silently routing post-commit writes to the disk: that is a fallback path.
- Separate, CODE (memory): the projection's `shared_ptr` pins the committed transaction, so each part inserted, merged or
  mutated since startup keeps its full entry vector (Inline bytes up to `kMaxManifestInlineBytesTotal` = 16 MiB,
  `Pool/CasPartWriteTxn.h:25`) for the part object's life, although after the rename the overlay never hits (2.3).
  Magnitude NOT SETTLED (needs a measurement). A structural fix (projection storages drop the pointer once the parent
  commits) would also remove the CAS-529 hazard by construction; it touches `src/Storages/`, so weigh it separately.

## Not covered

- `CLICKHOUSE_CLOUD` `tryCommitTransaction` branch (Packed) - not built in this fork.
- `ReplicatedMergeTreeSink` and `MutateFromLogEntryTask` commit/finalize order: grep only.
- CAS fetch with `to_remote_disk == true` (no `beginTransaction`): not traced.
- `MergeTreePartsMover` beyond the cited lines.
- No build, no runtime check; the "no write" claim rests on the enumerations in 2.2.
