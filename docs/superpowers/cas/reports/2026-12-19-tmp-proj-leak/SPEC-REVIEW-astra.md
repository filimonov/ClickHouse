SOUND WITH CHANGES

The diagnosis is correct, and discarding staged entries before publication is the right operation. I would change where cleanup is initiated, narrow its scope, and remove the proposed global assertion. As written, the design can still publish the defective manifest after a cleanup exception, and the assertion would break existing unit tests.

I reviewed the design against `7023cfaa6679`, including the changes from PR 3142. The conclusions below are from source inspection and the supplied server report. I did not run additional reproductions.

## 1. Blocker — Order and threads / Approaches

**The design makes correctness depend on successful destructor cleanup, which explicitly tolerates failure.**

`IMergeTreeDataPart::removeIfNeeded` checks existence, validates the temporary name, calls `remove`, and catches and logs exceptions from that entire sequence (`IMergeTreeDataPart.cpp:1154-1202`). Both concrete part destructors also catch exceptions (`MergeTreeDataPartWide.cpp:408-418`, `MergeTreeDataPartCompact.cpp:344-354`).

The proposed operation can fail even when the transaction is open and otherwise usable.

- `ContentAddressedTransaction::removeRecursive` calls `checkOpAdmitted` before classifying the path (`ContentAddressedTransaction.cpp:1419-1425`). A transient loss of the mount lease throws, and the disk can subsequently recover (`ContentAddressedMetadataStorage.cpp:1434-1446`).
- Building paths, routing, looking up staging and collecting names to erase can allocate and throw.
- The existence check itself can fall through to the disk (`DataPartStorageOnDiskBase.cpp:1386-1391`).

A transient failure during cleanup followed by successful publication reproduces the original defect. The release build has no remaining defense under the proposed design.

**Change:** Prefer a small variant of C. After successful completion and finalization of the child merge, explicitly discard the consumed inputs through their existing CAS transaction, while `selected_parts` still owns them, at `MergeProjectionPartsTask.cpp:121-136`. Let failure propagate and abort the build. Keep destructor cleanup as best effort.

There is already a transaction-aware storage operation, `DataPartStorageOnDiskBase::removeRecursive` (`DataPartStorageOnDiskBase.cpp:1346-1349`). Using it on the selected temporary projection storages, conditionally for CAS, could eliminate the proposed change to `DataPartStorageOnDiskBase::remove` altogether. The CAS transaction still needs the nested-directory discard implementation.

## 2. Blocker — Assertion at publication

**The proposed `chassert` contradicts existing, intentional transaction tests.**

Two tests deliberately commit a manifest containing temporary projection paths, then exercise the correctness of renaming rewritten entries out of that committed base.

- `CASTransactionStagedCopies.ARewrittenCommittedProjectionReKeyedAwayLeavesItsName`, `src/Disks/tests/gtest_ca_transaction.cpp:2047-2061`.
- `CASTransactionStagedCopies.AProjectionRenameReadsTheBaseManifestOnce`, `src/Disks/tests/gtest_ca_transaction.cpp:2066-2089`.

Both use `commitPartTx`, which goes through the real transaction and publication path (`gtest_ca_transaction.cpp:980-988`). Both would hit the assertion during fixture preparation.

I found two production generators of temporary projection directory names.

- Initial blocks use `MergeTreeDataWriter.cpp:1300-1312` and `IMergeTreeDataPart.cpp:1629-1644`.
- Intermediate merges pass the suffix at `MergeProjectionPartsTask.cpp:117-119`, consumed by `MergeTask.cpp:558-562`.

Ordinary projection names cannot contain `/` (`src/Storages/ProjectionsDescription.cpp:272-275`), and final projection directories append `.proj`. I found no reason that a **fresh, successfully rebuilt MergeTree projection** should retain `.tmp_proj` directories.

However, CAS itself accepts such paths (`Formats/CasPartManifestFormat.cpp:85-97`) and recognizes them as projection directories (`Parts/PartFolderAccess.cpp:74-83`). Existing defective parts can also carry them into subsequent publications through ordinary committed-base rewrites (`ContentAddressedTransaction.cpp:688-700`).

**Change:** Assert the invariant at the end of a projection rebuild, scoped to the temporary inputs created by that rebuild. Remove the unconditional assertion from generic `publishStaging`. Preserve the existing rename tests and compatibility with already published manifests.

The proposed different-transaction unit test would also conflict with the assertion if it commits the original transaction with its temporary entries intact.

## 3. Major — The defect

The six steps are substantially correct. The following qualifications should be incorporated into the mechanism.

| Step | Verdict | Evidence and qualification |
|---|---|---|
| 1. Multiple temporary parts | True | `MutateTask.cpp:2475-2492,2512-2539` and `MergeTask.cpp:1597-1605,1631-1647,1671-1690` both produce temporary parts and schedule `MergeProjectionPartsTask`. |
| 2. Shared transaction | True | Initial blocks use `IMergeTreeDataPart.cpp:1629-1644`. Intermediate outputs use a separate construction path in `MergeTask.cpp:603-612,633-635`, also sharing the parent transaction on CAS. |
| 3. Level merging and final rename | True | `MergeProjectionPartsTask.cpp:35-84,103-136`. The fan-in is ten (`MergeProjectionPartsTask.h:81-82`). A leftover singleton can be forwarded without being consumed. |
| 4. Destruction opens another transaction | True on the normal path | The temporary projection passes the existence and name checks, then `IMergeTreeDataPart.cpp:2792-2831` reaches `DataPartStorageOnDiskBase.cpp:1053-1057`. `DiskObjectStorage.cpp:691-696` creates and commits a fresh transaction. |
| 5. Nested removal is a no-op | True | `ContentAddressedTransaction.cpp:1500-1510`. The existing whole-part discard is confined to the empty-file route. |
| 6. Publication retains the inputs | True | `ContentAddressedTransaction.cpp:707-722,773-790` builds upload requests and publishes from the remaining staged entries. |

**The final rename is already correct for a fresh build.** `IMergeTreeDataPart::renameTo` uses the parent's directory (`IMergeTreeDataPart.cpp:2763-2777`). Storage routes the move through `executeWriteOperation` (`DataPartStorageOnDiskBase.cpp:983-990`). CAS then:

1. Checks that source and destination belong to the same part and that the destination prefix is unoccupied.
2. Collects all entries under the exact source directory prefix.
3. Marks matching committed-base paths as vacated.
4. Re-keys the entries and both source maps.

See `ContentAddressedTransaction.cpp:1682-1708,366-377,387-397`.

This cannot leave an originally staged file under the winning temporary prefix after a successful rename. It deliberately leaves every sibling prefix alone. Pre-existing base-only entries outside the staged source set can survive, consistent with the non-goal of repairing existing manifests.

**Change:** Document that distinction and the existence check. CAS makes staged nested directories visible while deliberately hiding an uncommitted top-level part directory (`ContentAddressedTransaction.cpp:1015-1034`). That explains why the destructor reaches the problematic branch at all.

Also include the final link to `CHECK TABLE`. `checkDataPart.cpp:358-386` recognizes directories ending in `.proj` as projections. A `.tmp_proj` directory falls through to ordinary file checksumming, explaining the reported `FILE_DOESNT_EXIST` exception.

## 4. Major — Storage side

**The transaction ownership assumption is correct for these builds, but the proposed selection rule needs to be precise.**

The parent opens its transaction at `MutateTask.cpp:4408-4409` or `MergeTask.cpp:626-635`. `DiskTransactionPtr` is a `std::shared_ptr` (`IDiskTransaction.h:172`). The projection storage receives another owning copy, and its constructor sets `has_shared_transaction` from the supplied pointer (`DataPartStorageOnDiskBase.cpp:146-151`).

Both formats participate.

| Storage | Transaction behavior |
|---|---|
| `Full` | Copies the pointer in `DataPartStorageOnDiskFull.cpp:52-57`. Shared `beginTransaction` and `commitTransaction` return without opening or closing the transaction (`257-278`). |
| `Packed` | Copies it in `DataPartStorageOnDiskPacked.cpp:73-80`. Shared commit finalizes the archive writer when necessary, then returns before committing the disk transaction (`538-562`). |

A projection storage can have a null transaction when opened independently or from a parent without an active transaction. It can also retain a finished transaction after the parent resets its own pointer (`DataPartStorageOnDiskFull.cpp:291-292`, `DataPartStorageOnDiskPacked.cpp:572-577`, `ContentAddressedTransaction.cpp:882-888`).

The exact proposed dispatch for A is:

`DataPartStorageOnDiskBase::executeWriteOperation` → `IDiskTransaction::removeSharedRecursive` → `DiskObjectStorageTransaction::removeSharedRecursive` → `addOperation` → `ContentAddressedTransaction::removeRecursive`.

See `DataPartStorageOnDiskBase.h:282-289`, `DiskObjectStorageTransaction.cpp:114-120,202-222`, and `ContentAddressedMetadataStorage.h:327`. CAS applies the operation eagerly.

**Other callers**

- **Top-level temporary parts:** Must retain the existing disk removal behavior. An owned transaction can be non-null. Testing only `transaction != nullptr` is insufficient.
- **Detached parts:** The existing CAS shortcut excludes them (`DataPartStorageOnDiskBase.cpp:1053`). Preserve that exclusion.
- **`DROP PROJECTION` and `CLEAR PROJECTION`:** These omit the projection from the replacement part through mutation planning and file selection (`MutationCommands.cpp:253-255`, `MutateTask.cpp:1650-1654,2795-2798,2880-2901`). Direct removal of a non-temporary projection throws (`IMergeTreeDataPart.cpp:2818-2821`).
- **Rollback:** Works at the parent-part level (`MergeTreeData.cpp:10946-10962,10999-11020,11052-11060`). It should retain its existing removal semantics.
- **Other nested-directory operations:** Changing generic transaction removal also affects existing calls such as stale projection reclamation (`IMergeTreeDataPart.cpp:1646-1660`) and destination cleanup during rename (`DataPartStorageOnDiskBase.cpp:958-972`).

**Change:** If retaining A, require the existing CAS branch, a shared transaction, temporary status and an actual `.tmp_proj` directory. `has_shared_transaction` alone is not a projection classification. For example, packed clones also accept external transactions (`DataPartStorageOnDiskPacked.cpp:935-938`).

## 5. Major — Transaction side / Goals

**Erasing the entries and their two maps is sufficient for ordinary consumed projection inputs. It does not establish all the general guarantees in the document.**

| State | Consequence of erasure |
|---|---|
| `PartWriteTxn` and uploads | Registration opens a build but does not publish the blob (`ContentAddressedTransaction.cpp:1068-1092`). Upload requests are derived from surviving entries at commit (`624-632,707-716`), after which the manifest is staged, precommitted and uploaded (`576-588`). No cancellation of final blob uploads is needed during normal consumption. |
| S3 staging | The private object has already been written and finalized before registration (`1095-1102,1280-1320`). Removing it avoids promotion into the blob pool. Its deletion is best effort (`228-251`). |
| Readers and hardlinks | Open readers retain the payload (`963-991`). Staged hardlinks share it (`1548-1563`). Erasure releases one ownership binding. Physical cleanup occurs when the last owner releases it. |
| Inline memory | The reservation belongs to the payload and is released by its destructor (`Primitives/CasInlineCandidateWriteBuffer.cpp:30-34`). Manifest inline placement is calculated at commit from surviving entries (`ContentAddressedTransaction.cpp:534-573`). |
| Borrowed sources | Confirmation iterates surviving entries (`407-419`). A removed entry needs no confirmation. The transaction-wide source cache can retain its handle until commit (`1575-1577,882-886`). Previously adopted dependency records are harmless because promotion checks the manifest's actual leaves (`Pool/CasPartWriteTxn.cpp:659-673,785-793,1132-1140`). |
| `content_removed` | Existing marks must survive. Adding marks would incorrectly suppress committed-base entries. `publishStaging` consults both the marks and staged paths (`688-700`). |

There are two important edge cases.

**An emptied new build can publish an empty manifest.** The early return for an empty staging requires either no build or an existing base (`ContentAddressedTransaction.cpp:641-658`). A new build whose only staged files were discarded satisfies neither condition. It can reach promotion at `767-790`.

**`has_finalized_file_write` is sticky.** It is set at registration (`1091-1092`) and reset by `clearEntries` (`379-385`), but not by `eraseEntry` (`359-364`). It influences whether CAS may discard an existing nested-only manifest during publication or whole-part rename (`668-671,1750-1778,1851-1872`). A discarded nested write followed by a top-level hardlink can satisfy that heuristic even though all surviving files came from transfers.

Neither is a normal successful projection rebuild, which has real parent files. Both matter if the design extends removal semantics to arbitrary nested directories.

**Change:** Narrow the operation to temporary projection inputs. Specify the empty-build behavior and preserve the distinction between genuine part writes and transfer-only staging. Do not call `discardStagingOf` for a subtree, since it clears the entire part's marks, base and build (`1371-1384`).

Revise goal 3 to promise immediate release of the transaction's ownership and avoidance of final blob publication for discarded-only payloads. Immediate physical deletion cannot be guaranteed.

## 6. Major — Transaction side / Order and threads

**The merge ordering is sound. The lifetime guarantee is stronger than the code establishes.**

The input vector owns selected parts throughout the child merge. `FutureMergedMutatedPart::assign` retains additional references (`FutureMergedMutatedPart.cpp:40-55`). `executeHere` runs the entire merge synchronously and obtains its result (`MergeTask.h:619-623`). The result is finalized before publication through the future (`MergeTask.cpp:2394-2421`).

The inputs are read through the merge pipeline (`MergeTask.cpp:3332-3355`). I found no subsequent operation that hardlinks from a consumed temporary projection. Mutation hardlinks come from the original source part (`MutateTask.cpp:3223-3250`).

Across levels, a forwarded singleton remains owned by the next level. A merged output becomes an input only after its child merge completes (`MergeProjectionPartsTask.cpp:58-75,121-134`). Explicit cleanup of the selected inputs after that point is safe.

Two qualifications matter.

- A prepared read pipeline can retain the transaction and perform a later path lookup (`DataPartStorageOnDiskBase.cpp:1454-1462`). Only an already-open reader is guaranteed to retain the payload. Cleanup must follow completion of all child reads.
- The transaction requires serialized access (`ContentAddressedTransaction.h:47-48`). Background tasks can move between workers across steps, and pending tasks can be cancelled and destroyed by another thread (`MergeTreeBackgroundExecutor.cpp:250-288,411-450`). The state flags are ordinary booleans (`ContentAddressedTransaction.h:207-208`).

I found no normal successful path that requires a consumed input to survive until parent commit. Parent commit follows completion of the merge or mutation (`MutatePlainMergeTreeTask.cpp:114-123`, `MergePlainMergeTreeTask.cpp:154-157`, `MutateFromLogEntryTask.cpp:301-316`). Shared ownership nevertheless provides no general deadline for destruction.

**Change:** State the guarantee in terms of serialized task execution and completed child reads. A `committed || failed` check is useful for late cleanup, but cannot provide synchronization or undo publication. Also, `failed` is set only by the publication-loop catch (`ContentAddressedTransaction.cpp:858-867`). Admission failures and allocations before that catch do not set it (`805-819,849-856`).

This is another reason to perform the required cleanup explicitly inside the merge step.

## 7. Major — What must be found out first

The table should distinguish **creation of new leftovers** from **propagation of existing leftovers**.

| Case | Expected behavior on the current code | Route |
|---|---|---|
| `ReplicatedMergeTree`, executing mutation | Leaks with multiple temporary outputs | Same `MutateTask` path (`MutateFromLogEntryTask.cpp:285-287`). |
| Replica fetching through CAS relink | Inherits leaked entries from an affected sender | Matching shared pool and negotiated capability transmit the manifest (`DataPartsExchange.cpp:422-470`). Adoption uses its decoded entries (`ContentAddressedMetadataStorage.cpp:2563-2572,2625`). |
| Replica fetching bytes | Should exclude the leftovers | Uses checksummed files, known metadata and loaded projections (`DataPartsExchange.cpp:511-564,1363-1376`). |
| `ALTER UPDATE` or `DELETE` | Leaks when projection recalculation produces multiple temporary parts | Same path. Dependency and row-count decisions are in `MutationsInterpreter.cpp:1123-1125,1767-1805`. |
| Merge with `deduplicate_merge_projection_mode = 'rebuild'` | Leaks if a rebuild is actually selected and produces multiple temporary parts | Same path. The setting alone does not force rebuilding (`MergeTask.cpp:770-776,1392-1487`). |
| Ordinary merge of existing projections | Clean output expected | Direct `.proj` output (`MergeTask.cpp:2264-2304`). This explains the report's successful `OPTIMIZE FINAL`. |
| `Packed` parent | Same staging leak expected if the rebuild completes | Separate projection archive, shared transaction (`DataPartStorageOnDiskPacked.cpp:538-562,663-671,815-839`). Requires `cas_allow_packed_parts = 1`, disabled by default (`ContentAddressedSettings.cpp:88`). |
| Large `INSERT` | No fresh leak | Writes final projection parts directly (`MergeTreeDataWriter.cpp:1051-1072,1264-1276`). |
| Lightweight delete | Leaks in rebuild mode with multiple outputs | `MutateTask.cpp:4372-4385,4484-4506`. Drop mode avoids rebuilding. |
| Lightweight update / patch part | Patch creation itself should be clean. Applying patches during a merge can leak. | Patch metadata has no projections (`PatchParts/PatchPartsUtils.cpp:107-142,145-195`). Patch inputs trigger rebuild consideration (`MergeTask.cpp:770-776`). |
| Missing projection materialized during merge, commit-order projection, TTL or replacing merge | Can leak | Additional rebuild triggers in `MergeTask.cpp:1412-1423,1456-1482`. |
| Vertical merge | Can leak | Projection inputs are included among merging columns and calculated during the horizontal phase (`MergeTask.cpp:494-496,1819,1848`). Explicit deduplication forces horizontal execution (`3572-3573`). |
| Projection of a projection | Unreachable | Explicitly rejected by `MergeTreeDataPartBuilder.cpp:142-148`. |
| `ATTACH` / `DETACH` | Can preserve existing leftovers | Committed-ref rename (`ContentAddressedTransaction.cpp:1877-1883`). No new temporary projections. |
| `MOVE PARTITION` between disks | Can copy existing leftovers | Recursive directory copy into the destination transaction (`MergeTreePartsMover.cpp:279-286`, `DataPartStorageOnDiskBase.cpp:736-752,891-907`). |
| Untouched mutation / whole-part clone | Can copy existing leftovers | `MutateTask.cpp:4230-4270`, `MergeTreeData.cpp:11790-11800`, `Backup.cpp:47-91`. The ordinary partial rewrite explicitly skips `.tmp_proj` (`MutateTask.cpp:3238`). |
| Cancelled and retried mutation | Abandoned build should not publish. Successful retry can reproduce the original leak. | Cancellation at `MutateTask.cpp:3748-3755`, fresh transaction at `4401-4409`, abandonment at `ContentAddressedTransaction.cpp:154-185`. |

**Change:** Keep propagation of historic leftovers explicitly outside the repair scope, or design a separate policy for importing affected parts. A clean producer fixes future relinks from that producer. It cannot clean relinks from an older affected replica. Relink adoption also bypasses the proposed `publishStaging` assertion.

## 8. Major — Tests / Done when

**Some proposed tests are valid regression tests, some are controls, and one existing failure makes the acceptance criteria too broad.**

| Proposed test | Expected result without the fix |
|---|---|
| Same-transaction nested discard and manifest inspection | Fails as intended. |
| Scratch disappears before commit | Fails if the fixture writes a real local staged blob and releases all readers. A small inline candidate may never create scratch. |
| Borrowed entry under discarded directory | Fails if absence is checked. Stronger if the source is dropped before commit and confirmation counts are checked. |
| Committed-base-only removal | Already passes. |
| Different-transaction removal | Already passes. |
| Finished-transaction removal | Normally already passes on a healthy mount. Exercise the admission failure case to distinguish the new behavior. |
| Multi-block `MATERIALIZE PROJECTION` | Manifest and `CHECK TABLE` assertions fail as intended. Query equivalence already passes in the supplied report (`REPORT.md:44-48`). |

**Packed has an independent problem.** `tests/queries/0_stateless/05391_cas_packed_projection_merge.sh:3-6` explicitly documents a `BAD_SIZE_OF_FILE_IN_DATA_PART` failure for packed projections before and after a merge. Establish its baseline separately. A clean manifest is a valid test for this fix even if that independent `CHECK TABLE` failure remains.

Add the following coverage before declaring the design complete.

1. **Eleven temporary inputs.** Three inputs exercise one merge. Eleven exercise an intermediate result and a forwarded singleton. Twenty-one exercise multiple intermediate results and forwarding.
2. **Cleanup failure before publication.** Inject failure and verify that no defective parent manifest becomes live.
3. **Payload lifetime.** Hold a reader and a surviving staged hardlink across discard. Verify readability, release after the last owner, and inline reservation recovery.
4. **No publication of discarded-only blobs.** Use unique payloads and inspect upload or object-store activity. Manifest absence alone does not prove this goal.
5. **Directory boundaries and multiple projections.** Preserve similarly named siblings, the final projection, unrelated nested files and existing removal marks.
6. **Empty staging and transfer-only staging.** Cover the build and `has_finalized_file_write` cases above.
7. **Actual projection selection.** Force or verify use of the intended projection and repeat after reload. The existing pattern is in `04299_cas_projection_inline_disk.sh:46-50,101-110`.
8. **Separate relink and byte-fetch controls**, including an already affected source.

The stateless reproducer also needs reliable block shaping. Both pre-calculation and post-calculation squashing use row and byte settings (`MutateTask.cpp:2272-2306`). The mutation runs with a background context (`MutatePlainMergeTreeTask.cpp:205-211`). A session-level setting on `ALTER` cannot be assumed to control it.

## 9. Minor — The defect / Non-goals / Done when

**The threshold and remediation claims are too absolute.**

`1048449` is a default squashing threshold. The actual condition is producing at least two nonempty temporary projection parts. Byte thresholds, aggregation cardinality, input block boundaries and final flushing all matter (`Squashing.cpp:207-252,395-400`). An aggregating projection can remain small over a very large input.

Likewise, `OPTIMIZE FINAL` can skip a single already-merged part when `optimize_skip_merged_partitions` is enabled (`MergeTreeDataMergerMutator.cpp:375-388`). A merge that itself rebuilds a projection can reproduce the defect on an unfixed server.

**Change:** Describe the threshold as an example from the reproducer. Recommend an actual rewrite on a fixed server, verifying the resulting active part and its manifest. Distinguish that from eventual reclamation of outdated parts and blobs.

## Recommended design choice

| Approach | Assessment |
|---|---|
| A — Destructor-driven transaction removal | Correct on the normal path. Requires additional protection against swallowed cleanup failures. |
| B — Publication filter | Prevents publication if applied before inline budgeting and upload selection. Retains scratch until commit and introduces compatibility questions for existing manifests. Does not meet goal 3. |
| C — Explicit removal after child merge | Best fit. The task knows exactly which inputs were consumed, when reads have finished, and whether cleanup succeeded. |

I recommend **C using the existing transaction-aware storage removal operation, combined with a narrowly scoped CAS staging discard**. It satisfies the early-release goal, keeps errors visible, avoids changing generic part destruction, and requires only a small CAS-conditional change in the shared merge task.

For directory erasure, use one prefix-based pass over the entry vector with coordinated removal from both maps. Calling `eraseEntry` repeatedly scans the entire vector each time (`ContentAddressedTransaction.cpp:359-364`) and requires independent copies of the keys to avoid invalidating references. A single-pass operation is simpler to make safe and avoids unnecessary quadratic work.

The original design correctly identifies the defect. Its principal weakness is placing a required publication invariant in an exception-swallowing destructor when the merge task already has an explicit, synchronous point at which the invariant can be established.
