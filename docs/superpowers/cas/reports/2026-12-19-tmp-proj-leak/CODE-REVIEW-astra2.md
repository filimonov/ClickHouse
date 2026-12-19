NOT READY

The projection rebuild fix itself looks sound. I found one blocker in the stateless tests, two publication edge cases that remain reachable through the transaction API, and incorrect recovery instructions.

I reviewed exactly `b2454e80ad52..b0ca86833774`, the supplied design and the first review. I did not modify anything or run tests.

## Findings

### 1. Blocker — Both stateless tests can delete unrelated, live CAS pools

`tests/queries/0_stateless/06184_cas_projection_rebuild_no_leftovers.sh:12`  
`tests/queries/0_stateless/06185_cas_projection_rebuild_routes.sh:13`

Both execute:

```bash
rm -rf "${CLICKHOUSE_DISKS_FILES:?}/${CLICKHOUSE_DATABASE:?}_"*_pool
```

The wildcard includes every matching pool, including those belonging to other tests.

Concrete sequence:

1. Run `06184` with `CLICKHOUSE_DATABASE=test`.
2. While it is building a projection, start `06185` with the same database.
3. The second script deletes the first script's mounted pool, including its manifests and blobs.

The default database for direct shell invocation is `test`. Consequently, this also matches pools named `test_<random>_<name>_pool` belonging to unrelated test runs.

Normal parallel execution through `clickhouse-test` uses distinct randomized databases, so those two tests are ordinarily isolated. Explicit `--database` and direct invocation are unsafe.

Reusing a disk name after deleting its backing directory is also problematic. `Context.cpp:7672–7683` can return the previously registered disk.

**Fix:** Remove the wildcard deletion. Give each invocation a unique pool path, disk name and `cas_server_root_id`, incorporating the test identity and an invocation-specific suffix.

### 2. Major — Empty manifest publication remains possible

`ContentAddressedTransaction.cpp:1438–1455`, `:651–668`, `:786–815`

**First review finding 1 remains open.** Its original counterexample already used a `.tmp_proj` directory.

1. Write and finalize only `tmp_mut_all_1_1_0_2/p_1.tmp_proj/x.bin`.
2. Remove `p_1.tmp_proj`.
3. Commit.

The staging still has a build, no entries, no removal marks and no base manifest. Neither early return in `publishStaging` applies.

`CasPartWriteTxn.cpp:729–795` and `CasPartManifestFormat.cpp:113–174` accept the empty entry vector. The transaction can publish an empty manifest and occupy the part name.

The new comment that a part never consists of temporary projections alone describes the expected MergeTree workload. The transaction API does not enforce that invariant.

I found no successful normal projection rebuild that reaches this state. Its merged output is already staged before the discard.

**Fix:** Abandon an empty build with no removal marks regardless of whether a base manifest exists. Add a regression test checking absence of the committed ref through `getView` or `existsDirectory`.

### 3. Major — A discarded write can still authorize dropping a committed base

`ContentAddressedTransaction.cpp:1441–1454`, `:678–681`, `:734–742`, `:1780`, `:1853–1876`

**First review finding 2 remains open.** This counterexample also already used `.tmp_proj`.

1. Commit a destination containing only `p.proj/x.bin`.
2. Hard-link a source file into the destination as `a.bin`.
3. Finalize `p_1.tmp_proj/y.bin`.
4. Discard `p_1.tmp_proj`.
5. Commit.

The only surviving staged entry is the transferred `a.bin`. However, `has_finalized_file_write` remains true.

`should_drop_existing_ref` consequently classifies the nested-only committed manifest as disposable scratch. The committed `p.proj/x.bin` disappears. The staged whole-part rename path uses the same classification.

The scratch heuristic predates this change. The new discard makes the write that justified replacement removable independently of its authorization effect.

I found no corresponding loss of a healthy completed MergeTree part with top-level files.

**Fix:** Base scratch replacement on surviving writes or identify the actual text-index scratch manifest explicitly. Add regression coverage for both direct publication and staged rename.

### 4. Major — The admission exception remains inconsistent with the CAS operation contract

`ContentAddressedTransaction.cpp:1438–1455`, `:230–253`  
`src/Disks/tests/gtest_ca_transaction.cpp:2343–2362`

**First review finding 3 is partially fixed.** The production comment now correctly acknowledges best-effort cleanup. The behavior remains unchanged.

With S3 staging, erasing the last payload owner can call `removeObjectIfExists` on a private staging object while the pool is `TransientNotLive`, `IdentityLost` or `Vanished`.

The operation inventory at `ContentAddressedMetadataStorage.cpp:172–184` and contract at `ContentAddressedMetadataStorage.h:308–323` still classify `removeRecursive` as gated. The new branch also bypasses admission when the suffix matches but **zero entries** match.

The unit-test comment claiming the discard needs no store access remains misleading. The test only exercises local staging.

The risk is limited. The staging key includes the writer epoch and a random leaf. I found no path that deletes a committed blob through this cleanup. Publication independently checks admission at `ContentAddressedTransaction.cpp:824–830`.

**Fix:** Either retain the ordinary removal gate or explicitly define the private-staging exception in the operation contract, including its best-effort remote cleanup. Add an S3 request-recording test under refused admission.

### 5. Major — The documented offline rename is unnecessary

`docs/en/antalya/cas/operations/troubleshooting.md:258–280`

This branch already supports:

```sql
ALTER TABLE db.t
    ATTACH PART 'all_0_0_0'
    FROM 'covered-by-broken_all_0_0_0';
```

I verified the complete dispatch path:

- `ParserAlterQuery.cpp:728–743` parses the optional `FROM` string.
- `PartitionCommands.cpp:47–54` preserves it in `from_path`.
- `MergeTreeData.cpp:10483–10496` distinguishes the logical part name from its detached directory.
- `MergeTreeData.cpp:6728–6739` performs the rename through `disk->moveDirectory`.
- Both `StorageMergeTree.cpp:3170` and `StorageReplicatedMergeTree.cpp:7748` use this implementation.

The CAS transaction supports detached ref renames.

**Fix:** Document the SQL command directly. Remove the server shutdown, CLI rename and restart instructions.

The CLI claims also need qualification if retained:

- `DisksApp.cpp:619–626` loads the existing server UUID when available.
- The default lease TTL is indeed 40 seconds. `CasServerRoot.cpp:1292–1349` uses bounded observations that restart on renewal. Forty seconds is not a guaranteed command timeout.
- `CasPool.cpp:916–941` permits immediate same-UUID reclaim with `cas_unsafe_remount_no_delay`.
- `CommandMove.cpp:27–65` performs the directory move without ordinary success output.

### 6. Major — Recovery instructions assume covered parts contain identical rows

`docs/en/antalya/cas/operations/troubleshooting.md:282–286`

The assertion that a `covered-by-broken_` part and its covering `broken_` part hold the same rows is unsafe.

`StorageReplicatedMergeTree.cpp:5073–5106` clones every available active or outdated part contained in the broken part's range.

For example, `broken_all_1_2_1` may cover both `all_1_1_0` and `all_2_2_0`. Attaching only one restores only part of the range. An older version of a mutated part may also contain rows subsequently deleted or values subsequently updated.

Other qualifications:

- Successful attachment allocates a new block number. Replicated attachment can also be deduplicated and skipped, as shown in `ReplicatedMergeTreeSink.cpp:641–685`.
- A part written before a projection existed normally lacks that projection. `MATERIALIZE PROJECTION` is appropriate.
- Replicated `CHECK TABLE` queues a fetch for ordinary broken parts. Isolated broken projections receive separate handling at `ReplicatedMergeTreePartCheckThread.cpp:422–445`.
- Recovery may already be underway. Manual attachment can duplicate recovered data.

**Fix:** Restrict the example to a verified projection-only mutation with unchanged source rows. Require checking active parts and replication recovery first. Explain that recovery generally requires a complete, nonoverlapping set of verified parts.

### 7. Minor — The suffix check identifies more than generated temporary projections

`ContentAddressedTransaction.cpp:1444–1455`

The suffix is correct for MergeTree-generated projection paths. It is broader than their naming grammar.

`PartPathParser.cpp:256–282` strips empty path components. `ContentAddressedMetadataStorage.cpp:1621–1665` retains the nested file path after routing.

| Routed file path | Result |
|---|---|
| `p_1.tmp_proj` | Discard |
| `p_1.tmp_proj/` or repeated trailing slashes | Discard |
| `p.proj` | Unchanged |
| `p.tmp_proj.proj` | Unchanged |
| `p.tmp_proj_1.tmp_proj` | Discard |
| `p_1.tmp_proj/child` | Unchanged |
| `p.proj/other.tmp_proj` | Discard |
| `unrelated.tmp_proj` | Discard |
| `p_1.tmp_proj2` | Unchanged |

A final projection directory cannot end in `.tmp_proj`, because its final suffix is `.proj`. A projection name containing `.tmp_proj` is safe. `ProjectionsDescription.cpp:269–275` rejects `/` in projection names.

An unrelated nested directory ending in `.tmp_proj` can match. A file with that suffix also takes the early return, although the exact file survives because the erase prefix includes `/`.

I found no production-generated temporary projection directory that fails to match, nor a production caller removing an unrelated matching directory.

**Fix:** If the intended guarantee is strictly generated temporary projection directories, require a single path component with the `<name>_<digits>.tmp_proj` shape. Otherwise document the suffix reservation and test the broader behavior.

### 8. Minor — The manifest positive control is incomplete

`06184_cas_projection_rebuild_no_leftovers.sh:44`  
`06185_cas_projection_rebuild_routes.sh:48`

**First review finding 5 is partially fixed.** An empty glob now fails.

However, `t_update`, `t_delete`, `t_dedup` and `t_packed` already have `p.proj/` entries in their original insert manifests. With GC disabled, those manifests remain available to satisfy the positive control even if the rebuilt manifest is missed.

`final_projection_entries` is also a Boolean, despite its count-like name. The leftover count measures matching lines, including potential inline payload banners.

**Fix:** Scope the assertion to the rebuilt manifest, or at least to manifests newly created by the operation. Name the Boolean `has_final_projection_entries`.

### 9. Minor — Test prerequisites and comments

- `06184_cas_projection_rebuild_no_leftovers.sh:2,76` requires Keeper. Add the `zookeeper` tag. `tests/clickhouse-test:3132–3137` uses that tag to skip unsupported runs.
- `06185_cas_projection_rebuild_routes.sh:4` advertises a plain merge case that is absent.
- `06185_cas_projection_rebuild_routes.sh:69–75` cannot guarantee two input parts. A background merge can win after `SYSTEM START MERGES`. Default single-part `FINAL DEDUPLICATE` still rebuilds, so this is a coverage qualification rather than a confirmed timing failure.
- `gtest_ca_transaction.cpp:2235` still describes removal of arbitrary nested directories. Restrict the heading to temporary projection directories.
- `MergeProjectionPartsTask.cpp:123–124` should mention that destructor cleanup uses a separate transaction. The inability to report failure is only part of the reason for explicit cleanup.

## First review disposition

| Finding | Status |
|---|---|
| 1. Empty new manifest | **Open** at transaction API level |
| 2. Discarded write authorizes base replacement | **Open** at transaction API level |
| 3. Remote cleanup before admission | **Partially fixed** in comments |
| 4. Repeated vector compaction | **Fixed** |
| 5. Vacuous manifest assertion | **Partially fixed** |
| 6. Finished-transaction comment | **Fixed** |

The single `std::erase_if` correctly removes both associated path bindings. It performs one vector scan per discarded directory. A rebuild with many temporary directories still scans the remaining staging repeatedly, but the original per-file compaction issue is gone.

## Caller and merge audit

I found no existing production caller whose normal behavior regresses through the new discard.

| Caller | Result |
|---|---|
| `IMergeTreeDataPart.cpp:1646–1660` | Stale temporary projection cleanup can now discard matching staged files. |
| `DataPartStorageOnDiskBase.cpp:958–972` | Final `.proj` rename destination cleanup retains its previous behavior. |
| `DataPartStorageOnDiskBase.cpp:1053–1057` | Destructor removal still uses a separate disk transaction. |
| `DataPartStorageOnDiskPacked.cpp:495–509` | Delegates through the intended transaction and resets its reader. |
| Text-index scratch cleanup | Different directory name and separate transaction. |
| Fetch, rollback, detached-part and whole-part cleanup | Existing gated behavior remains. |

The placement at `MergeProjectionPartsTask.cpp:121–138` is correct.

- `executeHere` completes the child task and retrieves its result.
- `MergeTask.cpp:2403–2420` finalizes the output and precommits storage before fulfilling the promise.
- Packed storage finalizes its archive before returning from shared-transaction precommit.
- Already-open staged readers retain independent payload ownership.
- The single-input forwarding and final rename paths remain untouched.
- Non-CAS disks skip the new removal loop.

If removal throws halfway through the loop, the merged output is already in `next_level_parts`, some inputs may have been discarded, and the progress counters have not yet been reset. The exception propagates, the parent build fails, and its uncommitted transaction is abandoned. I found no publication of that partially modified staging.

Physical staging cleanup remains best-effort and can swallow a deletion failure independently of logical discard.

I also found no overlapping writer registration in the inspected merge and mutation schedules. The helper relies on the existing transaction serialization contract.

## Test expectations without the fix

These are source-based predictions.

| `CASTransactionNestedRemove` test | Original implementation |
|---|---|
| `DropsStagedEntriesOfTemporaryProjections` | Fail |
| `DropsBorrowedEntry` | Fail |
| `KeepsCommittedBaseEntries` | Pass |
| `StagedOverBase` | Fail |
| `LeavesOtherNestedDirectories` | Pass |
| `WorksWhileAdmissionRefuses` | Fail |
| `NoOpOnFinishedTransaction` | Pass |
| `OtherTransactionDoesNotSeeStaging` | Pass |

The four passing cases are useful compatibility checks.

All six `06184` cases and all four `06185` cases should expose the original leak when their asserted multi-input rebuild runs. Existing `.20059` output files in the workspace show nonzero leftovers and code `107` in all ten cases, with successful projection comparisons and merge-log assertions. I could not establish the binary revision that produced those files.

I verified that `SYSTEM FLUSH LOGS text_log` drains asynchronous text logging before selecting its flush target at `SystemLog.cpp:576–590`. I found no reason to introduce a timing delay. The tests depend on enabled debug-level text logging and the default background rebuild block size.

The second-level case exercises a multi-level rebuild. It does not specifically guarantee execution of the single-part forwarding branch.

## Verification limits

I verified the path grammar, transaction state transitions, publication conditions, call sites, merge ordering, exception propagation, test harness isolation, SQL attachment syntax and replica recovery behavior by reading code.

I did not compile, execute the suites, reproduce S3 deletion requests, run sanitizers or independently establish successful fixed-binary results for the packed case. The existing `05391_cas_packed_projection_merge.sh:4–6` documents a separate packed projection check failure, which warrants runtime confirmation.

**The merge-site fix is sound on the paths reviewed. I would remove the destructive test cleanup, correct the recovery instructions and resolve the remaining transaction semantics before merging.**
