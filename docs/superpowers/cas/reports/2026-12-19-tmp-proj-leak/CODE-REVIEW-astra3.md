NOT READY

The production fix looks sound on the MergeTree paths I reviewed. The remaining blocker is destructive test cleanup after unsuccessful commands. The recovery documentation also needs corrections before operators can safely follow it.

I reviewed `git show 2fdf44861467` and the complete `b2454e80ad52..2fdf44861467` diff against the previous review. I made no modifications.

## Findings

### 1. Blocker — Cleanup can still delete a live pool after a failure

`tests/queries/0_stateless/06184_cas_projection_rebuild_no_leftovers.sh:19,27,59–61`  
`tests/queries/0_stateless/06185_cas_projection_rebuild_routes.sh:15,26,63–65`

The wildcard deletion is fixed. Both scripts now delete an exact, quoted path. However, neither script enables `errexit`, and neither checks whether the preceding commands succeeded. `shell_config.sh` and `clickhouse-test:3957` do not supply that protection either.

Concrete sequences:

- `DROP TABLE ... SYNC` fails or is cancelled. The script proceeds to decommission the disk and delete its directory while the table may still exist.
- `SYSTEM CAS FORGET` fails, for example because of insufficient privileges. The script deletes the pool while its mount workers may still be running.
- A different table already uses a custom CAS disk named `test_t_delete`. The test's `CREATE TABLE` fails because the disk settings differ. The script continues and eventually issues `SYSTEM CAS FORGET 'test_t_delete'` against that unrelated disk. If its pool also occupies the expected path, the script deletes it.

The last sequence follows directly from `DiskFromAST.cpp:163–195` and `InterpreterSystemQuery.cpp:2624–2636`.

**Fix:** Give every invocation a unique disk name, pool path and `cas_server_root_id`, including the test identity and an invocation-specific suffix. Stop on unsuccessful setup commands. Explicitly require successful synchronous drop and successful `FORGET` before executing `rm`. On failure, leave the pool intact and fail the test.

The normal randomized test harness provides considerable isolation, but the scripts themselves still lack these guarantees.

### 2. Major — Successful cleanup prevents reuse of the disk name

Same test locations as finding 1.

`SYSTEM CAS FORGET` deliberately leaves the disk registered in `VanishedForgotten`.

- `CasPool.cpp:1391–1479` fences the pool, joins its workers, retires the renewer and enters the terminal state.
- `InterpreterSystemQuery.cpp:2632–2637` explicitly warns that the disk stays registered.
- `Context.cpp:7672–7683` returns an existing registered disk by name.

Consequently, a successful run followed by another invocation with `CLICKHOUSE_DATABASE=test` on the same server can reuse a terminal disk whose backing directory has been deleted. `cas_unsafe_remount_no_delay` does not revive that existing object.

**Fix:** Use invocation-specific disk identities as proposed above.

**The successful cleanup order is correct.** `DROP TABLE ... SYNC` waits for final table removal through `DatabaseCatalog.cpp:1645–1668,1721–1793`. `FORGET` then stops the disk's background activity before filesystem deletion. I found no ordinary dropped-table cleanup race when both commands succeed and the pool belongs exclusively to this invocation.

### 3. Major — The recovery recipe can duplicate or resurrect data

`docs/en/antalya/cas/operations/troubleshooting.md:260–272`

The rewritten range warning is an improvement, but it does not establish that a detached part is safe to restore.

`StorageReplicatedMergeTree.cpp:5073–5106` clones available active and outdated parts contained in the broken range. These can be different mutation versions.

For example:

1. An insert creates `all_0_0_0`.
2. A mutation deletes rows from it.
3. A subsequent projection materialization produces a part with leftovers.
4. The part is declared broken. The original insert survives as a `covered-by-broken_` copy.
5. The operator follows the example and attaches that original insert.

There need be no overlapping active range. The attachment still resurrects deleted rows.

There is also a replication race. A queued fetch can restore the original range after the operator has attached a copy under a newly allocated block number. Checking only local active parts does not exclude this.

**Fix:** Put the safety prerequisites before the executable `ATTACH` example. Require checking replication recovery and other replicas, verifying the source's mutation history and contents, and restoring a complete, nonoverlapping set of missing data. Restrict the example to a verified projection-only mutation with unchanged source rows.

Explicitly warn against attaching an arbitrary `broken_` part. A genuine data corruption problem requires different recovery.

### 4. Major — The documented attachment outcome is unconditional

`docs/en/antalya/cas/operations/troubleshooting.md:266,271`

> The part gets a new block number, and its directory leaves `detached/`.

This describes a successful insertion. Replicated attachment can be deduplicated.

`StorageReplicatedMergeTree.cpp:7731–7774` enables deduplication and calls `writeExistingPart`. `ReplicatedMergeTreeSink.cpp:641–685` handles a duplicate by returning the part to `detached/` under a plain name. The caller does not expose that Boolean result to the operator here.

Additionally, `MergeTreeData.cpp:10488–10493` can skip a temporarily busy detached directory.

**Fix:** Qualify the statement with “If the part is attached successfully” and tell the operator to verify the resulting active parts, row contents and remaining detached directories. Describe overlapping attachments as a risk of duplication, not an unconditional result.

### 5. Major — Rewrite and replicated check instructions overstate their guarantees

`docs/en/antalya/cas/operations/troubleshooting.md:274–276`

There are three separate problems.

- **A mutation need not rewrite the part.** `MutateTask.cpp:4230–4271` clones an untouched part when the mutation affects no rows. A new part name alone does not demonstrate removal of leftovers. `OPTIMIZE ... FINAL` can also be skipped under `optimize_skip_merged_partitions` (`MergeTreeDataMergerMutator.cpp:375–388`).
- **The rewrite must run on a fixed server and complete before checking.** The text omits that prerequisite. The demonstrated materialization used `mutations_sync = 2`. The replicated optimization used `alter_sync = 2`. Ordinary asynchronous submission does not establish completion.
- **An empty replacement is conditional and local to the lost range.** `ReplicatedMergeTreePartCheckThread.cpp:551–584` checks for pending source operations before attempting replacement. `StorageReplicatedMergeTree.cpp:12104–12158` can refuse to create the empty part. Other active parts retain their rows. A single replica does not imply an empty table.

A separately identified broken projection also takes the `DoNothing` branch at `ReplicatedMergeTreePartCheckThread.cpp:426–445`. The leaked `.tmp_proj` case takes the ordinary broken-part path because `checkDataPart.cpp:357–387` attempts to checksum that directory as a file.

**Fix:** Scope the warning to this particular manifest defect. Recommend a completed, verified rewrite on the fixed version before `CHECK TABLE` on a replicated table. Explain that an unrecoverable range may be replaced by an empty part. Avoid recommending an arbitrary mutation as a repair.

### 6. Minor — The positive control still does not establish that the rebuilt manifest was read

`06184_cas_projection_rebuild_no_leftovers.sh:34–48`  
`06185_cas_projection_rebuild_routes.sh:38–51`

The new control is stronger, but `max(manifest_dir)` is calculated **from the same files the scan managed to read**.

| Situation | Result |
|---|---|
| Empty scan | Correctly fails |
| Fresh pool, one namespace, all manifests visible, rebuild published last | Works as intended |
| Rebuilt manifest omitted, original insert already contains `p.proj/` | Can pass spuriously |
| Previous invocation left another table namespace in the pool | Lexicographic namespace ordering can select the wrong build |
| Another build has a higher sequence and lacks the projection | Can fail spuriously |
| Several manifest ordinals exist in one build directory | Any matching ordinal satisfies the control |

`CasLayout.h:325–338` confirms the fixed-width epoch/build encoding. Within one namespace its lexical ordering is appropriate for build allocation order. It does not establish active ownership or publication order.

The original insert already contains `p.proj/` for `t_update`, `t_delete`, `t_dedup` and `t_packed`. These four cases retain the previous false-positive possibility if the rebuilt manifest is omitted altogether.

The raw substring predicates also examine inline payload banners and bytes. `CasPartManifestFormat.cpp:48–78,164–175` writes inline paths twice. The reported leftover count is a count of matching lines, not necessarily manifest entries.

**Fix:** Obtain the expected manifest identity independently, using the active part name and the corresponding `RefPublish` or `RefMove` event from `system.cas_log`. Both carry `manifest_id` (`CasPartWriteTxn.cpp:1263–1269`, `PartFolderAccess.cpp:725–732`). Require that exact manifest to be present in the scan, and match entry-record paths. A simpler improvement is to snapshot the manifest filenames before the operation and require a newly created manifest containing the projection.

The existing `CHECK TABLE`, projection comparison and merge-log assertions remain useful independent checks.

### 7. Minor — The admission exception comment is broader than the implemented exception

`ContentAddressedMetadataStorage.cpp:175–177`  
`ContentAddressedMetadataStorage.h:310–324`  
`ContentAddressedTransaction.cpp:1451–1471`

The inventory now describes temporary projection removal as ungated. The implementation requires an unfinished transaction **and an existing staging record for the ref**.

With a matching directory but no staging record, execution falls through to the ordinary admission gate. Under `TransientNotLive`, it throws `NETWORK_ERROR`.

Conversely, an existing staging record with zero matching entries still bypasses admission.

**Fix:** State those conditions explicitly in the inventory. Qualify the header's remaining assertion that every public entry consults the gate. The adjacent pre-existing claim that transient refusal is code `668` is also stale, as demonstrated by the new test itself.

The best-effort remote payload deletion is now acknowledged. I found no additional committed-object deletion path.

### 8. Minor — Several test comments promise stronger coverage than the code provides

- `06184_cas_projection_rebuild_no_leftovers.sh:11–13` — The rebuild does not simply write one temporary part per `min_insert_block_size_rows` input rows. `MutateTask.cpp:2276–2305,2455–2472` performs both pre-calculation and post-calculation squashing, with row and byte thresholds. The retained logs show two temporary parts for the aggregating cases and three for the sorting cases.
- `06185_cas_projection_rebuild_routes.sh:74–80` — A background merge can consume both input parts after `SYSTEM START MERGES`. The assertion establishes a multi-input projection rebuild, not necessarily a two-input deduplicating parent merge.
- `06185_cas_projection_rebuild_routes.sh:90–91` — Exactly ten temporary parts fit in one merge. Eleven force another level (`MergeProjectionPartsTask.h:82`). The chosen 16 million rows provide sufficient margin under the tested defaults, but “ten blocks that already force it” is incorrect.
- Both manifest-report comments should describe the assumptions in finding 6.

**Fix:** Describe the thresholds as sizing assumptions and the observed merge assertions as the actual coverage guarantees.

## `temporaryProjectionDirectory` and transaction audit

`ContentAddressedTransaction.cpp:228–238,374–386,1442–1561`

I found no lifetime or iterator invalidation problem.

`Route::file` is an owning `std::string` (`ContentAddressedMetadataStorage.h:552–559`). The optional `r` remains alive throughout the enclosing `if`. `findStaging` only looks up the namespace/ref pair. The directory is copied into an owning prefix before erasure.

The parser removes empty components before routing. The helper also strips trailing slashes defensively.

| Routed file path | Result |
|---|---|
| Empty, or only slashes | Ordinary removal |
| `p_1.tmp_proj`, including trailing slashes | Discard staged descendants |
| `p.tmp_proj_1.tmp_proj` | Discard staged descendants |
| `.tmp_proj`, `unrelated.tmp_proj` | Also match |
| `p.proj`, `p.tmp_proj.proj` | Unchanged |
| `p_1.tmp_proj2` | Unchanged |
| `p_1.tmp_proj/child` | Unchanged |
| `p.proj/other.tmp_proj` | Unchanged |
| Exact staged file named `p_1.tmp_proj` | File survives because the erase prefix includes `/` |

The accepted suffix remains broader than the generated `<projection>_<number>.tmp_proj` grammar. I found no conflicting MergeTree-generated directory. Projection names containing `/` are rejected at `ProjectionsDescription.cpp:269–275`.

The predicate operates on the routed file portion. Detached and moving refs are split before matching. Bare part and container removals retain their existing handling.

**There is no behavioral change for a matching directory with no staging record**, compared with either the previous commit or the original gated behavior. The order of the suffix test and staging lookup changed. The early return still requires both.

The single `std::erase_if` correctly removes both associated path bindings and preserves the committed base. Already-open staged readers retain payload ownership.

## Merge-site audit

`MergeProjectionPartsTask.cpp:121–140`

The placement is correct.

- `executeHere` finishes the child task and retrieves its result.
- `MergeTask.cpp:2403–2420` finalizes the output and precommits storage before fulfilling the promise.
- Packed storage finalizes its archive before returning from shared-transaction precommit.
- Only consumed inputs are discarded. Forwarded parts and the final rename remain untouched.
- Non-CAS disks skip the new loop.
- A discard failure propagates out of the parent operation. I found no path publishing the partially discarded staging.

The revised destructor comment captures the essential reason for explicit cleanup. `DataPartStorageOnDiskBase.cpp:1053–1057` uses disk-level removal, and `DiskObjectStorage.cpp:691–697` creates another transaction. More precisely, the destructor catches and logs exceptions instead of propagating them to the merge.

I found no MergeTree-reachable sequence reopening previous findings 2 or 3.

## Previous review disposition

| Previous finding | Status |
|---|---|
| 1. Destructive cleanup | **Open, improved.** Wildcard removed. Failure handling and identity reuse remain unsafe. |
| 2. Empty manifest | Accepted as unreachable from MergeTree. |
| 3. Finalized-write authorization | Accepted as unreachable from MergeTree. |
| 4. Admission contract | **Mostly fixed.** Remaining qualification and missing remote-request coverage. |
| 5. Offline rename | **Fixed.** SQL syntax and dispatch verified. |
| 6. Recovery assumptions | **Partially fixed.** Mutation history, replication recovery and deduplication remain unaddressed. |
| 7. Suffix matching | **Fixed for MergeTree paths.** Broader single-component suffix reservation remains. |
| 8. Manifest positive control | **Partially fixed.** Still selects from observed files. |
| 9. Prerequisites and comments | **Mostly fixed.** Keeper tag, suite heading, destructor explanation and plain-merge description corrected. Remaining qualifications above. |

## Verification and limits

I independently inspected the existing evidence:

- `build/test_intro_tmpproj2_release_2fdf44861467.log` records a clean build and 6,177 passing unit tests at the requested commit.
- The six individual stateless logs and parallel run report success. The runner's four test and reference files match the checked-out files byte-for-byte.
- Both unfixed-binary logs show nonzero leftovers and failed checks in all ten cases, including packed storage.
- I decompressed the retained manifests under `tmp/t5srv/disks`. The original `a1` sequence contains 0, 24 and 36 leftover entry records. The subsequent rewrite manifests for `a2` through `a5` contain zero.
- `tmp/t5srv/server.log` corroborates the three replicated prefixed attachments, their new block numbers, and repeated loss of the reattached `all_7_7_0`.
- Both shell scripts pass `bash -n`. `git diff --check` reports a new blank line at EOF in each script.

The successful stateless server identifies itself as `b0ca86833774` with a different build ID from the earlier recovery server, consistent with a pre-commit rebuild. I could not independently establish its exact source contents from the logs.

I did not build, start a server, rerun tests, inject cleanup failures, exercise remote S3 deletion or run sanitizers.

**I would keep the production discard implementation and fix the destructive test failure paths, disk identity reuse and operator recovery instructions before merging.**
