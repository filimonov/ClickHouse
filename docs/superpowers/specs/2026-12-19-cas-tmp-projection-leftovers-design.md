# Temporary projection parts left in a CAS part manifest: design

Discard a consumed temporary projection part from the staging of the parent part's CAS transaction as soon as it is merged, so that the published manifest holds only the final `<name>.proj`. Today `ALTER TABLE ... MATERIALIZE PROJECTION` on a large part publishes a manifest that still lists every `<name>_<n>.tmp_proj/*` file, and `CHECK TABLE` fails on that part.

Backlog: CAS-327. Evidence of the defect: `docs/superpowers/cas/reports/2026-12-19-tmp-proj-leak/` (run on a release server built from `38bfabf59d6a`, default settings). Two independent reviews of the first version of this design changed the trigger of the discard, removed the assertion at publication and widened the list of cases; their reports are in the same directory.

## The defect {#defect}

Seen by a user, in the reproducer:

- `ALTER TABLE t MATERIALIZE PROJECTION p` on a part of 1.11 million rows, table on a CAS disk, default settings. A rebuild leaks when it produces more than one temporary projection part; in the reproducer that starts above 1048449 rows (the default `min_insert_block_size_rows`).
- `CHECK TABLE t` then fails on the mutated part with code 107 `FILE_DOESNT_EXIST` (`p_2.tmp_proj not in manifest of ...`).
- On a `ReplicatedMergeTree` table `CHECK TABLE` treats the part as broken: it detaches the part and the parts it covers and queues a fetch. With one replica there is no source, the part is replaced by an empty one (`Part ... is lost forever`) and `count()` drops to 0; the rows stay only in `detached`. With two replicas the part comes back by relink in about 7 seconds with the same entries, and every `CHECK TABLE` repeats this. Run: `REPLICATED-REPORT.md` in the evidence directory.
- Nothing detaches such a part without an explicit `CHECK TABLE` (idle time, full reads, projection reads and a restart were tried).
- About one extra copy of the projection stays referenced by the part until the part is rewritten or dropped.
- Query results are correct. `SYSTEM CAS FSCK` reports `Ok`.
- Seen for `Wide` and `Compact` parts, and for aggregating and sorting projections.

Mechanism, confirmed in the code by both reviews (function names, because line numbers move):

1. A projection rebuild that does not fit one block writes several temporary projection parts `<name>_<block>.tmp_proj` under the new part.
2. On a CAS disk a temporary projection part shares the disk transaction of its parent part (`IMergeTreeDataPart::getProjectionPartBuilder`). Its files become entries of the parent's staging.
3. `MergeProjectionPartsTask` merges the temporary parts level by level into further `.tmp_proj` parts and renames the last one to `<name>.proj`. The rename re-keys the entries correctly and leaves nothing behind.
4. A consumed temporary part is destroyed. `IMergeTreeDataPart::removeIfNeeded` calls `DataPartStorageOnDiskBase::remove`, whose CAS branch calls `disk->removeSharedRecursive` on the disk, not on the part's transaction. The disk opens a separate transaction.
5. In `ContentAddressedTransaction::removeRecursive` a projection subdirectory of a part is a no-op. A separate transaction could not see the parent's staging in any case.
6. The entries of the consumed temporary parts stay in the parent's staging, and `publishStaging` puts them into the manifest.

## Goals {#goals}

1. After any operation that builds a projection from several temporary parts, the published manifest lists no entry that this operation staged under a `.tmp_proj` directory.
2. `CHECK TABLE` passes on such a part.
3. When a temporary part is consumed, the transaction gives up its ownership of that part's staged files, and they are never published as blobs. The files themselves go when their last owner releases them.
4. A failure of the discard fails the build. It is never swallowed.
5. No change for a part on a disk that is not content-addressed.

## Non-goals {#non-goals}

- Repair or detection of parts already published with `.tmp_proj` entries, and of copies of them. A clone, `FREEZE`, `ATTACH`, a move between disks and a fetch by relink from an older replica carry the entries on. The changelog and the docs tell the operator: rewrite such parts with `OPTIMIZE ... FINAL` on a fixed server, and do not run `CHECK TABLE` on a `ReplicatedMergeTree` table before that. Measured on a part with 36 leftover entries: a plain load keeps them; `OPTIMIZE ... FINAL`, an `UPDATE` of any column and `MATERIALIZE PROJECTION` each write a part with none.
- A new way to attach a detached part whose name has a prefix (`broken_`, `covered-by-broken_`). `ALTER TABLE ... ATTACH PART '<name>' FROM '<prefixed directory>'` already works on a CAS disk with the server running; the troubleshooting page documents it together with the order `ATTACH`, `OPTIMIZE ... FINAL`, `CHECK TABLE`.
- Removal semantics for a nested directory whose files are committed in the part's base manifest. That stays a no-op.
- Publication rules for a staging that a discard left empty, or whose only finalized write was discarded. Both need a transaction that stages nothing but temporary projection files, which MergeTree does not build: a rebuild stages the merged output before the discard.
- A general assertion on published manifests. A manifest may legitimately carry old `.tmp_proj` entries (see above), and two existing unit tests publish such a fixture.

## Approaches {#approaches}

| Approach | What | Verdict |
|---|---|---|
| A. Discard through the destructor path | The CAS branch of `DataPartStorageOnDiskBase::remove` sends the removal of a nested projection directory to the storage's transaction | Rejected after review. `removeIfNeeded` and both part destructors catch and log every exception, so a failed discard would publish the leak silently. The branch also has other callers (the stale-directory reclaim of `getProjectionPartBuilder`) |
| B. Filter at publication | `publishStaging` skips entries under a `*.tmp_proj/` directory | Rejected. The scratch files of every merge level stay until commit, and the rule is a name filter that hides whatever staged them |
| C. Explicit discard where the parts are consumed | `MergeProjectionPartsTask` discards the merged inputs through their own storage right after the merge of a level; the CAS transaction learns to discard staged entries under a nested directory | Chosen. The discard is an ordinary call whose failure aborts the build, it frees the scratch between levels, and the destructor path stays as it is |

Approach C touches one shared MergeTree file. The change there is a few lines under `isContentAddressed`, next to an existing CAS comment in the same function.

## Design {#design}

### Where the discard is called {#call-site}

`MergeProjectionPartsTask::executeStep`, in the branch that merges several selected parts into one: after the merged part of the level is produced and before the selected parts are released, on a content-addressed storage only, call `removeRecursive` of each selected part's data part storage. `DataPartStorageOnDiskBase::removeRecursive` already routes to the storage's transaction when it has one. An exception propagates and fails the mutation or merge, like any other step of it.

After the discard the directory no longer exists for the transaction, so the later `removeIfNeeded` of the same part returns at its existence check. The destructor path is not changed.

### What the transaction does {#transaction-side}

`ContentAddressedTransaction::removeRecursive`, for a path that is a temporary projection directory of a part: `route.ref` not empty and `route.file` a single path component that ends in `.tmp_proj`. Any other nested directory, including `<name>.proj/x.tmp_proj`, keeps its staged entries:

- If this transaction has a staging for the part, erase every staged entry whose path is under that subdirectory, with its binding in the staged payload map and in the borrowed source map. `content_removed` marks are neither added nor cleared.
- This step works on memory only and runs before the admission check of `removeRecursive`, which can throw while the mount lease is uncertain. The logical discard needs no store access; releasing the last owner of a staged payload removes its private staging file or object, best effort. The operation contract in `ContentAddressedMetadataStorage.h` records this exception to the removal gate.
- Entries of the part's committed base manifest are not touched. For them, and for a part with no staging in this transaction, the call is the no-op it is today.
- On a transaction that is committed or failed the call does nothing.
- It does not use `discardStagingOf`: that clears the whole part's marks, base and build.

Two consequences are accepted and stated in a comment at the function:

- `has_finalized_file_write` of the part's staging is not reset. It records that this transaction finalized a write for the part, which stays true.
- If the discard empties the staging of a new part, the part is then in the state of a build with no files. A projection rebuild never reaches this, because the parent part has its own files.

### Order and threads {#order-and-threads}

- The merge of a level has finished reading its inputs before the discard runs: `executeHere` returns the merged part only after the child merge completed and finalized. No later step reads a consumed part.
- The task runs its steps one after another; a background task can move between threads between steps but its steps do not overlap. The discard is not concurrent with a file registration.

## Upstream {#upstream}

Checked on 2026-12-19 against `ClickHouse/ClickHouse` `master`.

- `MergeProjectionPartsTask.cpp` differs from this fork by one comment line. Its last upstream changes are unrelated (`system.merges` introspection, a dead parameter).
- Upstream has no such defect: there a temporary projection part does not share the parent's transaction (`getProjection(name + ext, !is_temp_projection)`), so it is written to and removed from the disk directly. This fork adds `|| isContentAddressed()`, because a CAS part has no directory to write into outside the transaction. The same place carries an upstream `FIXME` asking for a temporary storage for these parts.
- Open upstream draft https://github.com/ClickHouse/ClickHouse/pull/113278 (one commit, 2026-08-04, 28 files) reworks projection storage. It adds `IDataPartStorage::removeProjection` and makes `IMergeTreeDataPart::remove` of a temporary projection part call it on the parent's storage through `executeWriteOperation`, that is, through the parent's transaction when there is one. That is the storage half of approach A, still on the destructor path. It also changes the two lines of `MergeProjectionPartsTask.cpp` next to the discard call, so a later merge of upstream will conflict there in a small way.
- If that draft lands, the explicit discard of this design can call `removeProjection` instead of `removeRecursive`; the transaction-side change is needed either way.

## What must be found out first {#to-find-out}

The effect of `CHECK TABLE` on a `ReplicatedMergeTree` table and the absence of any other trigger are measured (see [the defect](#defect)).

Cases that create new leftovers. Each gets the manifest check and `CHECK TABLE` before the fix (expected: leaks) and after it (expected: clean):

| Case | Route |
|---|---|
| `MATERIALIZE PROJECTION` | `MutateTask`, confirmed |
| `ALTER ... UPDATE` or `DELETE` that recalculates a projection | the same path |
| Lightweight delete with projection rebuild | the same path |
| A merge that rebuilds a projection: `deduplicate_merge_projection_mode = 'rebuild'` when a rebuild is really selected, a missing projection materialized by the merge, TTL or replacing merges, patch parts applied by a merge | `MergeTask`, the same `MergeProjectionPartsTask` |
| Vertical merge that rebuilds a projection | the same |
| `ReplicatedMergeTree`, the replica that executes the mutation | the same |
| `Packed` parent part (`cas_allow_packed_parts = 1`) | expected the same |

Cases that create none (checked once, to keep the list honest): a large `INSERT` (final projection parts are written directly); an ordinary merge of existing projections; a fetch that copies bytes.

All new leftovers come through `MergeProjectionPartsTask`. If a run shows a leak by another route, the design is extended before coding.

## Tests {#tests}

- Unit, `src/Disks/tests/gtest_ca_transaction.cpp`:
  - stage files under `<part>/p_1.tmp_proj/`, `<part>/p_2.tmp_proj/` and `<part>/p.proj/` and top-level files; `removeRecursive` of the two temporary directories on the same transaction; commit. The manifest lists `p.proj/*` and the top-level files only; the transaction no longer owns the payloads of the discarded entries.
  - a borrowed (hard-linked) entry under the discarded directory;
  - a temporary projection directory that exists only in the committed base: no-op, the files are in the next manifest;
  - a directory that is not a temporary projection directory (`p.proj`, `p.proj/other.tmp_proj`): staged entries stay;
  - a directory with both staged and base entries: the staged ones go, the base ones stay;
  - the discard while the admission check would refuse: the staged entries still go;
  - the discard on a committed and on a failed transaction: no change, no throw;
  - `removeRecursive` of the same path on a different transaction leaves the first one's staging unchanged.
- Stateless, new test (`add-test`): a table on a CAS disk; a part large enough for several temporary projection parts. The mutation runs with the background context, so `SETTINGS` of the `ALTER` do not lower the block size: use the row count of the reproducer, or a table-level or server-level setting if one controls it. Assertions: the server log shows that several temporary projection parts were merged (the test cannot pass without the path); the manifest of the part lists no `.tmp_proj`; `CHECK TABLE` returns 1; a query through the projection equals the same query with `optimize_use_projections = 0`. One `Wide` and one `Compact` table; one aggregating and one sorting projection.
- A second merge level (more than ten temporary parts by default) is covered where a setting makes it cheap; otherwise by a unit test of the call site with a small `max_parts_to_merge_at_once`. The plan decides after reading the settings.
- One test per creating case of the table above, red on the base and green with the fix.
- The existing unit tests that publish a `.tmp_proj` fixture stay as they are.

## Risks {#risks}

- The change in `MergeProjectionPartsTask.cpp` is in shared MergeTree code. It is guarded by `isContentAddressed`; a disk that is not content-addressed runs the same instructions as today.
- A staged final `<name>.proj` is discarded only if MergeTree asks to remove it through the part's own storage. Nothing does that today.
- Pull request 3142 changes `ContentAddressedTransaction.cpp`. This work starts from a base that has it, or merges it.

## Done when {#done-when}

- Every creating case has a test that is red on the base and green with the fix.
- The unit tests `CAS*:Cas*:ContentAddressed*` pass in release and ASan builds; the fast build compiles; the C++ style check is clean on the changed files.
- The stateless CAS tests that use projections pass on a server built from the final tree.
- The changelog entry says what was wrong, which operations created affected parts, and how to rewrite one.
