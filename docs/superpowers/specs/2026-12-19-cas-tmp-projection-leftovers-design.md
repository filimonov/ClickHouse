# Temporary projection parts left in a CAS part manifest: design

Remove a consumed temporary projection part from the staging of the parent part's CAS transaction, so that the published manifest holds only the final `<name>.proj`. Today `ALTER TABLE ... MATERIALIZE PROJECTION` on a large part publishes a manifest that still lists every `<name>_<n>.tmp_proj/*` file, and `CHECK TABLE` fails on that part.

Backlog: CAS-327. Evidence of the defect: `docs/superpowers/cas/reports/2026-12-19-tmp-proj-leak/` (run on a release server built from `38bfabf59d6a`, default settings).

## The defect {#defect}

Seen by a user:

- `ALTER TABLE t MATERIALIZE PROJECTION p` on a part of more than 1048449 rows (the default `min_insert_block_size_rows`), table on a CAS disk.
- `CHECK TABLE t` then fails on the mutated part with code 107 `FILE_DOESNT_EXIST` (`p_2.tmp_proj not in manifest of ...`).
- About one extra copy of the projection stays referenced by the part until the part is merged or dropped.
- Query results are correct. `SYSTEM CAS FSCK` reports `Ok`. `OPTIMIZE ... FINAL` publishes a clean manifest.
- Seen for `Wide` and `Compact` parts, and for aggregating and sorting projections. A part whose projection is built from one block is not affected.

Mechanism, read from the code (function names, because line numbers move):

1. A projection rebuild that does not fit one block writes several temporary projection parts `<name>_<block>.tmp_proj` under the new part (`MutateTask`, and `MergeTask` when it rebuilds a projection).
2. On a CAS disk a temporary projection part shares the disk transaction of its parent part (`IMergeTreeDataPart::getProjectionPartBuilder`: `use_parent_transaction` is true for a content-addressed storage). Its files become entries of the parent's staging.
3. `MergeProjectionPartsTask` merges the temporary parts level by level into further `.tmp_proj` parts and renames the last one to `<name>.proj`.
4. A consumed temporary part is destroyed. `IMergeTreeDataPart::removeIfNeeded` calls `DataPartStorageOnDiskBase::remove`, whose CAS branch calls `disk->removeSharedRecursive` on the disk, not on the part's transaction. The disk opens a separate transaction.
5. In `ContentAddressedTransaction::removeRecursive` a projection subdirectory of a part is a no-op ("virtual: the blobs go when the part's ref does"). Even without that, a separate transaction cannot see the parent's staging.
6. The entries of the consumed temporary parts stay in the parent's staging, and `publishStaging` puts them into the manifest.

## Goals {#goals}

1. After any operation that builds a projection from several temporary parts, the published manifest of the part lists no path with a `.tmp_proj` component.
2. `CHECK TABLE` passes on such a part.
3. The bytes of a consumed temporary part are released when it is consumed, not at commit: its local scratch files and staged store objects go, and they are not uploaded as blobs.
4. No change for a part on a disk that is not content-addressed.

## Non-goals {#non-goals}

- Repair of parts already published with `.tmp_proj` entries. They work, and a merge rewrites them. The changelog entry and the docs say how to find and rewrite them.
- A change to `MergeProjectionPartsTask` or other shared MergeTree code beyond the one CAS branch named below.
- Removal semantics for a nested directory whose files are committed in the part's base manifest. That stays a no-op.

## Approaches {#approaches}

| Approach | What | Verdict |
|---|---|---|
| A. Remove through the part's transaction | The CAS branch of `DataPartStorageOnDiskBase::remove` sends the removal of a nested projection directory to the transaction the storage holds; `ContentAddressedTransaction::removeRecursive` discards this transaction's staged entries under that directory | Chosen. The entries go when the part is consumed, with their payloads. The change sits in code that is already CAS-only |
| B. Filter at publication | `publishStaging` skips entries under a `*.tmp_proj/` directory | Rejected as the fix: the scratch files of every level stay until commit, and the rule is a name filter that hides whatever staged them. Kept as a debug assertion only (below) |
| C. Explicit clean-up in `MergeProjectionPartsTask` | The task removes consumed parts through the parent storage | Rejected: a change in shared MergeTree code for a CAS-only problem |

## Design {#design}

### Storage side {#storage-side}

`DataPartStorageOnDiskBase::remove`, CAS branch: when the storage is a projection storage that shares its parent's transaction, the removal goes through that transaction (the same route `executeWriteOperation` gives to other write operations of the storage). For every other storage, including a top-level part, the branch is unchanged: it calls `disk->removeSharedRecursive` exactly as today.

### Transaction side {#transaction-side}

`ContentAddressedTransaction::removeRecursive`, for a path that is a subdirectory of a part (`route.ref` not empty and `route.file` not empty):

- If this transaction has a staging for the part, erase every staged entry whose path is under that subdirectory, together with its binding in the staged payload map and in the borrowed source map. Erasing the last owner of a staged payload releases its local scratch file or staged store object, as it does on abandon.
- Entries of the part's committed base manifest are not touched and no removal mark is added. For them the call stays a no-op.
- If the transaction has no staging for the part, the call stays a no-op.
- On a transaction that is committed or failed the call does nothing and does not throw. It is reached from a destructor (`removeIfNeeded`).
- The call never touches the part's ref and never opens a build.

The helper that erases one entry with its bindings already exists for moves (`eraseEntry`); the directory form uses it.

### Assertion at publication {#assertion}

`publishStaging`, in debug and sanitizer builds only: `chassert` that no entry path of the manifest to publish has a directory component that ends in `.tmp_proj`. A release build does not check and does not filter. The assertion makes any other producer of such leftovers fail in tests instead of in a user's `CHECK TABLE`.

### Order and threads {#order-and-threads}

- A consumed temporary part is destroyed on the thread that runs the mutation or merge task, before the part's `commit`. The transaction is used by one thread at a time (the rule the class states for file registration).
- On cancellation or an exception the parts are destroyed while the transaction is being abandoned. Removal of staged entries from a transaction that is then destroyed is harmless; the staged payloads are released once either way.

## What must be found out first {#to-find-out}

The reproduction covered `MATERIALIZE PROJECTION` on a plain `MergeTree` table. Before the fix is written, the same check (manifest listing and `CHECK TABLE`) runs for these, and each result goes into the report of the work:

| Case | Expectation to confirm or refute |
|---|---|
| `ReplicatedMergeTree`, the replica that runs the mutation | leaks like the plain table |
| `ReplicatedMergeTree`, a replica that fetches the mutated part | receives the leaked entries, because a fetch copies the manifest |
| `ALTER ... UPDATE` or `DELETE` that rebuilds a projection | leaks when the rebuilt projection needs several blocks |
| A merge that rebuilds a projection (`deduplicate_merge_projection_mode = 'rebuild'`) with several blocks | leaks through `MergeTask` |
| `Packed` parent part | unknown |
| `INSERT` of a large block into a table with a projection | does not leak: an insert writes no temporary projection parts |

If a case leaks by a route other than `removeIfNeeded` of a consumed temporary part, the design is extended for that route before coding.

## Tests {#tests}

- Unit, `src/Disks/tests/gtest_ca_transaction.cpp`: stage files under `<part>/p_1.tmp_proj/`, `<part>/p_2.tmp_proj/` and `<part>/p.proj/`; remove the two temporary directories through the same transaction; commit. The manifest lists only `p.proj/*` and the top-level files. The scratch files of the removed entries are gone before commit. Variants: a borrowed (hard-linked) entry under the removed directory; removal of a nested directory that exists only in the committed base (no-op, the files stay in the next manifest); removal on a committed and on a failed transaction (no throw, no change).
- Unit: the same removal through a different transaction leaves the first transaction's staging unchanged (today's behaviour, pinned so that the storage-side change is what the fix depends on).
- Stateless, new test (`add-test`), tags `no-fasttest` only if needed: a table on a CAS disk, a part large enough for at least three temporary projection parts with the cheapest settings that give that, `MATERIALIZE PROJECTION`, then: the trace log shows that several temporary projection parts were merged (so the test cannot pass without exercising the path); the manifest of the part lists no `.tmp_proj`; `CHECK TABLE` returns 1; a query through the projection equals the same query with `optimize_use_projections = 0`. One table `Wide`, one `Compact`; one aggregating and one sorting projection.
- Stateless or integration, one per leaking case of the table above.
- The stateless test fails on the base without the fix (red first), shown in the report.

## Risks {#risks}

- A removal that reaches the transaction for a directory that is not a consumed temporary part (for example a projection dropped in the same mutation). The transaction side discards only staged entries of this transaction, so a committed projection of the base is never affected; a staged final `<name>.proj` would be discarded only if MergeTree itself asks to remove it.
- The parent storage's transaction may already be finished when a late destructor runs. Covered by the "does nothing on a finished transaction" rule and its test.
- Pull request 3142 changes the same file (`ContentAddressedTransaction.cpp`). This work starts from a base that has it, or is rebased onto it by a merge.

## Done when {#done-when}

- Every leaking case of the table has a test that is red on the base and green with the fix.
- The unit tests `CAS*:Cas*:ContentAddressed*` pass in release and ASan builds; the fast build compiles.
- The stateless CAS tests that use projections pass on a server built from the final tree.
- The changelog entry says what was wrong, since when, and how to rewrite an affected part (`OPTIMIZE ... FINAL` or any merge).
