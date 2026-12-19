SOUND WITH CHANGES

Design reviewed: `docs/superpowers/specs/2026-12-19-cas-tmp-projection-leftovers-design.md`.
Code read: worktree `tmp/review_3142/wt` at `7023cfaa6679`. All `file:line` below are in that tree.
Nothing was built or run. Every claim is from reading code; the ones marked PREDICTION need an experiment.

Approach A works: I found no step of the mutation or merge that reads a consumed temporary part after
its destruction, and no holder that keeps one alive past the parent `commit`. Five changes are needed
before coding. None is a blocker.

## Findings {#findings}

### F1. major. "Assertion at publication": it fires on legitimate manifests {#f1}

Three producers of a `.tmp_proj` component reach `publishStaging` without any bug:

- Two existing unit tests publish such a fixture through `commitPartTx`
  (`src/Disks/tests/gtest_ca_transaction.cpp:980-988`, used at `:2053` and `:2075-2076`:
  `CASTransactionStagedCopies.ARewrittenCommittedProjectionReKeyedAwayLeavesItsName` and
  `.AProjectionRenameReadsTheBaseManifestOnce`). A `chassert` aborts them in debug and ASan builds.
- "No entry path of the manifest to publish" includes the base carry-forward of a repoint
  (`ContentAddressedTransaction.cpp:688-700`, `:739-740`). A part leaked by a pre-fix binary keeps its
  entries (non-goal 1), so any later repoint of it (`txn_version.txt`, `metadata_version.txt`) aborts a
  debug server.
- A clone or copy of a pre-fix leaked part restages the directory. `BackupImpl` recurses into every
  subdirectory and hard-links (`Backup.cpp:61-91`); `copyDirectoryContentIntoTransaction` recurses and
  writes fresh files (`DataPartStorageOnDiskBase.cpp:727-751`). So FREEZE, `ATTACH PARTITION FROM`,
  a no-op mutation clone, and a move to another CAS disk all stage `<x>.tmp_proj/*` legitimately. The
  cross-disk copy produces written payloads, so "written by this transaction" does not separate it
  from the bug either.

Change: check `st.entries` only, never the merged base. State that the assertion assumes no pre-fix
leaked part in the data of a debug build, or drop the assertion and rely on the stateless test. Name
the two fixtures that must change. The assertion and non-goal 1 conflict as written.

### F2. major. "Transaction side" and "Order and threads": a swallowed exception re-creates the leak {#f2}

`removeRecursive` starts with `checkOpAdmitted(CasOpClass::Remove)`
(`ContentAddressedTransaction.cpp:1422`), which throws 668 while the backing is uncertain.
`removeIfNeeded` logs and swallows it (`IMergeTreeDataPart.cpp:1195-1197`). The staged entries stay.
If the backing recovers before `commit`, the manifest is published with them, in a release build with
no check (the design says release "does not check and does not filter").

The rest of the new path is in memory: `exists` answers from `hasInFlightDirectory`
(`DataPartStorageOnDiskBase.cpp:1386-1391`, `ContentAddressedTransaction.cpp:1015-1035`), the temp
branch of `can_remove_callback` only logs (`IMergeTreeDataPart.cpp:2802-2806`), `eraseEntry` is a
vector and two map erases (`:359-364`), and `~StagedPartFilePayload` does not throw (`:241-252`).

Change: discard the staged entries before the admission gate (it is overlay-only work, like the
in-flight readers), and say in the design that the path then has no thrower. "Does not throw" as
written is not true while the gate is first.

### F3. major. "Tests": the stated knob does not exist, and one level is not enough {#f3}

- A mutation runs with a copy of the background context (`MutatePlainMergeTreeTask.cpp:207-208`,
  `MutateFromLogEntryTask.cpp:272-273`). The squash threshold is read from it
  (`MutateTask.cpp:2285-2288`, `:2302-2305`). `SETTINGS` on the `ALTER` does not reach it. "The
  cheapest settings that give that" means more than 2.1M projection rows per part for three temporary
  parts, unless the server profile is changed (an integration test, or a config override).
- Three temporary parts give one merge level. More than 10 (`max_parts_to_merge_in_one_level`,
  `MergeProjectionPartsTask.h`) give a second level, where the consumed parts are products of
  `MergeTask`. Their storage comes from a different site (`MergeTask.cpp:603-612`, not
  `getProjectionPartBuilder`) and `is_temp` is set late (`MergeProjectionPartsTask.cpp:133`). That
  needs over 10.5M rows at the default threshold: set a time budget, or lower the threshold in the
  server profile of an integration test.
- The unit test stages `p.proj/*` directly. Stage `p_1`, `p_2`, write `p_4.tmp_proj`, remove `p_1`
  and `p_2`, rename `p_4.tmp_proj` to `p.proj`, commit: that is the real order.
- The storage-side dispatch has no direct test. The pin "removal through a different transaction
  changes nothing" is green before and after. `gtest_projection_borrowed_transaction.cpp` already has
  the fixture for "a borrowed projection storage removes through the parent transaction".
- No stated way to list the manifest from a stateless test. `CHECK TABLE` is the working oracle
  (`checkDataPart.cpp:358-386` fails on any non-`.proj` directory); say so.

### F4. major. "The defect", "Non-goals": on `ReplicatedMergeTree`, `CHECK TABLE` detaches the part {#f4}

PREDICTION, from code, not run. The exception comes from the directory loop of `checkDataPart`
(`checkDataPart.cpp:358-386`, thrown at `ContentAddressedMetadataStorage.cpp:1981`), before the
projection loop, so `is_broken_projection` is false. Code 107 is not retryable
(`checkDataPart.cpp:118-126`). `checkPartImpl` then answers `TryFetchMissing`
(`ReplicatedMergeTreePartCheckThread.cpp:420-442`) and `checkPartAndFix` calls
`removePartAndEnqueueFetch` (`:504-520`). `CHECK TABLE` on a replicated table goes there
(`StorageReplicatedMergeTree.cpp:11095`).

Expected on a replica with a leaked part: log `Part ... looks broken. Removing it and will try to
fetch`, the part moves to `detached/broken_*`, a fetch is queued. With one replica there is nothing
to fetch from.

Change: add this row to the table and run it first. If confirmed, "they work" is wrong for
replicated tables, and the changelog must say not to run `CHECK TABLE` before the part is rewritten.

### F5. minor. "Transaction side": callers the change reaches besides the intended one {#f5}

`removeRecursive` on the parent transaction with a nested route is also reached by:

- `getProjectionPartBuilder`, stale-directory reclaim (`IMergeTreeDataPart.cpp:1646-1660`,
  through `executeWriteOperation`, `DataPartStorageOnDiskBase.cpp:1346-1349`). With the change it
  discards staged files of that directory. That is what the caller asks for; today it is a no-op.
- `DataPartStorageOnDiskBase::rename` with `remove_new_dir_if_exists` (`:958-972`). The existence
  check is on the disk, not the transaction, so for a new `tmp_*` part it is false. Not reachable
  for the final rename today.

Not reached: the text index scratch storage (its transaction is committed and reset before
`removeRecursive`, `MutateTask.cpp:2558`, `:2631-2632`), `clearDirectory`, DROP or CLEAR PROJECTION
(no removal call on a projection storage; the hard-link loop skips the directory).

Change: list both in "Risks". State that a path naming a file, not a directory, stays a no-op
(match on `file + "/"`).

### F6. minor. "Storage side": name the predicate {#f6}

"The same route `executeWriteOperation` gives" would also catch a top-level part whose own
transaction is open (`DataPartStorageOnDiskBase.h:283-289`). The predicate must be
`has_shared_transaction` (`DataPartStorageOnDiskBase.cpp:151`), which implies `transaction != nullptr`
for the storage's life (`DataPartStorageOnDiskFull.cpp:257-276`).

### F7. minor. "Transaction side": two outcomes not stated {#f7}

- A staged rewrite of a file that the base also holds, under the removed directory: the staged entry
  goes, the base entry reappears in the next manifest. `unlinkFile` and the nested rename do the
  opposite (`markVacatedInBase`, `:2054-2056`, `:1703`). State that the difference is deliberate
  (a destructor must not remove committed data) and add the test.
- `has_finalized_file_write` stays true after the erase. It is harmless because both readers of the
  flag also need a top-level staged entry (`:668-671`, `:1778`). Say so.

### F8. minor. "The defect": precision {#f8}

- Step 2 has a second site: `MergeTask.cpp:603-612` builds the storage of every merged temporary part.
- Step 6: the leftovers are also uploaded (`:624-633`). With more than 10 temporary parts the cost is
  one projection copy per merge level, not one.
- "A merge rewrites them" is false before the fix for a merge that itself rebuilds the projection
  (`MergeTask.cpp:1415-1482`: row-reducing merges in `rebuild` mode, `materialize_projections_on_merge`,
  expired columns). A hard-linking mutation does clean them (`MutateTask.cpp:3238`).

## Answers to the eight questions {#answers}

**1. The six steps.** All six hold: `IMergeTreeDataPart.cpp:1634`; `MergeProjectionPartsTask.cpp:63-134`;
`IMergeTreeDataPart.cpp:1156-1186` then `DataPartStorageOnDiskBase.cpp:1053-1057`;
`DiskObjectStorage.cpp:691-696`; `ContentAddressedTransaction.cpp:1507-1510`; `:581`.
The final rename leaves nothing: the nested branch of `moveDirectory` re-keys every entry and its
payload and source bindings (`:1685-1708`, `rekeyEntry` `:366-377`) and refuses a staged destination.
Missing from the chain: the second storage site and the upload cost (F8).

**2. Storage side.** Yes. The projection storage copies the parent's `DiskTransactionPtr` at creation
(`DataPartStorageOnDiskFull.cpp:57`), so it is never null and outlives the parent's `reset`. The call
resolves to `DiskObjectStorageTransaction::removeSharedRecursive` (`:202-222`), applied at once
(`addOperation` `:114-120`, `ContentAddressedMetadataStorage.h:327`), then
`ContentAddressedTransaction::removeRecursive`. `DataPartStorageOnDiskBase::remove` has one caller,
`IMergeTreeDataPart::remove`, which throws for a non-temporary projection (`:2820-2821`). With
`has_shared_transaction` as the predicate no top-level, detached, dropped or rolled-back part changes.

**3. Transaction side.** Enough. Before `commit` nothing else refers to an entry: the build holds no
per-entry state for a written file (`:1068-1093`), uploads start in `publishStaging`, readers hold the
payload by `shared_ptr`, the inline reservation dies with the last holder. A borrowed entry leaves a
dependency record in the build, the same shape `unlinkFile` already creates. Order: a part is popped
into `selected_parts`, the sub-merge finishes inside `executeHere`, the task object and the future
part are scoped to the branch, the parts die at function return (`MergeProjectionPartsTask.cpp:38-43`,
`:81-121`). Each part is consumed once; a forwarded part is moved, not destroyed.

**4. Destructor context.** Only the admission gate can throw (F2). After `commit`: not on the success
path, since every temporary part is consumed before the final rename; the rule is defensive and
equals today's no-op. Other thread: I found no holder outside the task (future part, pipeline
sources, both task-scoped); on failure the task is already dead. This is an enumeration, not a proof;
a TSan run of the stateless test would confirm it.

**5. Assertion.** Yes, it fires in existing tests and on legitimate manifests (F1). Producers of the
suffix: `IMergeTreeDataPart.cpp:1629`, `MergeProjectionPartsTask.cpp:119`; re-stagers: clone and copy
of an already leaked part.

**6. Table.** Same route (`removeIfNeeded`) for: replicated mutation, `UPDATE`/`DELETE`/TTL/apply-patches
mutations, merge rebuild (`MergeTask.cpp:1600-1605`, `:1642-1647`), vertical merges (temporaries are
built in the horizontal stage), `Packed` parent (`remove` is not overridden). Fetch: leaks only by
relink (`DataPartsExchange.cpp:448`); a streamed fetch sends files from `checksums.txt`. Insert: no
temporaries (`MergeTreeDataWriter.cpp:1071`). No route other than `removeIfNeeded` found. Add: two
merge levels (F3), replicated `CHECK TABLE` (F4), server restart with a leaked part (not run),
clone/FREEZE/move of a leaked part (propagates, does not create). Projections of projections do not
exist (`MergeTreeDataPartBuilder.cpp:144`). A retried mutation starts a new transaction; nothing staged survives.

**7. A against B and C.** Keep A. It is the only one that frees scratch between levels: B holds
(levels + 1) copies of the projection until `commit`, A holds two. B is the safe direction for the
manifest (it cannot under-filter, and over-filtering removes nothing a part uses), but with F2 applied
A has no production failure path I can find, so a second mechanism is not justified. Making the
nested rename drop its siblings needs a name pattern per projection. Not sharing the parent
transaction publishes and uploads every temporary part. Both are worse.

**8. Tests.** The first unit test and the stateless test are red on the base. The pins are green on
both sides. Untested: the storage-side dispatch, the second merge level, the staged-over-base case,
the gate-throws case (F2), replicated `CHECK TABLE`.

## Not covered {#not-covered}

- Nothing was executed. F4 and the thread claim are code readings.
- `Packed` on a CAS disk: whether it is supported at all was not checked.
- Behaviour of a leaked part at server restart.
- Whether PR 3142's changes to `moveFile` interact: I read the tree with it merged, not the diff.
