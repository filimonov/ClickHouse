# Temporary projection leftovers in a CAS manifest: implementation plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A projection rebuild on a CAS disk publishes a manifest without `*.tmp_proj/*` entries, and `CHECK TABLE` passes on the part.

**Architecture:** `MergeProjectionPartsTask` discards each merged temporary projection part through its own data part storage, which routes to the parent's CAS transaction. `ContentAddressedTransaction::removeRecursive` learns to drop this transaction's staged entries under a nested directory of a part. The destructor path is unchanged.

**Tech stack:** C++ (ClickHouse, Altinity fork), gtest, stateless `.sh` tests.

**Spec:** `docs/superpowers/specs/2026-12-19-cas-tmp-projection-leftovers-design.md` (in the `cas-gc-rebuild` branch of the fork). Evidence: `docs/superpowers/cas/reports/2026-12-19-tmp-proj-leak/`.

## Global constraints

- Base: `antalya-26.8` (`8d82ccf86e4c` or newer). Branch `fix/antalya-26.8/cas-tmp-projection-leftovers` in a new worktree made by `create_subtree_branch.sh`. One pull request to `antalya-26.8`.
- Shared MergeTree code: the only edit is in `src/Storages/MergeTree/MergeProjectionPartsTask.cpp`, under `isContentAddressed`. No other file outside `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/`, `src/Disks/tests/`, `tests/queries/0_stateless/` and `docs/en/antalya/cas/operations/troubleshooting.md` changes.
- No assertion and no filter at publication. No change to `DataPartStorageOnDiskBase::remove`, `IMergeTreeDataPart::removeIfNeeded` or `discardStagingOf`.
- `content_removed` marks are neither added nor cleared by the discard. `has_finalized_file_write` is not reset.
- Allman braces. Comments say why, one or two lines, no history and no task references. "exception", not "crash". Function names without `()`.
- Commits: no amend, no rebase; exact paths (`git commit -F <file> -- <paths>`); trailers typed by hand: `Signed-off-by: Mikhail Filimonov <mfilimonov@altinity.com>` then `Co-Authored-By: Claude Sonnet 5.5 <noreply@anthropic.com>`. Nothing is pushed.
- Builds: `ninja` without `-j`, under `flock /home/mfilimonov/workspace/ClickHouse/master/tmp/ninja.lock`, output to a log in the build directory, `ENABLE_RUST=OFF`. Temporary files in `tmp/`, never `/tmp`.
- Tests: no `no-*` tags beyond what the neighbouring CAS projection tests carry. A test that expects a `LOGICAL_ERROR` is a death test; none is planned here.
- Unit test filter for the gate: exactly `CAS*:Cas*:ContentAddressed*`.

## Review focus

1. A discard while the mount lease is uncertain: the staged entries must still go, and nothing must touch the store (Task 1).
2. A directory with both staged entries and entries of the committed base: only the staged ones go; the base ones are in the next manifest (Task 1).
3. A rebuild with more than ten temporary parts (two merge levels): no leftover from either level (Task 3).
4. A failed discard: the mutation fails and is retried; no manifest with leftovers is published (Task 2, by code reading and the unit test of Task 1; no failpoint is added).
5. A part that already carries leftovers from an older server: `OPTIMIZE ... FINAL` on the fixed server publishes a clean manifest (Task 3).

---

### Task 1: The transaction drops its staged entries under a nested directory

**Files:**
- Modify: `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/ContentAddressedTransaction.cpp` (`removeRecursive`, new helper next to `eraseEntry`)
- Modify: `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/ContentAddressedTransaction.h`
- Test: `src/Disks/tests/gtest_ca_transaction.cpp`

**Interfaces:**
- Produces: `removeRecursive(path)` where `path` is `<table>/<part>/<dir>` or `<table>/<part>/<dir>/` drops this transaction's staged entries under `<dir>/`. Task 2 relies on this through `DataPartStorageOnDiskBase::removeRecursive`.
- New private helper: `void ContentAddressedTransaction::eraseStagedEntriesUnder(PartStaging & st, const std::string & dir_prefix)`; `dir_prefix` ends with `/`; it calls `eraseEntry` for every entry whose path starts with it.

- [ ] **Step 1: Write the failing tests** in `gtest_ca_transaction.cpp`, next to the existing `.tmp_proj` fixtures (`grep -n tmp_proj`), using the same fixture and helpers:

  - `CASTransactionNestedRemove.DropsStagedEntriesOfTemporaryProjections`: stage `a.bin`, `p_1.tmp_proj/x.bin`, `p_2.tmp_proj/x.bin`, `p.proj/x.bin`; `removeRecursive` of `p_1.tmp_proj/` and `p_2.tmp_proj`; commit. Manifest paths equal `{a.bin, p.proj/x.bin}`.
  - `...DropsBorrowedEntry`: one entry under the directory staged by hard link from another part; after the discard and commit it is absent and the commit confirms no source for it.
  - `...KeepsCommittedBaseEntries`: a committed part with `p.proj/x.bin`; a new transaction calls `removeRecursive` of `p.proj/` and stages `b.bin`; the next manifest still lists `p.proj/x.bin`.
  - `...StagedOverBase`: base has `d/x.bin`; the transaction stages `d/y.bin`; discard of `d/`; next manifest has `d/x.bin` and not `d/y.bin`.
  - `...WorksWhileAdmissionRefuses`: with the mount in the state that makes `checkOpAdmitted(CasOpClass::Remove)` throw (use the helper the existing admission tests of this file or of `gtest_ca_*lease*` use), the discard does not throw and the entries are gone.
  - `...NoOpOnFinishedTransaction`: after `commit`, and separately on a transaction whose commit failed, the call does not throw and changes nothing.
  - `...OtherTransactionDoesNotSeeStaging`: `removeRecursive` of the same path on a second transaction leaves the first one's manifest unchanged (`p_1.tmp_proj/x.bin` is published). This pins today's behaviour for the path `disk->removeSharedRecursive` takes.

- [ ] **Step 2: Build `unit_tests_dbms`, run `--gtest_filter='CASTransactionNestedRemove.*'`.** Expected: the first, second, fourth and fifth fail (entries still present or exception 668); the others pass.

- [ ] **Step 3: Implement.** In `removeRecursive`, before the `checkOpAdmitted` call: if the transaction is neither committed nor failed, resolve the route the same way the single-part branch below does; when the route names a part and a non-empty file path inside it, and `stagings` holds a staging for that part, call `eraseStagedEntriesUnder` with the file path normalized to end with `/`, then return. When there is no staging for the part, fall through to the existing code (which is a no-op for this shape). Route resolution must not access the store; if the existing resolver can, parse the path with `Cas::parsePartFilePath` instead. Comment at the branch, two lines: why it runs before the admission check, and that `has_finalized_file_write` stays set.

- [ ] **Step 4: Run `--gtest_filter='CASTransactionNestedRemove.*:CAS*:Cas*:ContentAddressed*'`.** Expected: all pass; the two older `.tmp_proj` fixture tests unchanged.

- [ ] **Step 5: Run `ci/jobs/scripts/check_style/check_cpp.sh`** on the tree; expected no output for the changed files. Commit the three files: `Drop staged entries of a removed nested directory in a CAS transaction`.

### Task 2: Discard merged temporary projection parts

**Files:**
- Modify: `src/Storages/MergeTree/MergeProjectionPartsTask.cpp`
- Test: `tests/queries/0_stateless/<n>_cas_projection_rebuild_no_leftovers.sh` and `.reference` (create with `./tests/queries/0_stateless/add-test cas_projection_rebuild_no_leftovers.sh`)

**Interfaces:**
- Consumes: Task 1 behaviour through `IDataPartStorage::removeRecursive` of a temporary projection part's storage (`DataPartStorageOnDiskBase::removeRecursive` runs `disk.removeRecursive(root_path / part_dir)` inside `executeWriteOperation`).

- [ ] **Step 1: Write the failing stateless test.** Model the table definition, the manifest listing and the tags on `05391_cas_packed_projection_merge.sh` and on `run1.sql` of the evidence directory. For each of four tables (`Wide` and `Compact` by `min_bytes_for_wide_part`; aggregating and sorting projection): insert 1200000 rows in one part; `ALTER TABLE ... ADD PROJECTION`; `ALTER TABLE ... MATERIALIZE PROJECTION ... SETTINGS mutations_sync = 2`; then print:
  - the number of manifest entries of the active part whose path contains `.tmp_proj` (expected `0`);
  - `CHECK TABLE` (expected `1`);
  - whether a query through the projection equals the same query with `optimize_use_projections = 0` (expected `1`);
  - after `SYSTEM FLUSH LOGS text_log`: whether `text_log` has a `MergeProjectionPartsTask` line `Merged N parts in level` for this table with `N > 1` (expected `1`; without it the test proves nothing).

  Add one `ReplicatedMergeTree` table with the same steps, and one case with `ALTER TABLE ... UPDATE` on a table that already has the projection (`mutations_sync = 2`).

- [ ] **Step 2: Run the test on a server built from Task 1's tree.** Expected: FAIL, the `.tmp_proj` counts are above 0 and `CHECK TABLE` prints 0.

- [ ] **Step 3: Implement.** In `MergeProjectionPartsTask::executeStep`, in the `selected_parts.size() > 1` branch, after `next_level_parts.push_back(executeHere(tmp_part_merge_task))`: when `new_data_part->getDataPartStorage().isContentAddressed()` (use the predicate `IMergeTreeDataPart::getProjectionPartBuilder` uses), call `getDataPartStorage().removeRecursive()` on every part of `selected_parts`. Comment, two lines: the temporary parts share the parent's transaction on such a disk, so their staged files must leave it here; the part destructor cannot report a failure.

- [ ] **Step 4: Rebuild the server, run the new test and every stateless test whose name matches `*cas*proj*` or `*projection*cas*`.** Expected: all pass.

- [ ] **Step 5: Style check, then commit** the three files: `Discard merged temporary projection parts from the CAS transaction`.

### Task 3: Cover the remaining routes and the second merge level

**Files:**
- Test: `tests/queries/0_stateless/<n>_cas_projection_rebuild_routes.sh` and `.reference` (`add-test`)

- [ ] **Step 1: Write the test**, same four printed lines per case as in Task 2:
  - lightweight `DELETE` with `lightweight_mutation_projection_mode = 'rebuild'`;
  - `OPTIMIZE ... FINAL DEDUPLICATE` with `deduplicate_merge_projection_mode = 'rebuild'` over two parts of 700000 rows each;
  - a part with leftovers made on purpose is not available on a fixed server, so the "old part" case is a merge: after the cases above, `OPTIMIZE ... FINAL` and the same four lines;
  - two merge levels: a part of 12000000 narrow rows (`UInt32` key, one `UInt8` value; more than ten blocks of 1048449 rows), `MATERIALIZE PROJECTION`; additionally print whether `text_log` shows `in level 1` for the table. If the server has a setting that lowers the block size of the rebuild or the `max_parts_to_merge_at_once` of this task, use it and a smaller part instead, and say so in a comment.
  - A case whose rebuild turns out not to produce several temporary parts on this server (the `text_log` line prints 0) is removed from the test and named in the commit message with the reason.

- [ ] **Step 2: Run on the server from Task 2.** Expected: PASS. Run the same file on a server built from the base commit (binary `/home/mfilimonov/workspace/ClickHouse/master/tmp/obs-eval/bin/clickhouse-38bfabf59d6a` is close enough) and record which cases print leftovers there: each kept case must be red on it.

- [ ] **Step 3: The whole test must run in under 60 seconds on a release build.** If the two-level case alone takes longer, move it to a separate file tagged `long`.

- [ ] **Step 4: Commit** the test files: `Test projection rebuild routes on a CAS disk for temporary leftovers`.

### Task 3b: Document how to attach a prefixed detached part

**Files:**
- Modify: `docs/en/antalya/cas/operations/troubleshooting.md` (new section at the end, anchor `{#attach-prefixed-detached-part}`)

- [ ] **Step 1: Add the section.** Content: the four-step recipe tested in `docs/superpowers/cas/reports/2026-12-19-tmp-proj-leak/DETACHED-RECIPE-REPORT.md` (find the part and the table path; stop the server; `clickhouse-disks ... move <table path>/detached/<prefixed> <table path>/detached/<plain>`; start and `ATTACH PART`), the notes on the new block number, on duplicate rows between a `covered-by-broken_` part and its `broken_` cover, and on rebuilding a projection, and why a single-replica `CHECK TABLE` needs it. Invocation form as in `operations/debugging.md` (`clickhouse-disks -C config.xml --disk cas --query '...'`). The page states current behaviour only; it does not mention older servers.
- [ ] **Step 2: Check** that every command of the section matches the tested run, the header has its anchor, and the page's other anchors are unchanged (`git diff` shows additions only).
- [ ] **Step 3: Commit** the file: `Document attaching a prefixed detached part on a CAS disk`.

### Task 4: Gates and the pull request text

- [ ] **Step 1: Gates on the final tree:** release unit tests and ASan unit tests with filter `CAS*:Cas*:ContentAddressed*` (0 sanitizer reports), the Fast build, the C++ style check, the style checks of `ci/jobs/check_style.py` for the new tests.
- [ ] **Step 2: Stateless tests on a server built from the final tree:** every test matching `*cas*`.
- [ ] **Step 3: Write the pull request body** by `.github/PULL_REQUEST_TEMPLATE.md` to `tmp/proj-leftover/PR-BODY.md`: category "Bug Fix"; changelog entry that names the operations that created affected parts, the effect of `CHECK TABLE` on a `ReplicatedMergeTree` table, and the operator advice (rewrite such parts with `OPTIMIZE ... FINAL` on a fixed server before running `CHECK TABLE`); `ci_regression_cas` ticked. Not pushed, no pull request opened.
