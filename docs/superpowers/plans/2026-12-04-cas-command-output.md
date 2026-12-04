# CAS command output implementation plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or
> superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** The rows and summary lines of the CAS commands (`SYSTEM CAS GC RUN`, `GC REBUILD`, `FSCK`,
`DROP POOL MEMBER` and their offline twins) use the names, types and verdict columns of `system.cas_gc_log` and
`system.cas_log`.

**Architecture:** Only the surface changes: column and key names, types, a `status` + `reason_code` pair instead of
verdict words, dead columns removed, two `fsck` byte sums added. Each SQL result and its offline twin are generated
from one field table, as `kFsckFields` does today. What a command does, when it throws and its exit status stay.

**Tech stack:** C++ (`src/Interpreters/InterpreterSystemQuery.cpp`, `CAS/Tools/`, `programs/disks`), gtest,
stateless and integration tests, docs.

**Spec:** `docs/superpowers/reports/2026-12-04-cas-command-output-inventory.md`: the column tables of its section 2
("Proposed", "Act") are the specification of every rename; section 3 is the reading of `fsck`; section 4 the rules.
This plan overrides it where they differ (see "Decisions").

Worktree: `/home/mfilimonov/workspace/ClickHouse/cas-pr1`, branch `work/antalya-26.8/cas-observability`. `CAS/` is
`src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/`. `ISQ` is `src/Interpreters/InterpreterSystemQuery.cpp`.

## Decisions {#decisions}

- **Names change at once.** No alias columns, no compatibility copies.
- **Behaviour stays.** A command that throws today throws the same exception; a command that returns a row on a
  finding still returns it; exit statuses and error codes of the offline tools do not change. Rule 2 of the
  inventory ("a failed run returns a row") is NOT taken: it changes behaviour that scripts rely on.
- **Verdict.** `status` and `reason_code` use the `Enum8` types of `system.cas_gc_log` where the values are a
  subset (`GC RUN`: `Ok`; `Skipped` + `NotLeader`; `Deferred` + its reason). Where a command has its own reasons
  (`FSCK`, `DROP POOL MEMBER`) it gets its own `reason_code` enum with explicit numbers and a golden test; the
  `status` enum is the shared one.
- **`SYSTEM CAS FSCK`:** `status` is `Ok` when `FsckReport::clean` holds, else `Failed` with `reason_code` = the
  first hard finding in the fixed order the offline tool reports them (`programs/disks/CommandFsck.cpp:231-278`);
  `is_partial` is added and is 0 on the SQL path.
- **Dead columns go:** `clamped_shards` of `GC REBUILD` and its always-zero twin counter in the rebuild's log row;
  `performed`; `acquired_lease`, `deferred`, `outcome`; the three `entries_*` copies; `dedup_ratio` of the summary
  line.
- **`candidates_marked` goes** (the log dropped it); `pending_condemned` stays as `blobs_in_pipeline` (six tests
  poll it for 0); `pending_candidates` becomes `blobs_candidate`; `pending_retired` becomes `blobs_pending_delete`
  only if it is the same quantity as the log column (the implementer proves it from code; otherwise
  `blobs_condemned_pending`, and the difference is documented).
- **`GC RUN` gains** `round_attempt_id` (the join key to `system.cas_gc_log`) and `duration_microseconds` if
  `RoundReport` or the scheduler has them at the call site without new state; otherwise they are left out and
  reported.
- **`fsck` bytes:** `physical_bytes` splits into `blobs_listed_stored_bytes` and `intents_stored_bytes`; new
  `blobs_reachable_stored_bytes` (the sum of the sizes the existence check already reads, `CasFsck.cpp:1459-1496`);
  `referenced_logical_bytes` becomes `referenced_payload_bytes`. `dangling` splits into `blobs_missing` and
  `manifests_missing`. `stale_edge` is `Nullable` and `NULL` when the scan did not measure it.
- **Not in this step:** a row-per-finding `DETAIL` form; `cas-inspect` (wire vocabulary); the error code of a
  finding in `cas-fsck`; exact deduplicated payload bytes.

## Global constraints {#constraints}

- One field table per report feeds the SQL columns and the offline tool's line: the two cannot drift. A golden
  test pins the column list, order and types of each SQL result.
- Counters keep their populations: a rename never changes what is counted. Where two old names had different
  populations they keep different names.
- Enum values have explicit numbers.
- Allman braces; no `sleep`; comments only for a non-obvious reason; unit-test names start with `CAS`.
- Gates on the exact tree: `CAS*` in `build` and `build_asan` (filter exactly `CAS*`), Fast-test compile in
  `build_fast`; `ninja` without `-j`; logs in the build directory; one build at a time.
- Commits: exact files; trailers by hand, copied literally, no `-s`:
  `Signed-off-by: Mikhail Filimonov <mfilimonov@altinity.com>` then
  `Co-Authored-By: Claude Fable 5.2 <noreply@anthropic.com>`. No push.
- Docs headers carry explicit `{#anchor}`.

## Review focus {#review-focus}

1. A non-leader and a deferred `GC RUN` row: gauges that were 0 for "unknown" are `NULL`, never 0.
2. A reader that polled `pending_condemned = 0` to wait for a drain still terminates (`blobs_in_pipeline`).
3. `FSCK` on a pool with two kinds of hard findings: `reason_code` is the first in the fixed order; all counters
   are still in the row.
4. `DROP POOL MEMBER` with an unverified retirement: `status` `Failed`, `reason_code` `RetirementUnverified`,
   `is_member_retired` 0, counts present.
5. `blobs_reachable_stored_bytes` on a pool with a missing blob and with a blob referenced twice: the missing one
   adds nothing, the shared one is counted once.

## Tasks {#tasks}

### Task 1: `GC RUN`, `GC REBUILD`, `DROP POOL MEMBER` {#task-1}

**Files:** `ISQ` (three builders), `CAS/Gc/CasGc.{h,cpp}` (`RoundReport`, `RebuildReport`, the rebuild's log
counters, `clamped_shards`), `CAS/Tools/CasDecommission.{h,cpp}`, `programs/disks/CommandCaGcRebuild.cpp`,
`CommandCaDropMember.cpp`; their gtests; stateless tests and references that read these rows; integration tests;
docs pages that show the rows.

- [ ] Tests first: golden column lists; each verdict of `GC RUN` (`Ok`, not leader, deferred) with `NULL` gauges
  where not measured; rebuild row without the dead columns, with `is_forced`; decommission row for a verified and
  an unverified retirement; the offline tools print the same names in the same order as the SQL rows.
- [ ] Implement by the inventory's tables O1, O2, O4 / O7 and "Decisions".
- [ ] Move every reader in `src`, `tests`, `docs` (untruncated search for each old name; word match).
- [ ] Gates in `build`; stateless (CAS lane) and integration tests that read the rows.
- [ ] Commit: `Align GC RUN, GC REBUILD and DROP POOL MEMBER output with the CAS logs`.

### Task 2: `FSCK` {#task-2}

**Files:** `CAS/Tools/CasFsck.{h,cpp}` (field table, report fields, the two new sums),
`programs/disks/CommandFsck.cpp`, `ISQ` (builder), `CAS/ContentAddressedMetadataStorage.cpp` (`runFsckNow`), gtests
`gtest_cas_fsck*.cpp`, stateless and integration readers, docs.

- [ ] Tests first: golden column list; `status` / `reason_code` for a clean pool and for each hard finding, and
  for two findings at once; `blobs_missing` against `manifests_missing`; the byte columns on a fixture with a
  shared blob, a missing blob, an unreferenced blob and an intent; `stale_edge` `NULL` on the SQL path; summary
  line and SQL row carry one name per fact.
- [ ] Implement by the inventory's table O3 / O5 and "Decisions". `FsckReport::clean` becomes the product source
  of `status`; private copies of the hard-finding list in tests read `status`.
- [ ] Move every reader in `src`, `tests`, `docs`.
- [ ] Gates in `build`; stateless and integration tests that read `FSCK`.
- [ ] Commit: `Give SYSTEM CAS FSCK a verdict and names shared with the CAS logs`.

### Task 3: dry-run, migration tool, docs page {#task-3}

- [ ] `cas-gc-dryrun` and `cas-migrate-pool` keys by the inventory's O8 and O9 (names only; `is_migrated`,
  `is_completed` as fields).
- [ ] One docs section that lists every command's columns with a one-line meaning each (next to the existing
  `SYSTEM` statements page), and the rules of the inventory's section 4 as far as "Decisions" took them.
- [ ] Full gates: `build`, `build_asan`, `build_fast`.
- [ ] Commit: `Align the dry-run and migration tool output; document CAS command output`.

### Task 4: tooling and regression suite {#task-4}

- [ ] Tooling worktree (`utils/ca-soak`, `utils/cas-yardstick`, `utils/cas-grafana`): readers of the rows and
  summary keys; tool tests pass; every changed query or parser proven against a stand server (ports 19381-19383).
- [ ] Regression clone (`tmp/gc-bastille/research/observability/regression/repo`), local branch only: one
  version-keyed name map module (old name to new name for events, log columns, command columns, `fsck` keys), the
  two registries and the three `fsck` parsers moved onto it; nothing pushed.
