# `system.cas_gc_log`: one vocabulary with `cas_log` and `cas_gc`: design and plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or
> superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `system.cas_gc_log` uses the names, statuses and ids of `system.cas_log` and `system.cas_gc`, says how
each phase ended, shows the operator facts as columns, and keeps in `phase_metrics` only keys with one meaning.

**Architecture:** A rename and cleanup of the log record and its table. No change of what GC does, of its order or
of its concurrency. Phase names and key names have one source used by the log and by `system.cas_gc`.

**Tech stack:** C++, `SystemLog`, gtest, stateless and integration tests.

**Spec:** this file. Fact base (verified against the code at `1bda30395059`):
`tmp/gc-bastille/research/observability/GCLOG-MAP.md` and `GCLOG-KEY-MAP.tsv` (175 keys: what each counts, where it
is set, who reads it, audience). Review of an older proposal, whose findings this plan takes:
`tmp/gc-bastille/review/observability/astra_gclog.findings.txt`. The older proposal (Appendix C of
`docs/superpowers/specs/2026-12-03-cas-observability-appendices.md`) is not a source: several of its definitions
are wrong.

Worktree: `/home/mfilimonov/workspace/ClickHouse/cas-pr1`, branch `work/antalya-26.8/cas-observability`. `CAS/` is
`src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/`.

## Rules {#rules}

1. **Nothing but the log changes.** No phase body is restructured, no wait is added, no request is added, the
   order of work stays. A counter may move to the place where its fact becomes known only when that is a local
   move of an increment.
2. **A name says what the code counts.** Where the map shows a name that promises more than the increment site
   does, the name changes, not the code.
3. **One meaning per key name** across all phases. Units in the name where not a count: `_bytes`,
   `_microseconds`; flags start with `is_`.
4. **Three audiences** (the map's column, to be re-judged per key by rule): *operator* facts become columns when
   the code has them at hand; *investigation* keys stay in `phase_metrics`; *developer* keys (invariant checks,
   internals of one algorithm, constants, duplicates of another key, of a column or of a `ProfileEvents` event)
   are removed. A developer key that a unit test reads stays only if the test cannot assert the same fact
   another way; otherwise the test moves to the other way.
5. **No list of phases or keys in a column comment.** `SystemLog` rotates the table when a comment changes. The
   lists live in the docs page.

## Columns {#columns}

Row kinds: `RoundStart`, `PhaseFinish`, `RoundFinish`. Rows of one attempt join on
(`hostname`, `disk_name`, `round_attempt_id`).

| Column | Type | Rows | Was |
|---|---|---|---|
| `hostname`, `event_date`, `event_time`, `event_time_microseconds` | as today | all | same |
| `query_id` | `String` | all | new: the `SYSTEM CAS GC RUN` query of a manual round |
| `thread_id`, `thread_name` | `UInt64`, `String` | all | new |
| `disk_name`, `server_root_id`, `gc_id` | as today | all | same |
| `event_type` | `Enum8('RoundStart' = 1, 'PhaseFinish' = 2, 'RoundFinish' = 3)` | all | `Start`, `Phase`, `Finish` |
| `round_attempt_id` | `String` | all | `round_id` |
| `round_number` | `UInt64` | all, 0 until known | `round` |
| `is_committed` | `UInt8` | `RoundFinish` | new: this attempt replaced `gc/state`; today a nonzero `round` on a failed row is the only sign |
| `trigger` | as today | all | same |
| `status` | `Enum8('Ok' = 1, 'Skipped' = 2, 'Deferred' = 4, 'Failed' = 5)` (numbers of `cas_log`) | all | `outcome` |
| `reason_code` | `Enum8('None' = 0, 'NotLeader' = 1, 'TooFewChanges' = 2, 'TransientError' = 3, 'Cancelled' = 4)` | `PhaseFinish`, `RoundFinish` | new |
| `error_code`, `error` | `Int32`, `String` | `PhaseFinish`, `RoundFinish` | same |
| `duration_microseconds` | `UInt64` | `PhaseFinish`, `RoundFinish` | `duration_ms` and `phase_duration_microseconds` |
| `phase` | `LowCardinality(String)` | `PhaseFinish` | same type; new names |
| round counters | `UInt64` | `RoundFinish` | see below |
| operator facts | see below | `RoundFinish` | were keys |
| `ProfileEvents` | `Map(LowCardinality(String), UInt64)` | `PhaseFinish`, `RoundFinish` | same; the stale comment that says GC worker requests are missing is corrected |
| `phase_metrics` | `Map(LowCardinality(String), UInt64)` | `PhaseFinish` | same; fewer keys, new names |

`status` and `reason_code`, from the old `outcome`:

| Old | `status` | `reason_code` |
|---|---|---|
| `Unknown` on the start row | `Ok` | `None` |
| `Success` | `Ok` | `None` |
| `NotALeader` | `Skipped` | `NotLeader` |
| `Deferred` | `Deferred` | `TooFewChanges` |
| `Aborted` | `Failed` | `TransientError` |
| `Stopped` | `Failed` | `Cancelled` |
| `Error` | `Failed` | `None` (`error_code` says which) |

A `PhaseFinish` row has `Ok` when the phase returned, `Failed` when an exception ended it. The row of a failed
phase is written by the timer during unwinding, with the keys set so far, `reason_code` `None` and an empty
`error`: the exception is on the `RoundFinish` row. No "open record" passed to a catch boundary. `Ok` does not
mean the phase did useful work: a cleanup phase that catches a store error returns normally; its `is_*` keys say
so. `system.cas_gc` shows `last_round_status` and `last_round_reason_code` with the same two enums.

Round counters, named for what the increment sites count (map, "Finish columns"):

| Column | Counts | Was |
|---|---|---|
| `blobs_condemned` | blobs this attempt marked for deletion | `entries_condemned`; `candidates_marked` is the same value and is removed |
| `blobs_scheduled_for_deletion` | condemned blobs whose deletion intent this attempt confirmed | `entries_intent_confirmed` |
| `blobs_deleted` | deletes the store answered "removed" | `objects_deleted` |
| `blobs_already_absent` | deletes the store answered "gone" | `objects_absent` |
| `blobs_replaced` | deletes refused because the body has a newer version | `objects_replaced` |
| `blobs_spared` | condemned blobs referenced again and left alone | `objects_spared` |
| `blob_delete_failures` | failed `HEAD`s, failed deletes and rejected delete jobs | `entries_body_delete_failed` |
| `blob_deletes_answered` | deletes that got any answer; kept because on a failed round it is not the sum of the three above | `entries_bodies_deleted` |
| `manifests_deleted` | manifests of removed parts whose batch delete returned (removed or already absent: a batch cannot tell) | same |
| `mounts_fenced` | mounts with an expired lease that this attempt fenced | `fence_outs` |
| `anomalies` | as today | same |

The three `ALIAS` columns are removed. If the map shows that a counter is only added after a later step that can
fail (it does for the blob answers and for released manifests), move the increment to where the answer is applied
when that is a local move (rule 1); otherwise leave it and say so in the docs page.

Operator facts as columns, each only if the code has the value where the finish record is filled; otherwise it
stays a key and the report says why:

| Column | Type | From key (phase) |
|---|---|---|
| `is_deletion_suppressed` | `UInt8` | `suppress_destructive` (`fold_reduce`) |
| `namespaces_held` | `UInt64` | `tables_held` (`fold_ref_intake`) |
| `namespaces_in_frontier`, `namespaces_proven` | `UInt64` | `frontier_namespaces`, `frontier_proven` |
| `blobs_pending_delete` | `UInt64` | `pending_rows` (`fold_reduce`): what the new seal holds, committed only when `is_committed` |

Not added, because the code has no value today: why deletion is suppressed, bytes reclaimed, bytes pending, which
budget stopped a phase (beyond the existing flags). They belong to the pool statistics work.

## Phase names {#phases}

One function gives the name of a phase; the log and `system.cas_gc` use it.

| Today | New |
|---|---|
| `lease` | `AcquireLease` |
| `pre_fold_ref_drain` | `ReconcileNamespaceCatalog` |
| `heartbeat_floor` | `CheckMountLeases` |
| `defer_decision` | `PlanFold` |
| `parent_seal_read` | `LoadParentRuns` |
| `fold_ref_group` | `GroupRefObjects` |
| `fold_seal_read` | `LoadFoldState` |
| `fold_ref_intake` | `ReadRefChanges` |
| `intent_sweep_list` | `ListDeletionIntents` |
| `fold_reduce` | `ReduceBlobReferences` |
| `fold_seal_write` | `WriteFoldSeal` |
| `pending_deletes` | `DeleteScheduledBlobs` |
| `round_commit` | `CommitRound` |
| `handoff_reclaim` | `ReclaimUnusedGenerations` |
| `manifest_deletes` | `DeleteRemovedPartManifests` |
| `orphan_sweep` | `DeleteOrphanManifests` |
| `namespace_cleanup` | `DeleteRemovedNamespaceObjects` |
| `ref_object_cleanup` | `DeleteFoldedRefObjects` |

A phase in the code that is not in this table gets a `<Verb><Object>` name by the same pattern and is listed in
the report.

## `phase_metrics` keys {#keys}

The implementer decides every key by rules 2 to 4 and writes the result as a table in the docs page
(phase, key, meaning) and as a golden list in a unit test. Fixed decisions:

- Keys that are constants (`walk_plan_builds`, `fold_seal_reads`, `seal_reads`, `redundant_reads`) and keys that
  duplicate another key, a column or a `ProfileEvents` event: removed.
- Names with several meanings (`namespaces_seen`, `deleted`, `listed`, `list_budget_keys`, `suppressed`): one name
  per meaning. The flag for a closed destructive gate is `is_deletion_suppressed` in every phase that has it.
- Vocabulary of `cas_log`: `tables_*` becomes `namespaces_*`; `bodies` becomes `blobs`; `janitor_*` and
  `dead_namespace_*` become `removed_namespace_*`; `logs_applied` becomes `ref_logs_applied`; a count of requests
  says the request (`candidate_head_requests_issued`).
- Names that overpromise: `generations_pruned` counts generations the cursor passed: `generations_visited`;
  `generations_reclaimed` is incremented before the check that reclamation can run: `generations_reclaim_attempted`
  or move the increment (rule 1); read-ahead `*_apply_microseconds` is elapsed time between reads, named so.
- `test_cas_gc_s3` asserts on `suppressed` of `namespace_cleanup`, which is never set there and reads 0 as an
  absent key: the assertion is made real or removed.
- The live keys of `system.cas_gc` (task 3 of the live table) take the new names from the same constants.

## Global constraints {#constraints}

- Allman braces; no `sleep`; comments only for a non-obvious reason; unit-test names start with `CAS`.
- Gates: `CAS*` in `build` and `build_asan` (filter exactly `CAS*`), Fast-test compile in `build_fast`; `ninja`
  without `-j`; logs in the build directory; one build at a time.
- Commits: exact files; trailers by hand, no `-s`: `Signed-off-by: Mikhail Filimonov <mfilimonov@altinity.com>`
  then `Co-Authored-By: Claude Fable 5.2 <noreply@anthropic.com>`. No push.
- Docs headers carry an explicit `{#anchor}`.

## Review focus {#review-focus}

1. A phase that throws: one `PhaseFinish` row with `Failed` and the keys set so far; the timer's destructor must
   not throw; the `RoundFinish` row follows with the error.
2. A round that fails after its commit: `is_committed` 1, `status` `Failed`.
3. `SYSTEM CAS GC RUN` on a server that does not lead: `Skipped` / `NotLeader`, no phase rows after the lease.
4. A reader of an absent key gets 0: no test may pass on a key that no longer exists (search every reader).
5. An upgrade: the table of the old structure is rotated to `cas_gc_log_N`; nothing reads the old one.

## Tasks {#tasks}

### Task 1: record, columns, statuses, phase rows on failure {#task-1}

**Files:** `CAS/Gc/CasGcRoundLogRecord.h`, `src/Interpreters/ContentAddressedGarbageCollectionLog.{h,cpp}`,
`CAS/Gc/CasGcScheduler.cpp`, `CAS/Gc/CasGcPhaseTimer.h`, `CAS/Gc/CasGcLiveState.h`,
`src/Storages/System/StorageSystemCasGc.cpp`, `CAS/ContentAddressedMetadataStorage.cpp`, the gtests of the GC log
and of the live state.

- [ ] Tests first: golden column list; the status table above, one test per old outcome; `is_committed` for a
  round failing after its commit; a throwing phase writes one `Failed` row with its keys; the timer's destructor
  does not throw when the sink throws; `system.cas_gc` shows the same status and reason.
- [ ] Implement. Counters renamed; duplicates and aliases removed; the operator columns filled.
- [ ] Gates in `build`. Commit: `Give system.cas_gc_log the statuses and ids of system.cas_log`.

### Task 2: phase names and keys {#task-2}

**Files:** a new `CAS/Gc/CasGcPhaseNames.h` (phase names and key name constants), `CAS/Gc/CasGc.cpp` and callees,
`CAS/Gc/CasGcReadAhead.*` if keys live there, the gtests that read phases and keys.

- [ ] Tests first: golden list of phase names; golden list of (phase, key); no key name with two meanings (the
  list itself proves it); the live table publishes the new names.
- [ ] Implement by the rules; every string literal of a phase or key replaced by a constant.
- [ ] Gates in `build`. Commit: `Rename GC phases and phase metrics by what they do and count`.

### Task 3: readers and docs {#task-3}

- [ ] Every reader in `tests/` and `docs/` of the worktree (untruncated search for `cas_gc_log`, `phase_metrics`,
  each old column and phase name). Readers in `utils/ca-soak` and `utils/cas-yardstick` of the master worktree are
  listed in the report with old and new names, not edited.
- [ ] `docs/en/operations/system-tables/cas_gc_log.md` (or the page that documents the table today): columns,
  statuses, phases in order with one sentence each, every key with its meaning, how to read a failed phase, which
  counters can miss work of a failed round.
- [ ] Stateless tests that read the table run on a stand (ports 19381-19383).
- [ ] Full gates: `build`, `build_asan`, `build_fast`. Commit: `Move readers of system.cas_gc_log to the new
  names`.
