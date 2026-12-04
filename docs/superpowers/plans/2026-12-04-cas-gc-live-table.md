# `system.cas_gc`: what GC is doing now: design and plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or
> superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `SELECT * FROM system.cas_gc` shows, for every CAS disk of the server and without any store request,
whether GC runs here, which round and phase, how far the phase is, what the round has cost so far, how the last
round ended, and who the leader is when it is not this server.

**Architecture:** One struct `GcLiveState` owned by `CasGcScheduler` under a short mutex. The scheduler writes the
round and state fields, `GcPhaseTimer` writes the phase fields, phases publish progress at points where a loop
turns. The table storage copies the struct per disk. No new store I/O, no new thread, no atomics added to GC
counters.

**Tech stack:** C++, `IStorageSystemOneBlock`, `ThreadGroup`, gtest, one stateless test.

**Spec:** this file. It takes the design of `docs/superpowers/specs/2026-12-03-cas-observability-design.md`, section
`{#cas-gc}`, and of `docs/superpowers/specs/2026-12-03-cas-observability-appendices.md`, sections D.1 (`{#d-progress}`),
D.2 (`{#d-columns}`) and D.6 (`{#d-live-keys}`), with the changes of section [Scope](#scope). Those appendices were
written by an agent and not reviewed against the code: every file:line in them is a pointer to verify, not a fact.

Worktree: `/home/mfilimonov/workspace/ClickHouse/cas-pr1`, branch `work/antalya-26.8/cas-observability`. `CAS/` is
`src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/`.

## Scope {#scope}

- **In:** the columns of the table below.
- **Not in, comes with the pool statistics:** `leader_server_root_id`, `blobs_pending_delete`,
  `blobs_pending_delete_bytes`, `namespaces_held`. They need the adopted statistics object, which does not exist.
- **Names of phases and of `phase_metrics` keys are the ones `system.cas_gc_log` has today.** The rename of both
  tables happens together, in the change of the `cas_gc_log` schema.
- **Round thread group:** a scheduled round already runs in its own group and a manual round in the query's group
  (commits `e57bf685c5e0`, `2792283f1919`). `ProfileEvents` of the table reads that group. No child group is
  created for a manual round.

## Columns {#columns}

One row per CAS disk on every server, also when GC is idle, stopped, disabled or not the leader.

| Column | Type | Meaning |
|---|---|---|
| `disk_name` | `String` | |
| `server_root_id`, `gc_id` | `String` | this server's root and its scheduler's id; empty when `Disabled` |
| `state` | `Enum8('Running' = 1, 'Idle' = 2, 'Follower' = 3, 'Stopped' = 4, 'Disabled' = 5)` | first match: no scheduler: `Disabled`; a round attempt in flight: `Running`; scheduler stopped: `Stopped`; this server leads: `Idle`; else `Follower` |
| `is_leader` | `UInt8` | this server held the GC lease at its last tick |
| `leader_gc_id` | `String` | the lease owner this server last read from `gc/state`; empty before the first tick |
| `leader_last_progress_time` | `Nullable(DateTime)` | last time this server saw that owner's lease or heartbeat advance; `NULL` until a second observation and after the owner changes |
| `last_check_time` | `Nullable(DateTime)` | last scheduler tick here |
| `next_round_time` | `Nullable(DateTime)` | when the scheduler will tick next; `NULL` when stopped |
| `round_id` | `String` | the attempt in flight; empty unless `Running` |
| `round` | `UInt64` | the round number the attempt works toward; 0 until the lease phase ends |
| `trigger` | as `system.cas_gc_log` | |
| `query_id` | `String` | of a manual round |
| `round_start_time` | `Nullable(DateTime64(6))` | |
| `round_elapsed_microseconds` | `Nullable(UInt64)` | computed at read time |
| `phase` | `LowCardinality(String)` | empty between phases |
| `phase_elapsed_microseconds` | `Nullable(UInt64)` | computed at read time |
| `phase_done` | `Nullable(UInt64)` | units of work finished; `NULL` for a phase that reports none |
| `phase_total` | `Nullable(UInt64)` | `NULL` when not known in advance; 0 when the phase knows it has nothing to do |
| `phase_metrics` | `Map(LowCardinality(String), UInt64)` | only keys that move while the phase runs |
| `ProfileEvents` | `Map(LowCardinality(String), UInt64)` | the attempt's thread group counters so far; empty unless `Running` |
| `last_round_status` | as `outcome` of `system.cas_gc_log` | the last finished attempt here; empty before one |
| `last_round_end_time` | `Nullable(DateTime)` | |
| `last_round_duration_microseconds` | `Nullable(UInt64)` | |
| `last_error_code`, `last_error` | `Int32`, `String` | of the last finished attempt |
| `last_success_time` | `Nullable(DateTime)` | |
| `deferred_rounds` | `UInt64` | consecutive attempts that deferred the fold |

No overall percentage: seven of eighteen phases know their total.

## Rules {#rules}

1. **Reading does no I/O and never waits for GC.** The storage takes, per disk, the scheduler pointer the way
   `gcHealth` does (`CAS/ContentAddressedMetadataStorage.h:242`), copies the struct under its mutex, releases it,
   then reads the group's counters.
2. **Under the struct's mutex:** assignments and one copy. No I/O, no logging, no allocation of unbounded size.
3. **A live value is "as of the last update point".** A phase that learns results when a batch of jobs returns
   advances then. A key that is set once at the end of a phase is not shown; the finished `Phase` row of
   `system.cas_gc_log` has it.
4. **The phase reset is one assignment** of a fresh phase record at phase start, so a reader never sees the
   previous phase's progress under the new phase's name.
5. **The group pointer:** the struct holds a `ThreadGroupPtr` set with `round_id` and reset when the attempt ends.
   A reader copies it under the lock and reads counters after releasing it; the copy keeps the group alive.
6. **`leader_last_progress_time`** counts the lease tuple moving under the same owner, or the heartbeat moving
   with `hb.owner == lease.owner`. It does not change the steal decision, which keeps its own rule. A manual round
   may set the stamp and must not touch the scheduler's observation state used for stealing.

## Global constraints {#constraints}

- Allman braces; no `sleep`; comments only for a non-obvious reason; unit-test names start with `CAS`; tests wait
  on hooks or condition variables.
- Gates: `CAS*` in `build` and `build_asan` (filter exactly `CAS*`), Fast-test compile of touched product files in
  `build_fast`; `ninja` without `-j`; logs in the build directory; one build at a time.
- Commits: exact files; trailers by hand, no `-s`: `Signed-off-by: Mikhail Filimonov <mfilimonov@altinity.com>`
  then `Co-Authored-By: Claude Fable 5.2 <noreply@anthropic.com>`. No push.
- Docs: a new page `docs/en/operations/system-tables/cas_gc.md` with frontmatter and header anchors.

## Review focus {#review-focus}

1. A reader during a round that throws: the row goes from `Running` to `Idle` or `Follower` with `last_round_status`
   and the error; never a `Running` row with no `round_id`.
2. A reader racing the end of an attempt: `ProfileEvents` read from a group whose round ended; no use after free.
3. `SYSTEM CAS GC STOP` during a round, and `SYSTEM CAS GC RUN` on a stopped scheduler: `Running` while the attempt
   runs, then `Stopped`.
4. A disk with `cas_gc_enabled = 0`, and a disk whose pool is not mounted: one row, `Disabled`, no exception.
5. A follower that never leads: `leader_gc_id` set, `leader_last_progress_time` advancing, `round_id` empty.

## Tasks {#tasks}

### Task 1: state struct, scheduler fields, the table {#task-1}

**Files:**
- Create: `CAS/Gc/CasGcLiveState.h`, `src/Storages/System/StorageSystemCasGc.{h,cpp}`,
  `docs/en/operations/system-tables/cas_gc.md`, `src/Disks/tests/gtest_cas_gc_live_state.cpp`
- Modify: `CAS/Gc/CasGcScheduler.{h,cpp}`, `CAS/ContentAddressedMetadataStorage.{h,cpp}` (an accessor next to
  `gcHealth`), `src/Storages/System/attachSystemTables.cpp`

**Interfaces:**
- Produces: `struct Cas::GcLiveState` (plain fields of the table, a `ThreadGroupPtr round_group`, a phase record
  `struct GcLivePhase { String name; time_point start; std::optional<UInt64> done, total; std::vector<std::pair<String,
  UInt64>> keys; }`); `GcLiveState CasGcScheduler::liveState() const` (a copy under the mutex, with `state` and
  `is_leader` computed); `std::optional<Cas::GcLiveState> ContentAddressedMetadataStorage::gcLiveState() const`.

- [ ] Tests first, on the scheduler with the in-memory backend:
  - `CASGCLiveState.IdleLeaderBeforeAndAfterARound`: before the first tick `Follower` with `last_check_time` unset;
    after a round `Idle`, `is_leader`, `last_round_status` success, `last_success_time` and
    `last_round_duration_microseconds` set, `round_id` empty, `next_round_time` set.
  - `CASGCLiveState.RunningShowsTheAttempt`: hold the round inside a phase with an existing hook
    (`GetHookBackend::holdGet`, `src/Disks/tests/cas_test_helpers.h`): `Running`, `round_id` equal to the id of the
    `Start` row the logger callback received, `trigger`, `round_start_time` set; release; `Idle`.
  - `CASGCLiveState.ThrowingRoundLeavesNoRunningRow`: a failing round: not `Running`, `last_round_status` failed,
    `last_error_code` and `last_error` set, `last_success_time` unchanged.
  - `CASGCLiveState.StoppedAndManualRun`: `stop`: `Stopped`, `next_round_time` unset; a manual round on the stopped
    scheduler held in a phase: `Running`; after: `Stopped`.
  - `CASGCLiveState.DeferredRoundsCountAndReset`.
- [ ] Implement the struct, the writes in the scheduler, the accessor and the table (columns of this plan; the
  phase and progress columns are filled from the struct and stay empty until task 2). The storage iterates the
  disks as `StorageSystemCasMounts` or the storage behind `system.cas_mounts` does (find it), and writes a
  `Disabled` row for a CAS disk without a scheduler.
- [ ] Run; gates in `build`. Commit: `Add system.cas_gc with the scheduler's state`.

### Task 2: phase and `ProfileEvents` {#task-2}

**Files:** `CAS/Gc/CasGcPhaseTimer.h`, `CAS/Gc/CasGcScheduler.cpp`, `CAS/Gc/CasGc.cpp` (where the round number becomes
known), the table storage, the test file.

- [ ] Tests first:
  - `CASGCLiveState.PhaseNameAndElapsedWhileHeld`: held inside a known phase: `phase` equals that phase's name,
    `phase_elapsed_microseconds` positive; between phases and after the round: empty.
  - `CASGCLiveState.RoundNumberAfterTheLeasePhase`.
  - `CASGCLiveState.ProfileEventsGrowDuringARound`: held after the condemnation `HEAD`s of 64 garbage blobs:
    `ProfileEvents` has at least 64 blob `HEAD`s (`CASBlobHeadRequests`); after the round the map is empty.
  - `CASGCLiveState.ReaderKeepsTheGroupAlive`: copy the state while held, release the round, wait for the `Finish`
    row, then read the counters of the copy's group: no fault under ASan.
- [ ] Implement: the timer's constructor assigns a fresh phase record, its end clears the name; `runRoundLogged`
  sets and resets `round_group`; the round number is written when the lease phase ends.
- [ ] Run; gates in `build`. Commit: `Show the GC phase and the round's ProfileEvents in system.cas_gc`.

### Task 3: live progress {#task-3}

**Files:** `CAS/Gc/CasGcPhaseTimer.h` (`publish`), `CAS/Gc/CasGc.cpp` and the callees that own a counter, the test
file.

**Interfaces:** `void GcPhaseTimer::publish(std::optional<UInt64> done, std::optional<UInt64> total,
std::initializer_list<std::pair<std::string_view, UInt64>> keys)`: copies into the struct's phase record under its
lock; called by the round thread only.

Update points: Appendix D.1 (done and total) and D.6 (keys). For each phase the implementer verifies the cited
counter and loop in the code and uses the key names `system.cas_gc_log` has today for the same counters; a counter
that is not reachable from the round thread without a new callback is left out and listed in the report. Phases
that are one to a few requests publish nothing.

- [ ] Tests first, one per phase that publishes, each holding the round inside the phase after a known amount of
  work and asserting `phase_done`, `phase_total` and one key; at least: the ref intake (namespaces finished of
  namespaces planned), the reduce (shards finished of `gc_shards`), the blob delete phase (deletes answered of
  deletes decided, advancing per batch), released manifests (per chunk), the folded ref object cleanup.
  `CASGCLiveState.PhaseResetIsAtomic`: a reader polling in a loop during a multi-phase round never sees a `phase`
  with the `phase_done` of the previous phase (assert `phase_done <= phase_total` whenever the total is known, and
  a key set that belongs to the named phase).
- [ ] Implement.
- [ ] Run; gates in `build`. Commit: `Publish GC phase progress to system.cas_gc`.

### Task 4: the leader, seen from a follower {#task-4}

**Files:** `CAS/Gc/CasGc.cpp` (`acquireOrRenewLease`), `CAS/Gc/CasGcScheduler.cpp`, the test file.

- [ ] Tests first, two schedulers on one in-memory pool:
  - `CASGCLiveState.FollowerSeesTheLeader`: the follower's row: `Follower`, `leader_gc_id` equal to the leader's
    `gc_id`, `round_id` empty; after two ticks of the follower with the leader working between them,
    `leader_last_progress_time` set and not older than the first tick.
  - `CASGCLiveState.ProgressStampResetsWhenTheLeaderChanges`: the leader stops, the follower takes the lease:
    `is_leader`, and before its own second observation the stamp is `NULL`.
  - `CASGCLiveState.DeposedLeadersHeartbeatIsNotProgress`: a heartbeat whose owner differs from the lease owner
    does not move the stamp.
  - `CASGCLiveState.ManualRoundDoesNotChangeStealObservations`: the existing steal test (find it) still passes and
    a manual round between two ticks does not change which tick steals.
- [ ] Implement by rule 6.
- [ ] Full gates: `build`, `build_asan`, `build_fast`. Commit: `Show the GC leader and its progress in system.cas_gc`.

### Task 5: docs and a stateless test {#task-5}

- [ ] `docs/en/operations/system-tables/cas_gc.md`: columns, the `state` table, what a live value means (rule 3),
  three example queries: is GC stuck (state, phase, elapsed), what has this round cost (`ProfileEvents`), who leads
  and is it alive.
- [ ] A stateless test (`./tests/queries/0_stateless/add-test cas_gc_table.sh`, tags as
  `05486_cas_blob_intent_requests.sh`): the table has one row for the test's CAS disk; `state` is one of the five;
  after `SYSTEM CAS GC RUN` `last_round_status` is not empty and `last_round_end_time` is set; the column list is
  printed (`DESCRIBE`) so a later change of the table is a visible diff. Not run locally; style functions run.
- [ ] Commit: `Document and test system.cas_gc`.

## Amendments from the plan review {#amendments}

Review: `tmp/gc-bastille/review/observability/sol_plan6.findings.txt` (sol, APPROVE WITH CHANGES, 6 MAJOR, 2 MINOR).
Binding; they override the text above where they differ. `S` = `CAS/Gc/CasGcScheduler.cpp`, `G` = `CAS/Gc/CasGc.cpp`.

1. **One lock, the scheduler's existing short mutex** (the one that guards `scheduler_state`,
   `CAS/Gc/CasGcScheduler.h:253`), not a new one. Attempt start and end, control-state changes and the snapshot are
   made under it, so a reader never sees `Running` without a `round_id`: today `round_in_flight` is set (`S:195`)
   before the id exists; the id and the flag are published together. The reader never takes `gc_round_mutex` or
   `threads_mutex` (they span rounds and joins). The metadata storage releases `pointer_mutex` before it calls the
   scheduler, as at `CAS/ContentAddressedMetadataStorage.cpp:452`.
2. **`ProfileEvents` = the group's counters minus a baseline.** The struct stores `CurrentThread::getGroup` of the
   round thread (the scheduled attempt's group, created at `S:227`, or the query's group for a manual round) and the
   baseline snapshot `runRoundLogged` already takes (`S:240`). A read subtracts the baseline, so a manual round does
   not show the query's earlier work. The manual child group of Appendix D.2 does not exist and is not added.
3. **How the timer reaches the struct.** `GcPhaseTimer` gets only a sink and a name today
   (`CAS/Gc/CasGcPhaseTimer.h:33`). The scheduler installs a borrowed live-state publisher for the attempt; `Gc`
   passes it to its timers and to the helpers that publish. Add `CAS/Gc/CasGc.h` to the files of task 2. The phase
   is cleared during exception unwinding independently of the logger (today the destructor returns at once without
   a sink, `:48`). Timers are sequential: no phase stack.
4. **Update points, corrected** (task 3):

   | Phase today | Publish |
   |---|---|
   | `pre_fold_ref_drain` | nothing: the reconciler's counters reach the caller only at exit (`G:6444`) |
   | `defer_decision` | inside `enumerateRefPrefix`, wrapping its page hook (`G:5424`); total unknown |
   | `fold_ref_intake` | namespaces finished of `intakes.size` (`G:3509`); `tables_changed` and `tables_clamped` move only in finalization (`G:3921`, `G:4001`), so they are not live keys |
   | `fold_reduce` | per shard, also on the carry branch (`G:4663`); total `state.gc_shards` |
   | `pending_deletes` | the publisher is passed into `redeleteBlobs`; after wait and application (`G:832-870`); the total is the sum of decided deletes, computed before execution |
   | `round_commit` | passed into `pruneSupersededGenerations` (`G:5229`); counts generations processed, key `generations_visited` |
   | reclaim, manifest flush, orphan nominations, janitor page, ref cleanup chunk | at `G:1589`, `G:1648`, `G:1695`, `G:506`, `G:5115`; ref cleanup gets the publisher and a namespace-completion counter |

   A publication that does not follow a store request (pure-carry shards, namespace finalization) is batched or
   rate-limited. The sentence "seven of eighteen phases know their total" is replaced by the count the implementer
   ends with.
5. **Leader observation has its own history** (task 4). The follower decodes the lease at `G:6271`, reads the
   heartbeat at `G:6298` and updates the steal history at `G:6329`. The diagnostic owner, lease and heartbeat
   observations are separate members, never `last_seen_*`. After an acquisition or a steal the published owner is
   the committed one. Existing protocol updates stay, including `rememberObservation` of a successful manual
   acquisition (`G:6346`).
6. **Every scheduler exit.** The terminal self-exit at `S:425` leaves `scheduler_state` as `Running`. Add an
   explicit loop-exited flag; `state` is `Stopped` when the loop has exited, and `next_round_time` is cleared on
   every exit. A stopped scheduler keeps its last observations and timestamps.
7. **Status.** `system.cas_gc_log` has `Unknown` and `Error`, no empty value and no `Failed`
   (`src/Interpreters/ContentAddressedGarbageCollectionLog.cpp:21`). `last_round_status` uses the same enum and is
   `Unknown` before the first finished attempt; the tests assert `Error`, not "failed".
8. **Storage.** Enumerate disks as `src/Storages/System/StorageSystemContentAddressedMounts.cpp:146` does, then the
   pointer accessor; nothing of that file's later path, which does I/O.
9. **Tests added or corrected:** a `Disabled` row for a disk without a scheduler and for an unmounted pool; a reader
   while `gcStop` is joining returns without waiting for the join; the group-lifetime test joins the scheduled
   worker before it reads the retained group (the `Finish` row is emitted before the attempt is torn down; follow
   `StopDuringAScheduledRoundReleasesTheGroupAfterTheWorkers`, `src/Disks/tests/gtest_cas_gc_log.cpp:1648`); a
   baseline test that increments a counter in the query group before a manual round and asserts it is not in the
   row; `ManualObservationNeverArmsTheLoopsStealDecision` (`src/Disks/tests/gtest_cas_gc_round.cpp:293`) keeps
   passing. Hooks: `GetHookBackend::holdGet` (`src/Disks/tests/cas_test_helpers.h:2506`),
   `setGcRoundRowHookForTest`, `RowSink` (`gtest_cas_gc_log.cpp:1299`).
