# CAS GC: count pool work in a round's `ProfileEvents`: design and plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or
> superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `ProfileEvents` of a `Finish` row and of a `Phase` row of `system.cas_gc_log` include the work of the GC
I/O pool threads, for scheduled and manual rounds.

**Architecture:** A round attempt runs in one thread group. The round thread and every pool job it issues are
attached to it. The round and phase snapshots read the group's counters. No schema change.

**Tech stack:** C++, `ThreadGroup`, `ThreadGroupSwitcher`, `ProfileEvents::Counters`, gtest.

**Spec:** this file (step 2 of `docs/superpowers/specs/2026-12-03-cas-observability-design.md`, section "Attribution
of pool work"). Review input: `tmp/gc-bastille/review/observability/sol_r1.findings.txt`, section 4 ("Thread-group
creation and attachment need explicit plumbing", "Phase failure capture needs an explicit drain").

Worktree: `/home/mfilimonov/workspace/ClickHouse/cas-pr1`, branch `work/antalya-26.8/cas-observability`. Paths
below are under `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/` unless they start with `src/`.

## The defect {#defect}

`CasGcScheduler::runRoundLogged` (`Gc/CasGcScheduler.cpp:200`) opens a `ProfileEventsScope` on the round thread, and
`GcPhaseTimer` (`Gc/CasGcPhaseTimer.h:34`) reads `CurrentThread::getProfileEvents`. Both are the round thread's own
counters. Almost every `HEAD`, `PUT` and `DELETE` of a round runs on GC I/O pool threads. Measured on S3
(2026-12-03): the round thread's map showed about a hundred requests while `system.blob_storage_log` held thousands.

Pool jobs already capture `CurrentThread::getGroup` and attach to it (`Gc/CasGcReadAhead.cpp:82`, `:239`;
`Gc/CasGc.cpp:560`, `:785`; `Primitives/CasBoundedRun.h:62`). For a manual round that group is the query's. A
scheduled round's thread has no group, so the switch does nothing.

## Design {#design}

1. **Scheduled round.** `runRoundLogged` creates a group for the attempt with
   `ThreadGroup::createForBackgroundOperation(global_context, nullptr)` and attaches the round thread to it for the
   attempt (`ThreadGroupSwitcher`). Pool jobs then attach to it through the code that exists.
2. **Manual round.** The round thread stays in the query's group. No child group: the owner-stop checks compare
   `CurrentThread::getGroup` with the query's group (`Backend/CasOwner.cpp:145`), and a nested group would change
   what they see. The query's group counters are the attempt's counters: the statement does nothing else.
3. **Context.** The scheduler gets a `ContextPtr` (global context) through its constructor from
   `ContentAddressedMetadataStorage` (four construction sites, `ContentAddressedMetadataStorage.cpp:409`, `:662`,
   `:948`, `:1194`). Null context (unit tests that build a scheduler without one): no group is created, as today.
4. **Snapshots.** One helper returns the counters to snapshot: the current thread group's `performance_counters`
   when the thread has a group, the thread's own counters when it has a `ThreadStatus` but no group, nothing when it
   has no `ThreadStatus`. `runRoundLogged` takes a snapshot of it at the start and reports the difference at the end
   (replacing `ProfileEventsScope`, which is thread-local). `GcPhaseTimer` uses the same helper in its constructor
   and destructor.
5. **Phase boundary.** A phase row holds the work executed between the phase's start and end, by any thread of the
   group. A read-ahead job issued in one phase and executed in the next is counted where it ran. No drain is added:
   the sum over a round's phase rows plus the gaps between phases equals the round row, and the round row is exact
   because every job is joined before the attempt ends (`GcReadAhead::~GcReadAhead`, the runners' waits). The
   comment of `GcPhaseTimer` says this.
6. **Non-goals.** No change to which events exist, to `cas_gc_log` columns, or to pool scheduling. No `system.cas_gc`.

Risks:
- A thread attached to a group reports memory to the group's tracker. The scheduled round's allocations move from
  the global tracker to a background-operation group, as for merges. Limits are those of background operations;
  no user limit applies.
- `ThreadGroupSwitcher` swallows an attach failure. After the switch the code checks that the thread is in the
  group and logs once per scheduler if not; the round goes on with thread-local counters.

## Global constraints {#constraints}

- Allman braces. No `sleep` to fix a race. No fallback paths beyond the two stated above (no context, attach
  failure), both of which only lose instrumentation.
- Comments explain why, one or two lines, no references to plans or tasks. Function names in text as `f`, not `f()`.
- Unit-test names start with `CAS`. A `LOGICAL_ERROR` expectation is a death test.
- Gate: `./src/unit_tests_dbms --gtest_filter='CAS*'` in `build` (release) and in `build_asan`; filter exactly
  `CAS*`. Build with `ninja` without `-j`, output to a log file in the build directory. One build at a time.
- Commits: exact files (`git add <path>`), `-s`, trailers `Signed-off-by: Mikhail Filimonov
  <mfilimonov@altinity.com>` then `Co-Authored-By: Claude Fable 5.2 <noreply@anthropic.com>`. No push.

## Review focus {#review-focus}

1. A manual round inside a query that is cancelled: the worker's owner-stop check still sees the query's group.
2. A round on a thread without `ThreadStatus` (bare gtest thread): no exception, empty map, as today.
3. Two disks with schedulers in one process: each attempt has its own group; counters do not mix.
4. A round that throws: the `Finish` row still has the counters of the work done; the round thread is detached
   from the group on every path.
5. Scheduler `stop` while an attempt runs: the group is released after the workers are joined.

## Tasks {#tasks}

### Task 1: counters helper and group snapshots {#task-1}

**Files:**
- Create: `Gc/CasGcCounters.h`
- Modify: `Gc/CasGcPhaseTimer.h`, `Gc/CasGcScheduler.cpp`
- Test: `src/Disks/tests/gtest_cas_gc_log.cpp`

**Interfaces:**
- Produces: `const ProfileEvents::Counters * Cas::gcAttemptCounters()`: the current thread group's
  `performance_counters`, else the thread's, else `nullptr`.

- [ ] **Step 1: failing test** `CASGCLog.ManualRoundCountsPoolWorkInProfileEvents`: a pool with `gc_io_concurrency`
  8 on the counting test backend, 64 blobs made garbage, the test thread with a `ThreadStatus` attached to a group
  made by `ThreadGroup::createForQuery` (look at how other tests in `src/Disks/tests` attach one). Run one manual
  round that condemns them. Assert on the `Finish` row: `profile_events["CASGCHead"] + profile_events["CASGCHeadMiss"]`
  is at least 64 (use the event names that exist on the branch for a GC `HEAD` of a blob), and equals the backend's
  own count of `HEAD` calls for the round. Assert the sum over `Phase` rows of the same event is at most the
  `Finish` value.
- [ ] **Step 2:** build `unit_tests_dbms`, run the test, see it fail with a `Finish` value far below 64.
- [ ] **Step 3:** implement `gcAttemptCounters`; in `GcPhaseTimer` take `before` and `after` from it; in
  `runRoundLogged` replace `ProfileEventsScope` by a start snapshot and an end difference from it. Update the
  comments of both to say "the attempt's thread group".
- [ ] **Step 4:** run the test: pass. Run `CASGCLog*`: pass.
- [ ] **Step 5:** commit: `Count the round's thread group in cas_gc_log ProfileEvents`.

### Task 2: a group for a scheduled round {#task-2}

**Files:**
- Modify: `Gc/CasGcScheduler.h`, `Gc/CasGcScheduler.cpp`, `ContentAddressedMetadataStorage.cpp` (four sites),
  `src/Disks/tests/cas_test_helpers.h` or the scheduler tests where a scheduler is built
- Test: `src/Disks/tests/gtest_cas_gc_log.cpp`

**Interfaces:**
- Consumes: `gcAttemptCounters`.
- Produces: `CasGcScheduler(Cas::PoolPtr, std::chrono::seconds, const String & log_name, String disk_name,
  GcRoundLogger = {}, ContextPtr global_context = nullptr)`.

- [ ] **Step 1: failing test** `CASGCLog.ScheduledRoundCountsPoolWorkInProfileEvents`: as task 1, but the round runs
  through the scheduler's own thread (`start`, request a round, wait for the `Finish` row through the logger
  callback with a condition variable, no sleeps) with a global context passed to the constructor (the test binary's
  shared context). Same assertions.
- [ ] **Step 2:** run, see the `Finish` value far below 64.
- [ ] **Step 3:** add the constructor parameter and member; in `runRoundLogged`, when the thread has a
  `ThreadStatus`, has no group and the context is set, create the group and attach with `ThreadGroupSwitcher` for
  the attempt's scope, declared so that it is destroyed after the phase sink is cleared and after the end snapshot
  is taken. Check `CurrentThread::getGroup` equals the new group; if not, `LOG_WARNING` once per scheduler. Pass the
  context at the four construction sites.
- [ ] **Step 4:** second test `CASGCLog.TwoSchedulersDoNotMixRoundCounters`: two pools, two schedulers, one round
  each at the same time (start both, wait for both `Finish` rows); each row's `HEAD` count equals its own backend's.
- [ ] **Step 5:** third test `CASGCLog.RoundWithoutThreadStatusHasEmptyProfileEvents`: `runOneRoundNow` on a
  `std::thread` without `ThreadStatus`: no exception, empty map (preserves today's behaviour).
- [ ] **Step 6:** run `CASGCLog*` and `CASGCScheduler*`: pass.
- [ ] **Step 7:** commit: `Run a scheduled GC round in its own thread group`.

### Task 3: failure and stop paths {#task-3}

**Files:**
- Test: `src/Disks/tests/gtest_cas_gc_log.cpp`

- [ ] **Step 1:** test `CASGCLog.ThrowingRoundKeepsPoolCountersAndLeavesTheGroup`: inject a failure after the
  condemnation `HEAD`s (use an existing fault hook of the counting backend or of `Gc`); assert the `Finish` row has
  an error and a `HEAD` count of at least the number issued before the failure; assert that after the call the test
  thread's group is what it was before (manual) and, for the scheduler variant, that the next round's `Finish` row
  starts from zero (its count equals its own backend delta).
- [ ] **Step 2:** test `CASGCLog.CancelledManualRoundStopsWorkersThroughTheQueryGroup`: reuse the existing test that
  stops a manual round by its query (search `src/Disks/tests` for the owner-stop tests of GC workers); assert it
  still passes unchanged and add an assertion that the workers ran in the query's group.
- [ ] **Step 3:** run the two tests and fix what they show. If a fix changes product code, it is its own commit
  named for what it fixes.
- [ ] **Step 4:** full gate in `build`: `CAS*`. Then `build_asan`: build, `CAS*`, and no `AddressSanitizer` or
  `runtime error` line in the log. Then compile the touched product files in `build_fast`.
- [ ] **Step 5:** commit the tests: `Test GC round counters on failure and on a stopped query`.

### Task 4: docs {#task-4}

**Files:**
- Modify: `docs/en/operations/system-tables/cas_gc_log.md`

- [ ] **Step 1:** in the description of `ProfileEvents`, say that a `Finish` row counts every thread of the round
  attempt, that a `Phase` row counts what ran between the phase's start and end, and that a job issued in one phase
  can be counted in the next. Remove any sentence that says the map is the round thread's.
- [ ] **Step 2:** commit: `Document what cas_gc_log ProfileEvents count`.

## Amendments from the plan review {#amendments}

Review: `tmp/gc-bastille/review/observability/sol_plan2.findings.txt` (sol, APPROVE WITH CHANGES; the design is
confirmed: counter parents are set at attach, `src/Interpreters/ThreadStatusExt.cpp:418`; increments walk the
parents, `src/Common/ProfileEvents.cpp:2434`; no GC I/O job is unjoined at the end snapshot). These amendments are
binding and override the task text above where they differ.

1. **Oracle of the counting tests** (tasks 1, 2, 3): a blob `HEAD` increments `CASBlobHead` or `CASBlobHeadMiss`,
   by key path, not by caller (`Backend/CasInstrumentedBackend.cpp:143`). Compare their sum with the round's delta
   of `CountingBackend::headCount` for the seeded blob keys (`src/Disks/tests/cas_test_helpers.h:2263`), not with
   `headTotal`.
2. **Phase assertion** (task 1): assert that the `fold_reduce` row's `CASBlobHead + CASBlobHeadMiss` covers the
   worker `HEAD`s of the seeded blobs. `sum(Phase) <= Finish` alone passes without the fix.
3. **Detachment** (task 3): a correct next-round delta does not prove that the thread left the group. Check
   `CurrentThread::getGroup` in `setTickFailureHookForTest` (`Gc/CasGcScheduler.h:188`) after a throwing round and in
   `setBeforeTickLockHookForTest` (`:184`) on the tick after a successful one.
4. **Overlap in the two-scheduler test** (task 2): force it with `GetHookBackend::holdGet` / `waitForHeldGet`
   (`cas_test_helpers.h:2506`, `:2536`); starting both is not enough.
5. **New test, stop during an attempt** (task 3): hold a pool request with those hooks, call `stop` from another
   thread, release, join; assert the workers finished and the scheduler thread has no group.
6. **Constructor plumbing** (task 2): the storage holds `std::optional<ContextWeakPtr>`
   (`ContentAddressedMetadataStorage.h:654`). At the four sites lock it, tell "no context configured" from "context
   expired", pass the global context; startup has `startup_context` (`ContentAddressedMetadataStorage.cpp:876`). Add
   the parameter and member before the scheduled test is compiled, so the test fails on its assertion.
7. **Helper:** `gcAttemptCounters` is `inline` in the header and checks `CurrentThread::isInitialized` first: on a
   bare thread `getProfileEvents` returns the global counters (`src/Common/CurrentThread.cpp:49`). The same selected
   counters object serves both snapshots of one scope.
8. **Lifetime order in `runRoundLogged`:** group owner, optional switcher, selected counters and baseline, phase
   sink guard. Success and exception differences are collected before the thread leaves the group. Do not switch
   the group of a thread that already has one. Keep the scheduler's thread name in the switcher.
9. **Claims corrected:** the background group reports memory to the total tracker, not to a merges tracker
   (`src/Interpreters/ThreadStatusExt.cpp:135`, `:289`). A snapshot holds the increments published so far; resource
   counters of a thread are published lazily and at detach, so a phase row counts increments observed in its
   interval.
10. **Test tools:** `onKillableQueryThread` / `CasKillableQuery` (`src/Disks/tests/cas_killable_query.h:42`, `:91`),
    `HeadHookBackend::armOnHead` (`cas_test_helpers.h:2457`), the worker-cancellation test
    (`src/Disks/tests/gtest_cas_gc_read_ahead.cpp:218`). Raw test threads catch their exceptions, or use
    `onThread(false, ...)` (`cas_killable_query.h:66`). The bare-thread and cancellation tests pass before the change
    and are regression guards.
11. **Comments to update** with the code: `Gc/CasGc.cpp:2873` and `Gc/CasGcReadAhead.cpp:80` (they describe the old
    attribution).
