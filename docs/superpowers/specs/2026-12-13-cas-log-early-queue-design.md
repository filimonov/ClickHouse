# CAS system logs: keep rows emitted before the logs exist {#cas-log-early-queue}

## Decision {#decision}

`system.cas_log` and `system.cas_gc_log` use one process-wide queue each, as `system.text_log` does. The sink adds rows to that queue; the log object, once created, drains it.

- Fail-closed: the early path never throws into a disk mount or an admin command. On any error it captures nothing; `createSystemLog` reports the error where it does today.
- It is bounded: 256 rows per log until that log's flush thread runs. Rows over the cap are dropped. `CASGcLogRowsDroppedLogNotReady` counts each; `CASLogRowsDroppedLogNotReady` is non-zero when the cap was reached and a later row was refused or could have been (see Admission and counters).
- Producers keep a cheap gate: no event is built when no row would be accepted. `CASEventDroppedContextExpired` is removed.

`SystemLog.{h,cpp}`, `SystemLogBase.*`, `src/Loggers/*` and `Context.*` are not edited.

## Problem {#problem}

A server mounts its CAS disks before `Context::initializeSystemLogs`, so mount rows are lost.

- Live, binary `ef3488311fd3`, one server on RustFS: no `Mount*` row after first boot or restart, while `writer_epoch` went 1 → 2 (transcript: `master/tmp/obs-eval/early-queue/FACTS.md`, section h).
- Usual trigger: `async_metrics->start()` in `Server.cpp` calls `getDisksMap` synchronously, which starts every disk (a temporary-data policy can start them earlier). The current gate is `ctx->getContentAddressedLog()`: while it is null, producers build nothing and nothing is counted.

## Design {#design}

### Per-log state {#per-log-state}

One CAS-owned object per log, in a new header `src/Interpreters/CasSystemLogQueue.h`, instantiated for both elements:

```cpp
/// The process-wide queue of one CAS system log and its admission state.
/// The queue is shared by every sink and by the log object, so no row changes hands.
template <typename Element>
class CasSystemLogQueue
{
public:
    enum class State : uint8_t { Early, Consuming, Closed };
    static constexpr size_t max_rows_before_consuming = 256;
    CasSystemLogQueue(const char * prefix_, ProfileEvents::Event dropped_event_) noexcept;
    /// First call only: reads section `prefix` under a catch-all and creates the queue. Later calls do nothing.
    void initEarlyOnce(const Context & context) noexcept;
    /// For the log constructor: the existing queue, or a new one with `settings`. Warns naming each key whose
    /// early value differs; the early values stay in force.
    std::shared_ptr<SystemLogQueue<Element>> queueForLog(const SystemLogQueueSettings & settings);
    void markConsuming() noexcept;  /// from the log's `startup`, after the flush thread exists
    void markClosed() noexcept;     /// from `shutdown` and the destructor; idempotent
    /// The producer gate; see States.
    bool gate(const ContextWeakPtr & context) const noexcept;
    /// Reserves a slot; see Admission. Refuses a missing queue without reserving or counting.
    bool admit() noexcept;
    std::shared_ptr<SystemLogQueue<Element>> queue() const;
};
```

- Both log classes get `static CasSystemLogQueue<...> & logQueue()`, out of line: a static local in a header gives every shared object its own copy. Unit tests construct their own instance.

### Reading the early settings {#early-settings}

- `initEarlyOnce` runs from the sink and GC-logger factories; only the first call in the process reads configuration. Later calls do not: later mounts, `openPoolForMigration` (`context_available=false`), `SYSTEM CAS DROP POOL MEMBER`, and GC-scheduler re-creation in `runOneGcRoundForTest`, `runGarbageCollectionRoundNow` and `gcStart`.
- The read copies the queue keys of `createSystemLog`: `flush_interval_milliseconds`, `max_size_rows`, `reserved_size_rows`, `buffer_size_rows_flush_threshold`, `flush_on_crash`, `database` forced to `system`, and `table`. `turn_off_logger` comes from the class (`false`), not from `TextLog`.
- Missing section: no queue. Any failure, caught by a catch-all: one `LOG_ERROR` naming the section, no queue, no rethrow. This covers invalid sizes, conversion errors, allocation failure, and contexts without config (unit tests: `getConfigRef` throws `Poco::NullPointerException`).
  `createSystemLog` still validates the same keys at `initializeSystemLogs` and stops the server as today.
- The decision is frozen for the process. A section added later by a reload gets no early capture, but its log is used once published.

### Log classes {#log-classes}

- Constructor `(ContextPtr, const SystemLogSettings &)` passes `logQueue().queueForLog(settings_.queue_settings)` to `SystemLog`. `createSystemLog` already calls `std::make_shared<TSystemLog>(context, log_settings)`, and it is the only construction site.
- Without an early queue (section was missing at mount, or the read failed), `queueForLog` creates one with the factory's settings.
- With one, settings may differ only after a cgroups-triggered reload in the window, or if the copied parse drifts from `createSystemLog`. The constructor logs a warning naming the keys; the early numbers stay until restart, as for `text_log`. `database`/`table` differences change only the queue's logger name on this branch.
- `startup() override`: `SystemLog::startup()`, then `markConsuming()`. Readiness is when the flush thread exists, not construction.
- `shutdown() override`: `markClosed()`, then `SystemLog::shutdown()`.
- Destructor: `markClosed()` if `Consuming` (idempotent), before the base destructor. `SystemLogs::SystemLogs` can throw after its startup loop (`metric_log.collect_interval_milliseconds` is read after the `catch`), and then the logs are destroyed without `shutdown`.
  A constructor failure destroys only never-started logs, which stay `Early`.

### States {#states}

The gate is evaluated in this order; the first matching row wins.

| Condition | Gate (`CasEventSink::operator bool`) |
|---|---|
| Context expired | false |
| State `Closed` | false |
| State `Consuming` | true, even before publication: the started log is the destination |
| State `Early` | early queue exists, capacity remains, and `!ctx->hasSystemLogs()` |

| Situation | State |
|---|---|
| No logs yet | `Early` |
| Log set published with this log | `Consuming` (set in `startup`, before publication) |
| Log set published without this log | `Early` forever; gate false because the set is published |
| Failed in `createSystemLog`, before this log started | `Early`; cap holds |
| Startup or preparation failed, or the set unwound after startup | `Closed` (by `shutdown` or the destructor) |
| Shutdown | `Closed` |

- No getter of the log pointer is called. `Closed` wins even while `Context` still exposes the shut log (`flushAndShutdown` runs long before the set is released).
- `admit()` refuses a missing queue without reserving or counting, and `deliver` never dereferences a missing queue. `Pool::emitEvent` and the dispatcher check only that a sink is installed, so `deliver` can run with the gate false.
- A failed `SystemLogs` construction ends server startup; there is no retry. A never-started log is destroyed without shutting the queue; its state stays `Early`, so the cap holds.

### Sink and GC logger {#sink-and-gc-logger}

- `makeCasEventSink`: with a null or expired context, `{}` as today. Otherwise `initEarlyOnce`, then the sink with the gate above and `withMaxFileListEntries` kept.
- `deliver` holds no `Context`. It calls `admit()` **before** `fromEvent`, then fills the row and calls `queue()->add`. Time and thread fields are still set in `deliver`.
- The GC logger keeps its shape: a plain function that always calls `gc_round_row_hook_for_test` first. It then calls `admit()` for every record, with no capacity pre-check, before copying the record into an element. A record exists anyway, so the GC counter is exact. Both logs get this treatment because both have the null-log drop; a GC round before publication is possible (`requestRoundSoon` wakes the loop).

### Admission and counters {#admission-and-counters}

- The admission instant is the reservation in `admit()`. A compare-and-swap loop increments `reserved` only while it is below 256, so exactly one caller takes slot 256.
  At saturation `admit()` re-reads the state: admit in `Consuming`, refuse silently in `Closed`, refuse and count once in `Early`.
- A fill that throws after reservation keeps its slot. The cap counts reservations, not rows enqueued.
- Taking the last slot writes one `LOG_WARNING` naming the log: later early rows are dropped.
- `CASGcLogRowsDroppedLogNotReady` counts every GC record refused at the cap, including partial rounds. It is exact.
- `CASLogRowsDroppedLogNotReady` counts deliveries refused at the cap, plus one for the gate's first refusal at the cap (a sticky flag): once the gate reads "no capacity", producers stop building events. The gate is also a probe: a caller that would emit nothing still counts. So a non-zero value means the cap was reached and a later row was refused or could have been; rows may be missing. Zero means no row was refused at the cap. It is not an exact count, and nothing promises that the increment is visible before the log starts.
  Neither counts queue-full drops (the queue logs `Queue had been full`), flush failures (`SystemLogErrorOnFlush`), or refusals in `Closed`.

### Stated limit: polling can spend the cap {#limit-polling}

- A claim against an unclean predecessor emits one `MountClaim` `Deferred` per poll. The poll is `max(1, renew_ms / 2)`, until the threshold of lease + 5% + one poll; a changing token can restart the observation up to 3 times.
- With defaults (40 s TTL, 10 s renewal): threshold 47 s, about 10 `Deferred`, then `Ok` and `SlotOwnedBySelf`. That is about 12 early rows per disk, so about 21 such disks fit in 256 slots. Disk 22 loses its `Ok` after about 18 minutes of serial waits. Other early rows lower that number.
- With 2 s renewal: about 45 rows per disk, so the sixth such disk is at risk; one disk at 250 ms renewal can emit about 337 `Deferred` rows. Fresh and clean starts skip observation: 2 rows per disk.
- Decision: no deduplication of repeated `Deferred` rows in this change. The saturation warning and the counters make the loss visible.

### Memory bound {#memory-bound}

Per log, in a process where the log never consumes:
- Up-front: the queue reserves `reserved_size_rows` elements (8192 shipped). `ContentAddressedLogElement` is inferred at about 0.7 KB, so about 5.5 MB; the GC element is not measured. Implementation reports both `sizeof` values.
- Rows: at most 256. A `cas_log` row with a manifest file list can reach about 2 MB at `cas_log_max_manifest_entries` = 10000, so the worst case is about 512 MB. Mount rows are about 1 KB. There is no byte budget, by owner decision.

## Processes {#processes}

| Process | Behaviour |
|---|---|
| Server | Mount rows wait in the queue; the first flush after `initializeSystemLogs` writes them. |
| `clickhouse-local` | With logs: as the server. Without logs or with `--no-system-tables`: up-front reserve plus at most 256 rows per log until exit. |
| `clickhouse-disks` | Reads the server `config.xml` (both sections present); never creates logs. Same bound. |
| `clickhouse-keeper` | Registers disks and never creates logs. Whether a writable CAS disk mounts there is unverified. A Keeper config rarely has the sections; if it does, the same bound applies. |
| Unit tests | No config: the read fails once, no queue, gate false. |

## Ordering, flush, shutdown {#ordering-flush-shutdown}

- Rows are FIFO by successful enqueue, not by timestamp. `event_time` and the thread fields are taken in `deliver`, which may run on a dispatcher thread draining another emitter's event. This is the existing behaviour.
- `add` does not wait on a condition. It takes the queue mutex and appends. Allocation inside the fill callback is outside the query memory tracker.
- `SYSTEM FLUSH LOGS` waits on `getLastLogIndex`, which counts every enqueued row; `text_log` relies on the same path. Rows still in dispatch or fill are not counted.
- Shutdown is best effort, as for every system log. Rows emitted after the final flush snapshot are not persisted; a late `MountRelease` may be lost. After `markClosed` the gate is false, so producers stop building. No new mechanism.

## Failure modes {#failure-modes}

| Case | Result |
|---|---|
| Invalid early settings | Error logged once, no early capture; `createSystemLog` reports the error at its usual place. |
| Cap spent before consumption | Rows dropped; one warning; counters as in Admission and counters. |
| `<cas_log>` added by a reload after publication | No log exists, so the gate stays false and the counter does not grow. |
| `<cas_log>` added between first mount and publication; or removed after publication | No early rows, then rows flow once published; or the log still exists and every sink keeps writing to it. |
| Global context created twice | Cannot happen on this branch: a second `ContextSharedPart` terminates the process. Reusing a shut queue would make `SYSTEM FLUSH LOGS` throw `ABORTED`. |

## Why not simpler {#why-not-simpler}

Alternative: write each early event to the server log with `LOG_INFO` and count it: about 20 lines, no shared state. The queue adds queryable early rows with every column, the table's TTL, and joins with later rows (`MountClaim` by `writer_epoch`). Its cost is the state table, the copied settings parse and the per-process memory bound.

## Options rejected {#options-rejected}

- Create the log or its table before the disks: the table can live on the disk being mounted, and `system` is not loaded yet.
- Buffer inside the sink: one buffer per disk, plus a replay hook.
- A vector replayed into the log on creation (a row appended after the replay is stranded), or a holder that switches to the log on claim (a hand-over moment and two modes of `add`).
- An early queue created with `max_size_rows = 256`: queue settings are `const`, so the running log would keep that cap.
- Per-context staging drained in `Context::initializeSystemLogs`: needs a `Context.cpp` edit and a drain transition, which is the hand-over this design removes.

## Test plan {#test-plan}

Unit tests in `src/Disks/tests/gtest_cas_log_early_queue.cpp` (gate filter `CAS*:CA*`):

- State tests on an injected `CasSystemLogQueue` instance, never the statics:
  - 16 threads × 32 `admit` calls in `Early`: exactly 256 admitted, 256 refusals counted (this is the exact GC path).
  - `markConsuming` lifts the cap; `markClosed` refuses without counting; a queue whose log never started keeps the cap.
  - `queueForLog` with different settings names the differing keys and returns the same queue.
- Wiring tests run as `EXPECT_EXIT` children with `death_test_style = "threadsafe"`, like `CASShutdownExitTest`: each child is a fresh process and ends with `std::_Exit`. Only the child sets config. No `DiskObjectStorage` is created in the parent.
  - `CASLogEarlyQueueExitTest.MountRowQueuedBeforeLogs`, red first: config with `<cas_log>`, no logs. Expect `hasEventSink()` and exactly one `MountClaim` `Ok` `SlotAbsent` row in the queue; adoption adds a second `MountClaim`, so match the reason. On HEAD `hasEventSink()` is false.
  - `...UnwindAfterStartupBeforePublication`: construct a CAS log, `startup()`, destroy it without `shutdown()`. Expect state `Closed` and gate false.
  - `...SerialOverflowThroughTheRealGate`: 300 serial mount events. Expect 256 queued, the gate false afterwards and one saturation warning, and a non-zero `CASLogRowsDroppedLogNotReady` (the cap was reached, so a refusal is expected).
  - `...InvalidSectionStillMounts`: `max_size_rows` 0. The disk mounts, no sink, one error logged.
  - `...GcRoundQueuedBeforeLogs`: `<cas_gc_log>`, `runOneGcRoundForTest`. Start, phase and finish records are in the queue, and the hook still ran.
- Existing tests in `gtest_cas_shutdown_context.cpp`:
  - `DisabledIntegrationCountsNothing` and `MissingSystemLogBuildsNoEventAndCountsNothing` become zero-delta checks on the two new counters. They keep the direct call past the gate, which now exercises the missing-queue refusal.
  - `ExpiredContextDropsTheEventAndCountsIt` becomes `ExpiredContextDisablesTheSink`. `EmitAfterResetSharedContextExitsCleanly` stays: it guards that `deliver` does not touch `Context`.

Integration test `tests/integration/test_cas_log_early_rows/test.py`, modelled on `test_cas_early_commit_restart`: `with_rustfs=True`, `stay_alive=True`, one writable CAS disk on a fresh RustFS container per run, with the default mount capability probe. The model fixture sets a 600 s flush interval, so every read below follows an explicit `SYSTEM FLUSH LOGS cas_log`.

1. Flush. Expect a `MountClaim` `Ok` `SlotAbsent` row for the disk whose `writer_epoch` equals `system.cas_disks.writer_epoch`.
   Insert one row, flush. Expect that `MountClaim` time to be earlier than the insert's `BuildStart`.
2. `restart_clickhouse()` (graceful), flush. Expect a `MountClaim` `Ok` `HolderShutDown` row with a strictly greater epoch. Insert, flush; the claim is earlier than that insert's `BuildStart`.
3. The server log has no "settings differ" warning.

Red first: on HEAD steps 1 and 2 find no `Mount*` rows; paste that output. Budget: 45 s after cluster start. Basis: a graceful stop leaves a clean marker, so the claim skips the ~47 s observation window. The rest is two starts and four short queries. Measure 5 runs before merging; if it exceeds 45 s, split the restart into its own test. The early `cas_gc_log` path is covered by the unit test only.

## Docs {#docs}

- `docs/en/operations/system-tables/cas_log.md`, `cas_gc_log.md`: rows emitted before the logs start are kept, up to 256 per log.
- `docs/en/antalya/metrics_and_events.md`: add the two counters; remove `CASEventDroppedContextExpired`. `docs/en/antalya/cas/operations/monitoring.md`: check the counters after a restart; non-zero means startup rows may be missing.
- Readers of these tables: 38 test files. They filter by a per-test disk, `query_id`, `event_type` or time, or use deltas. None counts startup rows of a configured disk (FACTS.md, section i.9).

## Upstream portability {#upstream-portability}

- Assumes the CAS port lands first (upstream's log lists have no CAS entries). Upstream keeps the three-argument `SystemLog` constructor and `make_shared<TSystemLog>(context, log_settings)`.
- Upstream's `readSystemLogQueueSettingsFromConfig<TLog>` (`src/Interpreters/SystemLogSettingsFromConfig.h`) replaces the numeric part of the copied parse. It does not set `database`, `table` or `turn_off_logger`. Upstream also uses `database`/`table` as labels of `system_log_dropped_rows_total`, so there a name mismatch matters.
- Upstream `SystemLogQueue::restart` resets a shut queue. A port that recreates logs must also reset the CAS state to `Early` and the reservation count.
- The counters can map to `system_log_dropped_rows_total{reason="log_not_ready"}`, plus help text and docs.

## Open questions {#open-questions}

1. The up-front reserve (about 5.5 MB per log) is paid by `clickhouse-disks` on first CAS mount. Accept, or create the early queue with a smaller `reserved_size_rows`? A smaller reserve would make the queue differ from the log's settings and trigger the warning.

## Review findings {#review-findings}

| Id | Verdict | Where |
|---|---|---|
| opus M1 | Accepted: fail-closed one-time read | Early settings |
| opus M2 | Accepted: gate kept; admission before `fromEvent` | States; Sink; Admission |
| opus M3 | Accepted: injected state and `EXPECT_EXIT` children | Test plan |
| opus M4 | Accepted: runtime warning; drift test dropped | Log classes; Test plan |
| opus m1 | Accepted: readiness in `startup` | Log classes; States |
| opus m2 | Accepted: kept as a `deliver` guard | Test plan |
| opus m3 | Accepted, corrected: cannot happen on this branch | Failure modes |
| opus m4 | Accepted | Upstream portability |
| opus m5 | Rejected: no file-list cut, by owner decision; reserve stated | Memory bound |
| opus m6 | Accepted: gate false after publication without log | Failure modes |
| opus m7 | Accepted: graceful restart, budget basis, GC unit test | Test plan |
| opus m8 | Accepted: sweep done | Docs |
| astra B1 | Accepted: no throw, all callers listed | Early settings |
| astra B2 | Accepted: `startup`/`shutdown` states | States |
| astra Major 1 | Partly rejected: no byte budget (owner); gate and `withMaxFileListEntries` kept; producer-side staging and allocation in `emit` predate this change | Memory bound; Sink |
| astra Major 2 | Accepted: frozen early decision; gate follows published set | Early settings; States |
| astra Major 3 | Accepted: admission instant, slot kept on failed fill, counter scope, `Deferred` starvation | Admission |
| astra Major 4 | Accepted as documented best effort; the 180 s `confirm_event` wait is existing queue behaviour in a file not edited | Ordering, flush, shutdown |
| astra Major 5 | Accepted: RustFS | Test plan |
| astra Major 6 | Accepted | Test plan |
| astra Minor attribution | Accepted: FIFO by enqueue | Ordering |
| astra Minor counter | Accepted: removal announced in docs; per-table counters | Docs |
| astra ledger (5 items: unique trigger, missing transcript, `hasSystemLogs`/reload/GC interval, `turn_off_logger`, Keeper) | Accepted; FACTS.md d, e, g, h corrected | Problem; Early settings; Processes |
| astra simpler design | Rejected: edits `Context.cpp`, reintroduces a drain hand-over | Options rejected |
| r2 fix 1: close on exceptional destruction | Accepted, verified: `SystemLog.cpp` reads `metric_log.collect_interval_milliseconds` after the `catch` | Log classes; Test plan |
| r2 fix 2: closure and absence explicit | Accepted, verified: `Pool::emitEvent` and `CasEventDispatcher` check only `installed()` | States |
| r2 fix 3: counters follow the gate | Accepted, verified: `emitMountEvent` tests the sink before building | Admission and counters |
| r2 fix 4: test expectations | Accepted, verified: `quiet_system_logs.xml` sets 600 s | Test plan |
| r2 polling analysis | Accepted as a stated limit; no deduplication | Stated limit |

## Implementation order {#implementation-order}

Gtest binary: `unit_tests_dbms`. Each step starts with its test failing, and ends green on `--gtest_filter='CAS*:CA*'`.

1. **State class.** `src/Interpreters/CasSystemLogQueue.h`, `src/Common/ProfileEvents.cpp` (two counters). Test first: the state tests in `src/Disks/tests/gtest_cas_log_early_queue.cpp`. Prove: `--gtest_filter='CASLogEarlyQueue.*'`.
2. **Log classes.** `src/Interpreters/ContentAddressedLog.{h,cpp}`, `ContentAddressedGarbageCollectionLog.{h,cpp}`: constructor, `startup`, `shutdown`, destructor, `logQueue`. Test first: `CASLogEarlyQueueExitTest.UnwindAfterStartupBeforePublication`. Prove: `--gtest_filter='CASLogEarlyQueueExitTest.Unwind*'`.
3. **Event sink.** `ContentAddressedMetadataStorage.cpp` `makeCasEventSink`. Test first: `MountRowQueuedBeforeLogs`, `InvalidSectionStillMounts`, `SerialOverflowThroughTheRealGate`. Prove: `--gtest_filter='CASLogEarlyQueueExitTest.*'`.
4. **GC logger.** `ContentAddressedMetadataStorage.cpp` `makeGcRoundLogger`. Test first: `GcRoundQueuedBeforeLogs`. Prove: `--gtest_filter='CASLogEarlyQueueExitTest.Gc*'`.
5. **Remove `CASEventDroppedContextExpired`.** `src/Common/ProfileEvents.cpp`, `ContentAddressedMetadataStorage.cpp`, `src/Disks/tests/gtest_cas_shutdown_context.cpp` (rewritten tests). Prove: `--gtest_filter='CASShutdown*'`, then the full gate filter.
6. **Integration test.** `tests/integration/test_cas_log_early_rows/`. Red first on a build of the base commit. Prove: `python -m ci.praktika run "integration" --test test_cas_log_early_rows`, 5 runs, each under 45 s.
7. **Docs.** `docs/en/operations/system-tables/cas_log.md`, `cas_gc_log.md`, `docs/en/antalya/metrics_and_events.md`, `docs/en/antalya/cas/operations/monitoring.md`. Prove: `grep -rn CASEventDroppedContextExpired docs src tests` returns nothing.
