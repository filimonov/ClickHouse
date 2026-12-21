# CAS review findings follow-up: design {#cas-review-findings-followup}

Status, 2026-12-21: partly taken. In the follow-up pull request: A3, A4, B1, B3, B4, B5 and the small items.
Deferred to the backlog: A1 (CAS-637, CAS-547, CAS-649), A2 (CAS-33.3) and B2 (CAS-639). Reasons and the review
history: `docs/superpowers/cas/reports/2026-12-21-review-followup/README.md`. Of the open decisions at the end, 1, 2,
3 and 6 belong to deferred items; 4 is taken as recommended; 5 is confirmed by the owner (CAS-506 stays closed).

One pull request to `antalya-26.8` answers the open review comments of PRs 3122, 3133, 3144, 3165, 3166 and 3174:
two commit series, GC rebuild commands (A) and dashboards and alerts (B), and a list of small items. The branch
starts at `87a4515908ab` (head of PR 3167) and is opened after PR 3167 is in `antalya-26.8`.

Not in this pull request: the condemned rows of a rebuild (PR 3144 item 2). They are item A2, in
`2026-12-21-cas-rebuild-condemned-rows-design.md`, and land in their own pull request after this one.
Evidence is in `2026-12-21-cas-review-findings-followup-evidence.md`: census tables, inventories, the answer to each
review comment, rejected approaches, backlog. Links named `[E: ...]` point at its sections.

File and line references are at `87a4515908ab`; a bare `:N` continues the file named before it.
`CA/` = `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/`.

## Goals {#goals}

- A rebuild never takes a failure signalled by a store read for damaged stored bytes. It commits only when each
  required read succeeded, or when a life's old cursor is given up for a cause in the chain-end classes of A1.
- A rebuild fails on a record or manifest in a newer format, including an unknown blob hash algorithm.
- `SYSTEM CAS GC STOP` cancels the round that runs when the command arrives, before it waits for another lifecycle
  command. A round admitted later is cancelled when STOP gets `lifecycle_mutex`.
- An operator can see that a rebuild is queued. Every queued request that ends without a rebuild leaves one log
  line, unless the process dies.
- The panels that series B changes never show a value of an older statistics generation. Prometheus panel
  `Unknown sums` shows `no statistics` for a live disk without statistics.

## Non-goals {#non-goals}

- A time limit for the rebuild (STOP is the cancel). A STOP that a second `SYSTEM CAS GC START` cannot delay (A3).
- A separate repair command for a pool with damaged history (open decision 1).
- Detecting an object that the store returns short without an error ([E: read completeness][e-short]).
- Folding the rebuild into the regular round code (CAS-635), rebuild memory (CAS-638), the leader's host in
  `gc/state` (CAS-133), the fsck late recheck (rest of CAS-637).
- Any change to how the fold or the orphan manifest sweep treat a held namespace, to wire enums other than the blob
  hash algorithm, or to the order of `SYSTEM CAS FORGET`.
- A per-disk metric of deleted bytes, new dashboards or panels, a CI job for `promtool`.

## Anti-goals {#anti-goals}

- A fix at one site of a class. Each item names where its sibling sites are listed, with the reason for each kept one.
- A new fallback. This spec adds none and removes three chain-end causes.

## Series A: GC rebuild commands {#series-a}

### A1. The rebuild fails on what a retry can change {#a1}

**Decision.** The rebuild gives up a life's old cursor (rebuilds it at its chain end) only for durable stored damage:
bytes that were read and do not decode, or decode to an invalid structure. A failure signalled by the read boundary
and every newer format end the round before its commit request. Absences and observations that disagree keep the chain end
in this change (open decision 1). So does a held life: resolving a hold is what the command is run for, and the hold
stays only when its position is above the recovered end (`CasGc.cpp:7579-7588`).

**Today.** `ownerChangesAbove` (`CA/Gc/CasGc.cpp:6739-6822`) wraps store reads and decodes in one `try`. Its `catch`
(`:6813-6820`) sends every `isMalformedStoredRecordError` code except `UNKNOWN_FORMAT_VERSION` to
`rebuild_at_chain_end` (`:7423-7430`), and the round commits. The code is taken as proof of origin:
`CasRequests::mint` throws `CORRUPTED_DATA` for a store answer (`CA/Backend/CasRequests.cpp:413-418`), and the
rebuild reads it as a damaged record.

**Failure asymmetry.**
- A chain end taken wrongly commits. Parts removed after that life's old cursor are not folded. A hold at or below
  the recovered end is cleared (`CasGc.cpp:7575-7589`); any hold suppresses deletion pool-wide (`:5163-5164`), so
  deletion resumes.
- A round failed wrongly before its commit request commits nothing. The recovery command fails until the cause is
  removed. A failed settlement read of the commit request itself (`CasGc.cpp:7727-7735`) keeps its current outcome:
  the round fails, and the `gc/state` write may have landed.

**Classes.** The full census, one row per exit, is in [E: cause census][e-census].

| Class | Members | Today | New |
|---|---|---|---|
| Read-boundary failure | a store answer without a valid incarnation; any exception that leaves a read verb or a body refill | chain end when its code is a malformed-record code; else the round fails | round fails |
| Newer format | record at the cursor, epoch head, record after the cursor, manifest of a removed part, unknown blob hash algorithm | chain end for the record at the cursor, the epoch head and the unknown algorithm; else the round fails | round fails |
| Bad bytes, invalid structure | a ref record that was read and does not decode, or decodes and breaks the chain rules; a manifest of a part removed after the cursor that does not decode or names another ref or namespace | chain end | chain end |
| Absence or disagreement | record at the cursor absent; epoch head absent; log absent below the replay end; chain passes the replay end; walk end differs from the replay end; manifest of a removed committed owner absent | chain end | chain end |
| State of the prior seal | the adopted seal held the life; the seal was found by listing | chain end | chain end |
| Stop, memory limit, other store error | | round fails | round fails |

**Exceptions that matter.**
- **A stored query exception is never converted.** A read verb can throw the exception stored by a killed query. Its
  code can be `CORRUPTED_DATA`, and the request engine compares it by identity (`CA/Backend/CasOwner.cpp:110-125`,
  `CA/Backend/CasRequests.h:699`, `CasRequests.cpp:1270`). The conversion of step 1 tests
  `isQueryStoredCause(std::current_exception())` first and rethrows that exception unchanged.
- **A store answer can repeat on every retry.** Two of the three known sources describe the stored object: a GCS
  response whose two metadata headers differ (`src/IO/S3/GCSConditionalDialect.cpp:246`) and an emulated store that
  reports no etag (`CA/Backend/CasObjectStorageBackend.cpp:541`). Such an object fails every rebuild until it is
  rewritten. Accepted: the other direction commits on bytes that were never decoded.

**Mechanism.**
1. **A store answer is not a stored record.** New error code `CAS_INVALID_STORE_ANSWER` = 1040 in
   `src/Common/ErrorCodes.cpp`; `END` (`:715`) rises to 1040. It is added to `isDeterministicLocalFailure`
   (`CasRequests.cpp:257-261`) and is not in `isMalformedStoredRecordError` (`CasRequests.h:69-73`).
   - Conversion points, five: the `readLoop` call of `readUnder`, `headUnder`, `listUnder` and `CasOperation::stream`
     (`CasRequests.cpp:768-806`, `:1228-1233`), and the refill `in->next` of `AdmittedBodyReadBuffer::nextImpl`
     (`:487`). An exception with a malformed-record code that leaves one of them is rethrown with the new code and
     the same message. No stored record is decoded inside these calls, and no throw site is edited: `mint`
     (`:413-418`), `emuMintToken` (`CasObjectStorageBackend.cpp:541`) and the GCS dialect check are covered by position.
   - Around the loop, not inside it: `readLoop` classifies, retries and calls its observer as at the base.
     `CORRUPTED_DATA` stays one attempt. The three other codes stay retried as store answers and leave as the
     give-up error (`CasRequests.cpp:759-766`), which is not converted; under a single-attempt policy they leave
     unchanged (`CasRequests.h:720-721`) and are converted.
   - Writes are not converted. A write response without a valid incarnation is `Ambiguous` (`tryMint`,
     `CasRequests.cpp:1613-1614`), not an exception. The read-back of write settlement (`observe`, `:1250-1287`)
     sees the new code and rethrows it as a local fault, as it does for `CORRUPTED_DATA` today. For the round's
     final `gc/state` write that read follows a request that may have landed; the no-commit promise does not cover it.
2. **The cursor resolution names a record in a newer format.** `RefCursorResume` gains one field,
   `std::optional<String> newer_format_key`: the key of the record at the cursor or of the epoch head that
   `read_record` (`CA/Pool/CasRefProtocol.cpp:1059-1083`) could not decode with `UNKNOWN_FORMAT_VERSION`. `kind` stays
   `Hold`. One field, because one reader exists: `ownerChangesAbove` throws `UNKNOWN_FORMAT_VERSION` with that key.
   The fold (`CasGc.cpp:4222`) and the orphan manifest sweep (`CA/Gc/CasOrphanManifestSweep.cpp:322`) read only `kind`.
3. **An unknown blob hash algorithm is a newer format.** `blobHashAlgoFromWord` (`CA/Formats/CasWireVocab.cpp:30-33`)
   and `algoFromByte` (`CA/Formats/CasRecordStreamFormat.cpp:70-76`, the key of a run record) throw
   `UNKNOWN_FORMAT_VERSION`. Every other wire enum stays as it is. Reason: a pool admits an algorithm in its pool
   meta (`algos_used`, `CA/Formats/CasPoolMetaFormat.cpp:150`) with no change of a format version, so a newer build
   can write an unknown algorithm under a known version. Cost: damage that hits exactly this word or byte fails the
   rebuild instead of sending the life to its chain end.

**Effects outside the rebuild.** Every site is in [E: A1 inventories][e-a1]. The visible ones:
- fsck (`CA/Tools/CasFsck.cpp:556-563`) records a store answer on the ref stream as not checked, not as
  `namespaces_chain_broken`. The run readers of fsck and `previewDeletes` (`CA/Gc/CasBlobInDegree.cpp:198-218`)
  propagate a converted refill error and an unknown algorithm byte instead of reporting a corrupt run.
- Recovery (`CasRefProtocol.cpp:1257-1262`, `CA/Pool/CasRefLedger.cpp:1238-1249`) propagates a store answer on the
  snapshot base without re-reading the checkpoint.
- The new code does not force an ERROR line when the exception dies unlogged, as `CORRUPTED_DATA` does
  (`src/Common/Exception.cpp:312-326`). No edit of `Exception.cpp`.
- Two `catch` lists gain `UNKNOWN_FORMAT_VERSION`, to keep today's handling of an unknown algorithm: the part read
  (`CA/Pool/CasManifestReader.cpp:107-112`, event `ManifestInvalid`) and the relink of a fetched part
  (`CA/ContentAddressedMetadataStorage.cpp:2595-2601`, byte fetch). They then also take a header above the reader
  generation (`CA/Formats/CasFormat.cpp:107-111`) and an unknown critical key (`CA/Formats/CasTextFormat.cpp:337-339`).
  For the part read that adds one event. For the relink it is open decision 2.

**Tests** (gtest, suites named `CAS*`). "State unchanged": the adopted `(snap_generation, snap_attempt)`, its seal,
each life's fold cursor and hold; the `gc/state` token may change, as the rebuild renews its lease
(`CasGc.cpp:7282-7289`). Tests that pin the old codes today: [E: test pins][e-pins].

| Test | Injection | At the base |
|---|---|---|
| Store answer on a ref record fails the rebuild, state unchanged | a present, malformed incarnation value on the read of the record at the cursor, an epoch head, a record after the cursor. Armed on the read that follows the replay's reads of that key; the test asserts that this read happened | fails: commits at the chain end |
| Backend `read` throws `CORRUPTED_DATA` on that read | round fails with the new code after one attempt | fails: commits at the chain end |
| Newer format at the cursor, and at an epoch head | the error names the record's key. Epoch head: cursor and checkpoint snapshot in different epochs; the test asserts the head key was read | fails: chain end |
| Unknown hash algorithm in a manifest of a part removed after the cursor | manifest word | fails: chain end |
| Request layer | malformed raw value on `read`, on `head`, on a `list` entry that carries a value; backend `stream` that throws a malformed-record code at open; a refill that throws one. Each: new code, one attempt | fails on the code |
| Part read and relink of a manifest with an unknown algorithm, a newer header, an unknown critical key | part read: the `ManifestInvalid` event and `UNKNOWN_FORMAT_VERSION` for each; relink: the outcome of open decision 2 | fails on the code or the event |
| fsck does not report `namespaces_chain_broken` for a store answer | malformed incarnation value, not a generic S3 error | fails |
| Recovery does not re-read the checkpoint for a store answer | store answer on the snapshot base read, checkpoint token moved meanwhile: no re-read, the original failure surfaces | fails: restarts as `BaseMoved` |
| GCS dialect | response with differing metadata headers reaches the caller as the new code | fails on the code |

Pins, which pass at the base: a stored query exception keeps its identity (same `exception_ptr`) on a plain read, an
observation outside `OwnerScope::owed`, a stream open and a refill. Inside `owed` a settlement read consumes it
(`CasRequests.cpp:1270-1286`): `CASOwnerStop.OwedFailedReadBecomesNotObserved` gains a stored `CORRUPTED_DATA` arm,
`GaveUp` `Unresolved` with `NotObserved`, one read, no reissue. Backend `read` throws each of the three other malformed-record codes,
attempts and final error unchanged; bad bytes at the cursor still end at the chain end; a conditional write that
observes a token-less object in the write itself (`emuObserveToken`, `CasObjectStorageBackend.cpp:843`) keeps its code.

### A2. Condemned rows in a planned rebuild {#a2}

Own spec and pull request: `2026-12-21-cas-rebuild-condemned-rows-design.md`. It depends on step 3 of A1
(`algoFromByte`) and on the refill conversion of step 1. A1, A3 and A4 do not depend on it.

### A3. STOP cancels the running round before it waits {#a3}

**Decision.** `gcStop` signals twice, each time with `requestStop` on a snapshot of the scheduler taken under
`pointer_mutex`: before `lifecycle_mutex` (new), and under `lifecycle_mutex` before `gc_scheduler_mutex` (exists,
`CA/ContentAddressedMetadataStorage.cpp:1156-1164`). Then it calls `stop` under both locks, as today (`:1186`).
The promise: STOP cancels the round that runs when the command arrives. It does not say when the STOP query returns.

**Today.** `gcStop` takes `lifecycle_mutex` (`:1153`) before its first signal. `gcStart` holds `lifecycle_mutex`
while it waits for `gc_scheduler_mutex` (`:1194-1195`); a manual round holds `gc_scheduler_mutex` while it waits for
the running round (`:652`); `runFsckNow` holds `lifecycle_mutex` for a whole scan (`:1238`).

| Interleaving with a running rebuild | Today | New |
|---|---|---|
| STOP alone | signalled | signalled |
| RUN waiting, then STOP | signalled (`CASGCTeardownStop.StopEndsARebuildThatAManualRoundWaitsBehind`) | signalled |
| Second REBUILD waiting, then STOP | signalled: the signal precedes `gc_scheduler_mutex` | signalled |
| RUN waiting, START waiting, then STOP | STOP waits for the rebuild to end | signalled; the rebuild ends `Cancelled` |
| FSCK running, then STOP | STOP waits for the scan before it signals | signalled at once; the STOP query returns after the scan |
| FORGET running, then STOP | STOP waits for FORGET | signalled before FORGET's fence when STOP's snapshot precedes FORGET's detach (`:1116`); else nothing to signal. No START can run: FORGET holds `lifecycle_mutex` (`:1100`). FORGET stops and joins the same object (`:1139`) |

**Why the early signal is safe.** `requestStop` is a no-op on a stopped scheduler, and `start` joins the workers a
`requestStop` left before it sets `Running` (`CA/Gc/CasGcScheduler.cpp:147-158`, `:192-205`), so a signalled round
cannot run on through a restart. The full argument is in [E: A3 proof][e-a3].

**Known limit: STOP can wait for a round admitted after its early signal.**
1. Rebuild R1 runs; RUN1 waits for it under `gc_scheduler_mutex`; START1 waits for RUN1 under `lifecycle_mutex`.
   STOP signals early.
2. R1 ends, RUN1 finishes, START1 restarts the scheduler.
3. Before STOP gets `lifecycle_mutex`: REBUILD2 is admitted and runs, RUN2 takes `gc_scheduler_mutex`, START2 takes
   `lifecycle_mutex`. STOP waits for START2, then RUN2, then R2, whose ref planning has no time bound
   (`CasGc.cpp:7389-7390`).

It needs two `SYSTEM CAS GC START` commands, a rebuild and a manual round issued during one STOP. When STOP gets
`lifecycle_mutex` first, its second signal cancels whatever runs. Workaround: a second STOP. The limit has no test:
a test of it would pin the wait.

**Not in this change: serialize new background admission against a pending STOP.** A stop-pending marker that makes a
waiting START a no-op and refuses REBUILD closes the limit. Cost: it changes what START does, adds a state to the
lifecycle commands and needs its own interleaving tests. The case needs two concurrent START commands during a STOP.

**Not in this change: `forgetDisk`.** `Pool::forgetDisk` stops GC after the fence on purpose: intent
(`CA/Pool/CasPool.cpp:1424`), fence (`:1429`), then stop and join (`:1435-1436`), all under `lifecycle_mutex`, so no
START can follow that stop. A signal before the lock is a different change.

**Visible state** (docs, `docs/en/antalya/cas/operations/debugging.md:524` and its section):
- Between the early signal and the end of the round, `system.cas_gc` shows `state = 'Running'` and
  `gc_stopped_since` `NULL`: a running attempt has precedence (`CasGcScheduler.cpp:1032-1039`), and the column is
  filled only in state `Stopped` (`src/Storages/System/StorageSystemCasGc.cpp:139`).
- `is_leader` can read 0 or 1 until the final join; `stop` clears it after the join (`CasGcScheduler.cpp:215-221`).
  A restart between the signals skips that clear.
- A waiting manual round is not cancelled: it runs its own round after the rebuild is cancelled.

**Tests** (`src/Disks/tests/gtest_cas_gc_teardown_stop.cpp`). No test depends on thread timing. Each parks the
rebuild in the `RoundStart` hook, waits with a deadline for the scheduler's internal stop time
(`gcLiveState()->gc_stopped_since`, as its lines 545-554 do), and releases every parked thread in every outcome.

| Test | Handoff point | At the base |
|---|---|---|
| RUN and START waiting, then STOP: signalled; after release `RoundFinish` is `Cancelled` | RUN and START are seen asleep (`threadSleeps`) before STOP starts | fails on the deadline |
| FSCK holds `lifecycle_mutex`, then STOP: signalled | the scan is parked in its `check_interrupted` callback, which runs under `lifecycle_mutex` (`ContentAddressedMetadataStorage.cpp:1238-1241`) | fails on the deadline |
| STOP's second signal cancels a round admitted after the first | new test seam in `gcStop`, between the early signal and `lifecycle_mutex`, like `gc_verb_admit_window_hook_for_test` (`:650-651`). STOP parks there; START restarts; REBUILD2 is admitted and parked in `RoundStart`; RUN2 is seen asleep behind it, holding `gc_scheduler_mutex` (as lines 535-543 do), so `stop` cannot be what cancels; STOP is released; the stop time appears before REBUILD2 is released | does not compile (no seam) |
| Second REBUILD waiting, then STOP | | passes: a pin |

### A4. A queued rebuild is visible, and every lost request is logged {#a4}

**Decision.** Line numbers without a file in this item are in `CA/Gc/CasGcScheduler.cpp`.
- `system.cas_gc` gets `rebuild_queued` (`UInt8`) and `rebuild_queued_is_forced` (`UInt8`), read from
  `rebuild_request` under the scheduler `mutex`. Two columns of a public table.
- The result row of `SYSTEM CAS GC REBUILD` keeps `status = 'Queued'` (`CASCommandOutput.GcRebuildRowIsQueued`).
  `queueRebuild` returns the effective force flag, the OR of the joined requests, captured under `mutex`
  (`:295-299` returns the caller's flag today). A join is reported in the log line of the command
  (`src/Interpreters/InterpreterSystemQuery.cpp:2564`).
- **One function takes a queued request, and closing the queue is the same critical section.** Under `mutex` it
  sets the closing state (`Stopped`, or `loop_exited`) and exchanges `rebuild_request` for empty. It returns the
  taken request. The caller logs once, outside the lock, at warning level:
  `CAS GC rebuild on disk '{}': the queued request is dropped: {}`. A second call finds nothing and logs nothing.
  `queueRebuild` admits under the same `mutex` and refuses when `loop_exited` or not `Running` (`:292-294`), so no
  request can be admitted after the close and escape the log.
- Callers: `requestStop` (takes the reason as an argument), the catch of a failed `start` (`:172-181`), and
  `mark_loop_exited` (`:723-729`), which covers every loop exit, including the two calls on a terminal exit
  (`:730`, `:737`).

| State | Event | Request | Log |
|---|---|---|---|
| None | REBUILD refused at admission: scheduler stopped, readable state without `FORCE`, lease held elsewhere (`:251-288`) | not queued | the exception of the command |
| Queued | second REBUILD admitted | kept; force flag is the OR | information: joined a queued request, effective flag |
| Queued | STOP | taken | warning, once, reason `GC STOP`. With A3 each of the two signals logs what it takes: the second can take a request admitted after a restart |
| Queued | loop exit: pool terminal or forgetting, before the round mutex (`:772-773`) or under it (`:823-824`); teardown (`:794-795`) | taken | warning, once, reason `the pool is terminal or being forgotten` or `teardown` |
| Queued | FORGET | taken by whichever comes first: the loop's own exit on the published intent, or `stop` from the pool's callback | warning, once, with the reason of the caller that took it |
| Queued | scheduler `start` fails | taken | warning. Not reachable through the storage commands: `gcStart` and `queueGcRebuild` serialize on `gc_scheduler_mutex` |
| Queued to running | the loop takes the request (`:837-842`) | slot free again | none. A second request can be queued while the first runs: `rebuild_queued` is 1 during a running rebuild |
| Running | STOP or teardown | | `RoundFinish`: `Cancelled`; `Failed` when a non-transient error coincided (`:566-570`); committed when the stop came after the last check (`CA/Gc/CasGc.cpp:7722`). The existing information line |
| Running | lease gone at the tick (`NotLeader`) | | warning: the rebuild did not run, this server no longer holds the GC lease |
| Running | refusal (`Failed` with a reason); exception; commit | | warning with the refusal text; the existing line (`:914`); `RoundFinish` |
| Any | the process dies | lost | none; documented |

**Tests.**
- gtest per "Queued" row that takes the request, except the failed `start`: the warning appears exactly once with its
  reason, and the column is 0 afterwards. FORGET: exactly one line, either reason.
- Join: the loop is parked so it cannot take the request, `gc/state` absent or undecodable; queue with `FORCE`,
  then without it. The second result is forced, both columns are 1, and one information line reports the join. The
  reverse order would pass at the base, which stores the OR and returns the caller's flag (`:295-299`).
- A request offered after the loop marked its exit is refused by `queueRebuild`, and none is left in the slot.
  A request queued while a rebuild runs: column 1 during the run; the two are logged apart.
- `NotLeader` and the refusal: extend `CASGCRebuildRound.RequestWhoseTickFindsTheLeaseGoneIsDropped`
  (`src/Disks/tests/gtest_cas_gc_rebuild_request.cpp:748`).
- The failed `start` has no test of its own: queuing between lines 158 and 161 needs a pause that does not exist.
  Two existing pins of the full ordered column list gain the two columns: `CASGCLiveState.ColumnOrderAndTypes`
  (`src/Disks/tests/gtest_cas_gc_live_state.cpp:1790-1806`) and the reference of `05821_cas_gc_table`.

**Docs.** `docs/en/operations/system-tables/cas_gc.md`, the column comments in
`src/Storages/System/StorageSystemCasGc.cpp`, `debugging.md:548-549` and `:757-766`.

## Series B: dashboards and alerts {#series-b}

Files are under `utils/cas-monitoring/`. Panels that keep their expression: [E: unchanged panels][e-panels].

### B1. A `NULL` of the newest generation is shown as unknown {#b1}

- `dashboards/sql/cas-sql-gc.json` panel 25 (10 columns) and `cas-sql-overview.json` panel 30 (2 columns): select the
  row once, `argMax(tuple(...), statistics_generation)`, as the fixed columns do. `statistics_time` comes from the
  same tuple. Both targets carry `query` and `rawQuery`; both change together.
- `cas-sql-overview.json` panel 48 (`Growth/day`) chooses the newest generation after the filter "this server has
  both measurements" (`HAVING ... t_p = t_gen AND t_b = t_gen`, then `max(gen) OVER (PARTITION BY g, disk)`), so a
  lagging server wins. Choose the newest first; a minute whose newest server lacks a measurement is no endpoint.

### B2. Native alert rules and several pools {#b2}

**Decision.** The native rule file keeps its documented convention: one copy per pool, scoped by a `job` selector
(header of `alerts/cas-alerts-prometheus.yml`, lines 1-23). No rule is regrouped `by (job)`. The change makes the
convention complete and tested.

**Contract of a per-pool copy.**
- Every vector selector of every copied rule carries the pool's matcher: inside `absent(...)`, under `offset`, and in
  the `scalar(max(...Generation...))` subexpressions.
- Each copy has its own group names, and every alert of a copy carries a label `pool`. Without it two pools that fire
  the same rule produce identical alerts: the 17 pool-wide rules aggregate away every input label.
- Per-server rules (`sum by (instance)`, for example lines 65, 74, 83) get the same matcher: two jobs can reuse an
  `instance` value. `CasServerDown` (line 220) names the scrape job; the header says to edit it per copy.

The header and the README list the 17 pool-wide rules ([E: rule names][e-rules]) and say what happens without
scoping when one Prometheus scrapes two pools with the same disk name: `max`, `min` and `sum` mix the pools,
`scalar(max(...))` compares against the other pool's generation, and an `absent(...)` rule stays silent while any
pool has the series. The native example at `docs/en/antalya/cas/operations/monitoring.md:606` gets the same sentence.

**How a copy is produced** is open decision 3. `alerts/tests/cas-alerts-scoped.rules.yml` holds two hand-kept
variants of `CasGcNoFirstSuccess`, native and operator. The produced copy replaces the native one; the other stays.

### B3. A disk without statistics is shown as such {#b3}

**Decision.** Prometheus panel `Unknown sums` (panel 44 of `dashboards/prom/cas-prom-overview.json`) gets a row for a
disk that is live on a selected server and has no generation series on any selected server, with a fifth value
`no statistics` in a neutral colour. Its baseline becomes "generation series, or `CASDiskIsLive == 1`", each as
`max by (namespace, chi, disk)` over the servers selected by `$hostname`. Rows that exist today keep their value.

**Not changed.**
- SQL panel 47 reuses the result of panel 5 (`"panelId": 5`). Panel 5 returns `sums_unknown` `NULL` when a selected
  disk has no statistics, and panel 47 maps `NULL` to `unknown`. It never shows `all known` for such a disk.
- The rule `CasPoolStatisticsMissing` (native rule file, lines 321-323). Its leader prerequisite already excludes a
  read-only disk and a disk without GC: without a scheduler no `CASGCIsLeader` is exported
  (`src/Interpreters/ServerAsynchronousMetrics.cpp:421-423`). A live condition adds nothing: a terminal pool makes the
  loop exit and clear the leader flag (`CasGcScheduler.cpp:733-737`); a transient non-live pool keeps its statistics.

| Disk state, over the selected servers | `CASDiskIsLive` | Generation series | Panel 44 today | Panel 44 new |
|---|---|---|---|---|
| Statistics present | 1 | present | `all known`, or values 1-3 for unknown sums | same |
| A server leads, no server shows statistics | 1 | absent | no row | `no statistics` |
| Read-only disk; GC disabled | 1 | absent | no row | `no statistics` |
| Leader shows none, a follower keeps an older generation | 1 | present, old | the follower's value | same |
| Not live on any selected server, statistics head retained | 0 | present | by the series | same |
| Not live, no statistics | 0 | absent | no row | no row |
| Live on one selected server, not live on another | 1 and 0 | either | | as for 1 |
| The selection excludes the only server that reports the generation | 1 | absent in the selection | no row | `no statistics` |

### B4. `extrapolate` off {#b4}

`extrapolate: false` on the 16 timeseries targets of the SQL dashboards that have it `true`: 8 in `cas-sql-gc.json`,
4 in `cas-sql-overview.json`, 4 in `cas-sql-incident.json`. Table and stat targets keep `true`.

### B5. Garbage arrival mixes disks {#b5}

`CASBlobsDeletedBytes` is a profile event with no disk label. Prometheus panel 38 of `cas-prom-gc.json` draws one
line per disk and adds to each the deletion rate of all selected servers of the `chi`; its description says so. SQL
panel 44 of `cas-sql-gc.json` draws one line: garbage summed over the selected disks plus the deletions of the
selected servers. The choice is open decision 4.

### Tests for series B {#b-tests}

`promtool` and the dashboards are not run by CI. Each test says what it cannot show.

**Stateless test of the SQL dashboards** (new, next to `06037_cas_runbook_queries_analyse`, which reads the
repository tree the same way; it fails with a clear message when `utils/cas-monitoring` is not in the tree).
- It reads `targets[].query` from the JSON by panel id with `python3` and follows a `panelId` reference.
- Each tested panel has a fixture entry: its source tables with the expected number of occurrences (`system.cas_gc`,
  `system.asynchronous_metric_log`, `system.metric_log`), its macros, the expected result. The test fails when a
  count differs or a `$` macro is left. Sources become fixture tables created `AS` the system table.
- `$timeSeries`, `$timeFilter` and `$interval` are expanded by the test's own text: a model of the Altinity plugin,
  not the plugin.
- JSON checks: no target of a panel of `type` `timeseries` has `extrapolate: true`; `query` equals `rawQuery`.

| Panel | Fixture and expected result | Fails for |
|---|---|---|
| gc 25, overview 30 | two disks, two generations; the newer has `NULL` counters on one disk, and the older has the later `statistics_time`: `NULL` for that disk, with the age of the newer generation; gc 25 also returns the newer `generation` (overview 30 has no such column) | per-column `argMax`: the older value; `max(statistics_time)`: the older age |
| overview 48 | range of 6 h or more; per-host samples in both endpoint windows; an older complete server and a newer one without measurements in the only eligible end minute: `NULL`. Controls: the newer server complete: a number; a disk with no observation in the range: `NULL` | the base query: the lagging server's growth |
| overview 5 (source of 47) | one selected disk without statistics: `sums_unknown` is `NULL` | nothing: a pin |
| gc 44, with option (a) of open decision 4 | two disks with unequal slopes, deletions on one; one disk selected; a gap in the input of the difference; a selected disk without statistics: no value | a wrong grouping, which equal values would hide |

**`promtool` rule tests** (`alerts/tests/`), run by hand as `utils/cas-monitoring/README.md:138-140` says; the pull
request text carries the output. On the produced copies of three pools, several hosts each, overlapping `instance`
values: for every pool-wide rule a case with one unhealthy pool, and one case where two pools fire the same rule at
once. Assertions: the number of alerts and their `pool` labels. A selector left unscoped inside `absent(...)` fails
the first case; a copy without the `pool` label fails the second. B3 adds no rule case.

**Panel expressions under `promtool`.** The expression of Prometheus panel 44 (and of 38 with option (a)) is taken
from the JSON by a documented `jq` and `sed` line that substitutes the Grafana variables, and pasted into
`promql_expr_test` cases. Nothing checks later that the pasted text still equals the JSON.
- Panel 44: one case per row of the B3 table. The rows "read-only", "selection excludes the reporting server" and
  "not live, no statistics" fail for a baseline of the generation series alone or of `CASDiskIsLive` alone.
  Panel 38: two disks with unequal slopes, deletions on one, a partial host selection.

## Small items {#small-items}

Changes without a design. Items with no user-facing defect: [E: checklist][e-checklist]. The answer to every review
comment: [E: comment coverage][e-coverage]. Docs that would otherwise tell an operator something false:

| Text | Change |
|---|---|
| "The manifest lands later": `monitoring.md:433`, `debugging.md:588` | The writer stores the manifest before the precommit; the real state is a manifest lost after it was written. A removed precommit with an absent body is skipped (`CasGc.cpp:4494-4495`); for an added one the build floor decides (`:4497-4521`) |
| "Run the command where `is_leader` is 1": `debugging.md:538`, the refusal text at `CasGcScheduler.cpp:285-287`, `CA/Pool/CasServerRoot.cpp:684`, `:691`, `CA/Pool/CasPool.cpp:993`, the comment at `InterpreterSystemQuery.cpp:1150` | After a STOP or a failed round no server shows `is_leader = 1`. New text: compare `gc_id` with `leader_gc_id` on each member. `leader_gc_id` is the owner that server last read; it can be empty or stale (`cas_gc.md:37`). REBUILD needs a running scheduler on the lease holder, so run `SYSTEM CAS GC START` there first. A manual RUN can take a free lease or renew its own, on a stopped scheduler too (`CasGcScheduler.cpp:711-714`); it cannot take another server's lease. If the holder is gone, the scheduler loop of another server takes the lease after its observation window |
| A1: `debugging.md:594-596`. A3: `debugging.md:524` and its section, `docs/en/antalya/cas/architecture/garbage-collection.md:1471-1473` | A1: the classes that still end at the chain end. A3: the promise, the known limit, the visible state |

Other items of this pull request:
- Two runbook queries in `debugging.md` (PR 3122 item 1a): deduplication efficiency, GC progress.
  `06037_cas_runbook_queries_analyse` checks that they analyse; it does not check their result.
- The merge, mutation and move controls of `tests/integration/test_cas_request_window/test.py` (lines 1614, 1626,
  2318) use `pause_after_bytes` instead of a 1 s margin (PR 3174 item 3). Its own commit.

## Open decisions for the owner {#open-decisions}

1. **Planned rebuild or repair: may a rebuild give up a cursor.** Covers the classes "bad bytes", "absence or
   disagreement" and "state of the prior seal" of A1.
   - (a) One command; the chain end stays for those classes. Cost: a planned rebuild on a pool with one damaged or
     absent record commits, stops folding the removals after that life's old cursor, and clears a hold at or below
     the recovered end, which re-enables deletion pool-wide. A later orphan manifest sweep condemns the blobs of such
     a removed part only when the manifest is readable and eligible: coverage and a cursor in a later epoch
     (`CasOrphanManifestSweep.cpp:481-501`), the build floor, the sweep budget. A namespace that stays in one epoch,
     or an undecodable manifest, is never reclaimed. An absence can be a transient 404 of a non-conforming store.
   - (b) A planned rebuild fails on every such cause; a separately named form (for example `REBUILD REPAIR`) permits
     the chain end and names what it gave up. Cost: a grammar form, an access type, tests and docs, about 150-250
     lines; public surface; depends on decision 5. A store answer that repeats (A1) then fails only the planned form.
   - Recommendation: (a) here, (b) as its own task with CAS-141 and CAS-506. A1 already fails every cause that a
     read or a format signals.
2. **Relink of a fetched part whose manifest is in a newer format.** The `catch` takes only `CORRUPTED_DATA` today:
   an unknown algorithm falls back to a byte fetch, a newer header fails the fetch.
   - (a) The `catch` takes `UNKNOWN_FORMAT_VERSION` too: every such manifest falls back to a byte fetch. An older
     replica in a rolling upgrade keeps fetching. Cost: one more fallback case.
   - (b) The `catch` stays: an unknown algorithm fails the fetch, like a newer header. Cost: an older replica cannot
     fetch such a part until it is upgraded.
   - Recommendation: (a). The byte fetch is the ordinary replicated fetch and needs no trust in the manifest.
3. **B2: how a per-pool copy of the native rules is produced.**
   - (a) Every vector selector of `cas-alerts-prometheus.yml` carries the matcher `job=~".*"`, which matches every
     series. One documented `sed` command rewrites it to the pool's job, prefixes the group names and adds the `pool`
     label. Cost: every expression of the file changes its text, with no change of behaviour; no tool.
   - (b) A script rewrites the selectors of the file as it is. Cost: a tool that edits PromQL by pattern, and its tests.
   - (c) Docs only; the test keeps hand-written scoped copies of the 17 rules. Cost: the copies drift from the file.
   - Recommendation: (a).
4. **B5: what the garbage arrival panels show.**
   - (a) Prometheus panel 38 becomes what SQL panel 44 is: one line per `(namespace, chi)`, deletions plus the growth
     of condemned bytes summed over the selected disks. Descriptions keep the note on the blob header and add: select
     one disk per pool and every CAS pool of the servers. Cost: one expression, two descriptions. Still wrong when two
     selected disk names mount one pool (`utils/cas-monitoring/README.md:28`) or the selection omits a pool that deletes.
   - (b) A per-disk metric of deleted bytes: a correct per-disk line. Cost: a product change and a new metric name.
   - (c) Leave it: each line of panel 38 includes the deletions of every disk, as its description admits.
   - Recommendation: (a) now, (b) as a task.
5. **CAS-506: the decision of 2026-11-19 to remove `SYSTEM CAS GC REBUILD` from SQL.** This change extends the
   command. (a) Withdraw that decision. (b) Keep it: A4 is dropped, and the upgrade step that tells operators to run
   `REBUILD FORCE` (`docs/en/antalya/cas/operations/monitoring.md:517`) needs a replacement first. Recommendation: (a).
6. **A new error code in the shared `src/Common/ErrorCodes.cpp`** (two lines: the code and `END`), or an exception
   subclass in `CA/Backend`. Recommendation: the code. A type is lost when a `catch` rethrows by code, and the copy
   is `CORRUPTED_DATA` again, which fails toward the chain end. The file already has three CAS codes.

## Left to the builder {#left-to-the-builder}

- Log wording, test names, fixture layout, the name of the new error code, the form of the conversion helper of A1.
- The order of commits inside a series, with one rule: a test that pins new behaviour lands with the code.

## Gates {#gates}

On the exact pushed tree: release and ASan unit tests with the `CAS*` filter (every suite touched here starts with
`CAS`); fast build, C++ style check, the touched stateless and integration tests, the new dashboard test;
`promtool check rules` and `promtool test rules` over `alerts/tests/`, by hand, output in the pull request text.

[e-census]: 2026-12-21-cas-review-findings-followup-evidence.md#a1-cause-census
[e-short]: 2026-12-21-cas-review-findings-followup-evidence.md#read-completeness
[e-a1]: 2026-12-21-cas-review-findings-followup-evidence.md#a1-inventories
[e-pins]: 2026-12-21-cas-review-findings-followup-evidence.md#a1-test-pins
[e-panels]: 2026-12-21-cas-review-findings-followup-evidence.md#b-unchanged-panels
[e-rules]: 2026-12-21-cas-review-findings-followup-evidence.md#b2-pool-wide-rules
[e-a3]: 2026-12-21-cas-review-findings-followup-evidence.md#a3-proof
[e-checklist]: 2026-12-21-cas-review-findings-followup-evidence.md#checklist
[e-coverage]: 2026-12-21-cas-review-findings-followup-evidence.md#comment-coverage
