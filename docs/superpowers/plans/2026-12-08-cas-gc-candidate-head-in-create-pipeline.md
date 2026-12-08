# CAS GC: candidate `HEAD` in the create pipeline — implementation plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or
> superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Rework https://github.com/Altinity/ClickHouse/pull/3000 so a blob that reaches in-degree zero with no row
gets one pool job (`HEAD`, pure decision, `PUT` when admitted) instead of a speculative candidate `HEAD` window, then
measure the rework against both controls.

**Architecture:** `GcReadAhead::startCreate` becomes a generic `startJob`. The fold starts a fresh-transition job
through a new `FoldJobs` capability and holds its run record, in a three-state held record, until the answer is
taken in send order. `Gc::fold` supplies the job (I/O plus pure decision, value-owned) and the take-time side effects.
The candidate hint machinery and ten `fold_reduce` keys go away; `reduce_wait_us` is added.

**Tech Stack:** C++23 (ClickHouse), gtest (`unit_tests_dbms`), ca-soak harness (bash, Python 3, docker compose),
`tc netem`.

**Spec:** `docs/superpowers/specs/2026-12-08-cas-gc-candidate-head-in-create-pipeline-design.md`. Its "Owner
decisions" section is binding. Line references to code below are at `20c90ab6db33`.

## Global Constraints

**Paths and names.**
- `$PR1` = `/home/mfilimonov/workspace/ClickHouse/cas-pr1`, the code worktree, on branch
  `work/antalya-26.8/cas-gc-reduce-speed`.
- `$CA` = `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed`.
- `$W` = `/home/mfilimonov/workspace/ClickHouse/master/tmp/pr3000-rework`, for bench work and results.
- `$H` = `$W/harness/utils/ca-soak`, the pinned harness (Task 9).
- Read code at the PR head with `git -C $PR1 show 20c90ab6db33:<path>`.

**Scope (from the spec).**
- No format change, no new setting, no new count budget.
- Protocol steps per blob are unchanged: `HEAD`, then `PUT`, in one job.
- `create_window` stays `width` (owner decision 1).
- The create budget is charged at send (decision 2).
- `IndegZero` is emitted at take (decision 3).

**Code rules.**
- Allman braces.
- No `sleep` to fix a race.
- No fallback paths.
- `LOGICAL_ERROR` tests are death tests (`AGENTS.md`).
- Comments give the reason, never a plan, spec, review round or task id. Keep them to one or two lines.
- Doc and commit text follows `~/.claude/skills/tech-prose/STYLE.md`. Code names go in backticks, functions are
  written as `f`, and logical errors are called an "exception", not a "crash".

**Git.**
- Add new commits only: no rebase, no amend.
- `git add` exact file paths, never a directory or `-A`.
- Commit without `-s`. The message ends with two trailer lines typed by hand, in this order: `Signed-off-by: Mikhail Filimonov <mfilimonov@altinity.com>`, then `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`. No other trailer.
- Nothing is pushed. No GitHub comment is posted. Both wait for the owner.

**Gates.** Every code task ends with all three; all are run in `$PR1`.
- **G-rel**
  `flock /home/mfilimonov/workspace/ClickHouse/master/tmp/ninja.lock ninja -C build unit_tests_dbms > build/build_tN.log 2>&1; echo "NINJA_EXIT=$?" >> build/build_tN.log`.
  Then, only if `tail -1 build/build_tN.log` is `NINJA_EXIT=0`:
  `build/src/unit_tests_dbms --gtest_filter='CAS*' > build/test_tN_cas.log 2>&1; echo "GTEST_EXIT=$?" >> build/test_tN_cas.log`.
- **G-asan:** the same two commands in `build_asan` (ASan + UBSan), with logs `build_asan/build_tN.log` and
  `build_asan/test_tN_cas.log`.
- **G-fast:** the same flock and ninja form with target `clickhouse` in `build_fast` (ENABLE_TESTS=0,
  ENABLE_LIBRARIES=0), log `build_fast/build_tN.log`.
- `N` is the task number. ninja never gets `-j`.
- **Pass:**
  - every build log ends in `NINJA_EXIT=0`;
  - every test log ends in `GTEST_EXIT=0`. The one exception is below;
  - `grep -a '^\[  FAILED  \]' build/test_tN_cas.log` is empty, except for the one allowed failure below;
  - `grep -a '^\[  PASSED  \]'` shows a test count.
- Read logs with `grep -a`, never `cat` them whole.
- The gtest filter is exactly `CAS*`.
- **The one allowed failure:** until Task 4, `CASGCReadAhead.CandidateHeadsAreExactlyTheTakesOnALowTakeRatioShard`
  fails at width 8. A non-zero `GTEST_EXIT` passes only if the full `[  FAILED  ]` list is exactly that one test. Nothing is pushed before Task 19, so this red stays local.

**Bench.**
- Arms:
  - **T** (treatment): the branch head after Task 6.
  - **A** (control A): `20c90ab6db33`, standing in for the spec's `8a212b543b62`. Its `Gc/` is identical to
    `8a212b543b62`. It is also the treatment's base, so the two `antalya-26.8` merges drop out of the comparison.
  - **B** (control B): `c4d694a2e371`, the binary `master/tmp/gc-bastille/bin/control/clickhouse`.
- Every drain-bench stand (W1, W3, W4) runs at width 48 with the profiler: configs `conc48+global_profiler`
  (`$H/gc-bench/prof/`).
- W2 stands run with defaults. 48 is already the default width in T and A, and W2 has no time or occupancy figure:
  the spec calls W2 "the gate and health", "not speed".
- **Runs per cell** (owner decision 5, "trimmed"; a cell is one workload, store and mode):
  - T and A get two runs. A third run is added only if the first two differ by more than 5 % on the cell's main
    figure: `blobs_per_s` for W3 and W4, `fold_reduce_s` for W1, and the ratio for W2.
  - B gets one run.
  - Order per cell: run 1 `T A B`, run 2 `A T`, run 3 (if needed) `T A`.
  - A cell's figure is the mean of T's runs and the mean of A's runs. For B it is its one run.
- Cloud credentials:
  - They come only from `$H/configs/aws.env` and `$H/configs/gcs.env`, through the scripts.
  - Their values are never printed: no `cat`, `set -x`, `env` dump or `docker inspect` of a stand.
  - The S3 bucket and region are exported as `GCB_S3_BUCKET` and `GCB_S3_REGION`, with the values in
    `master/tmp/gc-bastille/tools/standup.sh:15`. They are never written into a file under `$W`.
- Stands:
  - One stand per store at a time. This is the method of `master/tmp/gc-bastille/REPORT.md`, section "Method".
  - Local timing runs (W1-RustFS, W4) run with no other local stand up.
  - Processes are stopped by exact PID only.

## Review Focus

1. **A fold that throws while a pool job runs.** The job must finish before the fold's state dies, and the round
   must not commit. Pinned by Task 6, `ThrowingRoundDrainsItsFreshTransitionJobsBeforeReturning`.
2. **Several shards.** Each shard drains its own jobs before the next shard starts, so no answer crosses a shard
   boundary. Pinned by Task 4: the two-shard stale-run test asserts zero stale `HEAD`s per shard and equal rows.
3. **A create cap at width 1.** An admitted absent fresh transition spends the slot, so the next present blob gets
   `candidate(t)` and no `PUT`. Pinned by Task 4, `WidthOneRequestTraceWithACreateCapOfOneSkipsTheSecondPut`.
4. **A suppressed round.** A fresh transition still condemns and creates (`Gc/CasIntentRules.cpp:95-97`). Pinned by
   Task 4, `ASuppressedRoundStillCreatesForAFreshTransition`.
5. **A slow first job.** `held` must stay at most `kHeldRunRecords + 1`, and at most `kHeldRunRecords` after each
   drain. Pinned by Task 4, `HeldRecordsStayWithinTheBoundBehindAnUnansweredJob`.

---

## Part 1: Code

### Task 0: Workspace and control A binary

No code. This produces the build dirs on the PR branch and the control A binary.

**Files:**
- Create: `$W/bin/LEDGER.md`, `$W/bin/A/clickhouse`, `$W/bin/B/clickhouse` (a copy)

- [x] **Step 1 (done by the controller): Record the observability head.** `$PR1` is free to switch: every observability commit is
  committed, and stashes and untracked files survive a branch switch.
  - Run `git -C $PR1 rev-parse HEAD`. Expected: `2f0112ad4a09…` on `work/antalya-26.8/cas-observability`.
  - Write it as the first line of `$W/bin/LEDGER.md`.
- [x] **Step 2 (done by the controller): Check that it is clean.**
  - `git -C $PR1 status --porcelain --untracked-files=no` prints nothing.
  - `pgrep -x ninja` prints nothing.
  - If either check fails, stop and report.
- [x] **Step 3 (done by the controller): Switch the branch.**
  - Run `git -C $PR1 switch work/antalya-26.8/cas-gc-reduce-speed`. Never `-f`: if the switch refuses, stop and
    report.
  - Expected: `git -C $PR1 rev-parse HEAD` is `20c90ab6db33…`.
- [ ] **Step 4: Regenerate the build graphs.**
  - Run `cmake .` in `$PR1/build`, `$PR1/build_asan` and `$PR1/build_fast`. A stale graph mixes struct layouts.
  - Log each to `<dir>/cmake_t0.log`.
- [ ] **Step 5: Baseline gates.**
  - Run G-rel with targets `unit_tests_dbms clickhouse`, then G-asan and G-fast, all with `N=0`.
  - Expected: all green.
- [ ] **Step 6: Save the control binaries.**
  - Copy `$PR1/build/programs/clickhouse` to `$W/bin/A/clickhouse`.
  - Copy `master/tmp/gc-bastille/bin/control/clickhouse` to `$W/bin/B/clickhouse`.
  - Append to `$W/bin/LEDGER.md` one line per arm: label, commit, `sha256sum`, and the build dir with its date.
    For B the commit is `c4d694a2e371`; the source is `master/tmp/gc-bastille/LEDGER.md` line 38.

### Task 1: Gate test and width-1 request trace

Tests only. This task adds the gate, which is red at width 8 on the PR head, and the width-1 golden, which is green.

**Files:**
- Modify: `src/Disks/tests/gtest_cas_gc_read_ahead.cpp`
  - `ShardShape` at 2606;
  - `mineStaleRunBlobs` at 2628;
  - `StaleRunOutcome` at 2700;
  - `runStaleRun` at 2740;
  - `CandidateHeadBackend` at 2518.
- Modify: `src/Disks/tests/gtest_cas_gc_intents.cpp`, after `TouchedKeyTheFoldGivesNoRowIsAdopted` (2196).

**Interfaces:**
- Produces (test-local):
  - `ShardShape` gains `size_t groups = 0` and `size_t group_stale = 0`. Ranks
    `[0, groups × (1 + group_stale))` come first. A rank is fresh iff `rank % (1 + group_stale) == 0`. The rest
    of these ranks are stale. The other fields follow these ranks unchanged.
  - `CandidateHeadBackend::headsByKey() const -> std::map<String, uint64_t>`: round-thread and worker counts summed
    per watched key.
  - `StaleRunOutcome::heads_by_key`.

- [ ] **Step 1: Write the gate test** `CASGCReadAhead.CandidateHeadsAreExactlyTheTakesOnALowTakeRatioShard`.
  - Shape `ShardShape{.groups = 16, .group_stale = 2 * kWindowAtEight}`, run by `runStaleRun` at widths 1 and 8.
  - At each width:
    - `stale_heads == 0` and `fresh_heads == 16`;
    - calibration of the keys against the double: `candidate_head_reads_issued == stale_heads + fresh_heads` and
      `candidate_head_takes == 16`.
  - Across widths: equal `heads_by_key`, `rows` and `intents`; `rows` is not empty.
- [ ] **Step 2: Write the width-1 golden.** Add `CASGcIntents.WidthOneRequestTraceOfFreshTransitions`.
  - Fixture: `makeSweepingPool`; blobs `a` and `b` in run order, both committed then dropped after one round; only
    `b` has a body; `a` has a planted stale intent. Clear the journal, then run the measured round.
  - Expected `blobRequests(journal)`:
    `{{Head, bodyKey(a)}, {Head, bodyKey(a)}, {Head, bodyKey(b)}, {Write, currentIntentKey(b)}}`. These are the fresh
    transition's `HEAD`, the adoption `HEAD`, then `HEAD` and `PUT` for `b`. Requests after the fold, if any, are
    part of the golden too.
- [ ] **Step 3: Run both on the unchanged tree.**
  - Run G-rel (`N=1`) with
    `--gtest_filter='CASGCReadAhead.CandidateHeadsAreExactlyTheTakesOnALowTakeRatioShard:CASGcIntents.WidthOneRequestTraceOfFreshTransitions'`,
    logged to `build/test_t1_red.log`.
  - Expected for the gate: FAIL. At width 8 `stale_heads` is 496 and `heads_by_key` differs. Width-1 counts,
    calibration (512 at width 8), fresh counts and decision equality pass.
  - Expected for the golden: PASS. If the journal differs from the prediction, the recorded journal is the golden.
    Paste it into the test and quote the difference in the commit message. The controller reviews any change to
    the golden against the prediction above before it is accepted.
  - If the gate fails anywhere else, its fixture is wrong: fix it before moving on.
- [ ] **Step 4: Gates.**
  - Run G-rel, G-asan and G-fast (`N=1`).
  - Expected: green, except for the one allowed failure.
- [ ] **Step 5: Commit.**
  - Files: both test files.
  - Message: `Add gate test: candidate HEADs equal takes on a low-take shard`.
  - The body quotes the red counts from `build/test_t1_red.log`.

### Task 2: Executor jobs and the reduce wait

This task makes `startCreate` generic and reads every wait through the `clock_ns` seam, inline runs included. It also
replaces the three executor-wait keys with `reduce_wait_us`, which fixes review comment B.

**Files:**
- Modify:
  - `$CA/Gc/CasGcReadAhead.h`: the `WaitStats` at 117-124, `startCreate` and `untakenCreates` at 132-141, and the
    `creates` map in the private section;
  - `$CA/Gc/CasGcReadAhead.cpp`: `discard` at 198-217 and `startCreate` at 229-295;
  - `$CA/Gc/CasGc.cpp`: `create_request` at 2738-2772 and the metrics at 4752-4769;
  - `$CA/Gc/CasGc.h`: one private member.
- Test: `src/Disks/tests/gtest_cas_gc_read_ahead.cpp`. The tests at 257-453 that call `startCreate` or
  `untakenCreates` move to the new names.

**Interfaces:**
- Produces, in `GcReadAhead`:

```cpp
/// Runs one job under the round's admitted generation: on the pool, or here before returning at concurrency 1.
/// The returned function waits for the answer or rethrows; call it once, on the owning thread.
template <typename Answer>
std::function<Answer()> startJob(std::function<Answer(CasOperation &)> request);
/// Jobs started on the pool whose answer is not taken yet; for tests.
size_t untakenJobs() const;
/// Owner-thread time spent on job answers, through `clock_ns`; zero while accounting is off.
struct JobWaits { UInt64 taken = 0; UInt64 wait_ns = 0; };
const JobWaits & jobWaits() const;
```

- Removed: `startCreate`, `untakenCreates`, `WaitStats` and `waitStats`.
- `discard` still waits, now through `clock_ns`, and adds that wait to the `wait_ns` of the slot's family. The spec
  lists the shard-end discard as a blocking point, so `reduce_wait_us` counts it.
- The pool submission, the first-failure rule and the registration the destructor waits on
  (`GcReadAhead.cpp:237-280`) stay in one non-template function shared by every `Answer` type.
- `fold_reduce` key `reduce_wait_us` =
  `(jobWaits().wait_ns + familyStats(PendingHead).wait_ns + familyStats(SpareHead).wait_ns + familyStats(CandidateHead).wait_ns) / 1000`.
  The `CandidateHead` term is temporary; Task 4 removes it together with the family.
- Removed keys: `intent_creates_awaited`, `intent_create_wait_us` and `head_discard_wait_us`.
- The class comment (`CasGcReadAhead.h:55-62`) and the `startJob` comment state that jobs are the fold's own
  requests, not read-ahead: never speculative, and answers are taken in send order. The class comment no longer
  says that workers compute no decision.
- In `Gc`:

```cpp
/// The intent create of one blob on an admitted worker operation. Logs a failure and counts the outcome
/// (`CASGCIntentCreated`, `CASGCIntentConfirmedExisting`, `CASGCIntentUnconfirmedCarry`) on the calling thread.
IntentCreateResult createIntentOnWorker(CasOperation & worker, const Layout & layout, const BlobRef & ref,
                                        const CanonicalIdentity & identity) const;
```

  This is the body of the inner lambda of `create_request` (`CasGc.cpp:2745-2764`), moved without change.
  `create_request` calls it, and Task 4's fresh job calls it too.

- [ ] **Step 1: Write the failing tests** in `gtest_cas_gc_read_ahead.cpp`.
  - `CASGCReadAhead.AnInlineJobChargesItsRunToTheJobWait`.
    - At concurrency 1, after `enableFamilyAccounting(&fakeClockNs)`, a `startJob<int>` whose body adds 7000 to
      `fake_now_ns` and returns 5.
    - The take returns 5.
    - `jobWaits().taken == 1` and `jobWaits().wait_ns == 7000`.
    - `untakenJobs() == 0` before and after the take.
  - `CASGCReadAhead.APoolJobWaitIsReadThroughTheClockSeam`.
    - Concurrency 4. The body parks on a `ManualBarrier`, then adds 9000 to `fake_now_ns`. The barrier is released
      by the test's clock function at the owner's first clock read inside the take, so the owner is waiting when the
      clock moves.
    - After the take: `taken == 1` and `wait_ns == 9000` exactly.
    - `untakenJobs()` is 1 before the take and 0 after it.
  - `CASGCReadAhead.ADiscardWaitIsChargedToItsFamily`.
    - Concurrency 4. A `PendingHead` hint parks on a `ManualBarrier`, released the same way at the owner's first
      clock read inside `discardRead`, then adds 5000 to `fake_now_ns`.
    - After `discardRead`: `familyStats(PendingHead).wait_ns == 5000`.
  - `CASGCReadAhead.ReduceWaitAtWidthOneIsTheTimeOfTheExecutorRequests`.
    - `RequestClockBackend`, a `CandidateHeadBackend`, advances `fake_now_ns` by `kTick` = 1 ms on every blob
      `HEAD` and intent `PUT`. `runStaleRun` takes it optionally and then installs `fakeClockNs` as the GC clock.
    - Shape `ShardShape{.tail = 8}`: fresh blobs only, so no peek, adoption, pending or spare request happens.
    - At width 1: `reduce.at("reduce_wait_us") * 1000 == kTick * 16` (one `HEAD` and one `PUT` per blob).
    - At width 8: `reduce.at("reduce_wait_us") * 1000 <= kTick * 16`.
  - Rename the existing tests' calls to `startJob<IntentCreateResult>` and `untakenJobs`.
    `CreateThatCannotBeScheduledLeavesNoCreateBehind` keeps its assertions.
- [ ] **Step 2: Run them.**
  - Build `unit_tests_dbms` (G-rel build command, `N=2`).
  - Expected: compile errors at `startJob` and `jobWaits`. That is the red.
- [ ] **Step 3: Implement** the interfaces above.
  - `create_request` in `CasGc.cpp` calls `createIntentOnWorker` and `reads.startJob<IntentCreateResult>`.
  - The metrics block emits `reduce_wait_us` and stops emitting the three removed keys.
- [ ] **Step 4: Run the four new tests and `CASGCReadAhead.*`.** Expected: PASS, except the gate (still red).
- [ ] **Step 5: Gates.** Run G-rel, G-asan and G-fast (`N=2`). Expected: only the allowed failure.
- [ ] **Step 6: Commit.**
  - Files: the three sources and the test.
  - Message: `Generalise GC creates into jobs and report reduce_wait_us`.

### Task 3: Held records own their rows

A refactor with no behavior change. A row enters `still_retired` when its record is written, and the record is
emitted before its create starts.

**Files:**
- Modify: `$CA/Gc/CasBlobInDegree.cpp`, the fold at 486-1021:
  - `OutstandingCreate` and `HeldRecord` at 551-561;
  - `writable`, `writeRecord` and `writeHeld` at 568-589;
  - `takeOldestAnswer` at 591-604, `emit` at 605-616 and `createAndRecord` at 618-632;
  - `observedRow`, `noteTokenRejected`, `noteUndecodable` and `carryUndecodable` at 635-665;
  - `settleBlob` at 689-833, `adoptOrphan` at 836-874 and `closeBlob` at 876-901.
- Modify: `$CA/Gc/CasBlobInDegree.h`. Move `kHeldRunRecords` here from `CasBlobInDegree.cpp:69`, as
  `inline constexpr size_t kHeldRunRecords = 16384;` with the comment "Run records the fold holds per shard
  behind the oldest unanswered request, after each drain.", so tests can assert the bound.
- Test: `src/Disks/tests/gtest_cas_blob_indegree.cpp`, next to
  `CASThreeCursorMerge.OutstandingCreatesWriteTheSameRunAndBoundWhatIsHeld` (1529).

**Interfaces (fold-local, consumed by Task 4):**
- One id counter numbers every entry of `outstanding`, and one emission sequence numbers every entry of `held`.
  Task 4's fresh jobs draw from the same two counters as row creates.
- `struct WithRow { RetiredEntry row; std::optional<PersistedEtag> replaced_token; std::optional<uint64_t> create; };`
  `create` is the id of the row create whose answer sets `delete_pending`.
- `struct WithoutRow { SourceEdgeRecord record; };`
- `struct HeldRecord { std::variant<WithRow, WithoutRow> state; };` Task 4 adds a third alternative.
- `writeRecord(HeldRecord &&)` works in this order:
  1. append the row to `rmr.still_retired`;
  2. if `replaced_token` is set, append `ReplacedEntry{still_retired.size() - 1, *replaced_token}` to `rmr.replaced`;
  3. append the run record.
- `struct DecidedRow { RetiredEntry row; std::optional<PersistedEtag> replaced_token; std::optional<CanonicalIdentity> create; };`
- `settleBlob(const BlobRef &, const std::optional<RetiredEntry> &) -> std::optional<DecidedRow>`. It no longer
  pushes to `still_retired` or `replaced`, and no longer starts creates. Lists filled at decide time stay as they
  are: `spared`, `to_standing`, `body_deletes`, `intent_deletes`, `spare_intent_deletes`, `adopted`, `confirmed`.
- `adoptOrphan(const BlobRef &, const Layout::ParsedBlobIntentKey &) -> std::optional<RetiredEntry>`.
- `observedRow`, `noteTokenRejected`, `noteUndecodable` and `carryUndecodable` take the blob as an argument.
  `carryUndecodable` returns the carried row.
- `closeBlob` order:
  1. `settleBlob`, then `adoptOrphan` under today's guard (`CasBlobInDegree.cpp:887`): a nomination, no row, no
     `cur_condemned`, and `cur_edges == 0`;
  2. emit the held record: with row, or the `Zero` marker only when `cur_edges == 0 && cur_touched`, as today
     (`:896-899`);
  3. if `DecidedRow::create` is set, start the create, push it to `outstanding` and charge the slot (as
     `createAndRecord` does today);
  4. drain while `outstanding.size() >= create_window`.
- An answer finds its record by emission sequence number: `held[seq - first_held_seq]`.

- [ ] **Step 1: Write the characterization test** `CASThreeCursorMerge.HeldRowsKeepRunOrderAcrossEveryRowKind`.
  Move `kHeldRunRecords` to the header in the same step, so the test compiles on the unchanged fold.
  - One shard, interleaved in merge order:
    - row creates (confirmed and unconfirmed);
    - a `pending` row replaced by another incarnation (`HEAD` shows a canonical other token);
    - a carried row;
    - a row with an undecodable body;
    - an adopted orphan (nomination with a present body);
    - more than `kHeldRunRecords` edges behind the first create.
  - Fold it twice: with `immediateCreates`, window 1; and with creates answered at take, window 64, as at 1550-1590.
  - Assert, equal across the two folds:
    - the run bytes;
    - `rmr.still_retired` in run order;
    - every `rmr.replaced[i].row` indexes the replacing row, with its new token;
    - `confirmed` and `unconfirmed_creates` membership.
- [ ] **Step 2: Run it on the unchanged tree.**
  - Expected: PASS. It is a characterization test.
  - Mutation probe, not committed: in `settleBlob`, change the `ReplacedEntry` index to
    `rmr.still_retired.size()`. Rebuild and run: the test must FAIL. Restore with
    `git -C $PR1 checkout -- $CA/Gc/CasBlobInDegree.cpp`.
- [ ] **Step 3: Implement** the interfaces above.
- [ ] **Step 4: Run** `--gtest_filter='CASThreeCursorMerge.*:CASBlobInDegree*:CASGcIntents*'`. Expected: PASS.
- [ ] **Step 5: Gates.** Run G-rel, G-asan and G-fast (`N=3`). Expected: only the allowed failure.
- [ ] **Step 6: Commit.**
  - Files: `CasBlobInDegree.h`, `CasBlobInDegree.cpp` and the test.
  - Message: `Write GC fold rows into still_retired when their record is written`.

### Task 4: The fresh transition becomes a job

This task adds the fold capability, the Gc job, the take-time effects and the budget at send, and removes the
candidate hint machinery. The gate turns green here.

**Files:**
- Create: `$CA/Gc/CasRetiredEntry.h`. It holds `RetiredEntry` and `BlobHead`, moved verbatim from
  `CasBlobInDegree.h:34-62`, and `classifyBlobBody`. It includes what those types use:
  `Formats/CasBlobEnvelopeFormat.h` (`ObjectKind`), `Primitives/CasBlobDigest.h` (`BlobRef`), `Backend/CasEtag.h`
  (`PersistedEtag`) and `Backend/CasWriteResult.h` (`Meta`).
- Modify:
  - `$CA/Gc/CasIntentRules.h`: include `CasRetiredEntry.h` instead of `CasBlobInDegree.h`, which breaks the include
    cycle; add `decideFreshTransition`.
  - `$CA/Gc/CasIntentRules.cpp`, and `src/Disks/tests/gtest_cas_intent_rules.cpp`: each includes
    `CasBlobInDegree.h` directly if it uses anything that is still declared there.
  - `$CA/Gc/CasBlobInDegree.h`:
    - include `CasIntentRules.h`;
    - add `FreshTransitionAnswer` and `FoldJobs`;
    - remove `IntentCreates`;
    - in `ShardFoldOptions` (558-579), replace `head_blob` and `create_intent` with `jobs`, at the position of
      `head_blob`, so the designated initializers at `CasGc.cpp:4653-4667` and in the tests keep their order;
    - rewrite the contract at 581-607.
  - `$CA/Gc/CasBlobInDegree.cpp`: the fresh-transition branch in `closeBlob` (`settleBlob` returns a decided row and
    cannot report a started job) and the take handling.
  - `$CA/Gc/CasGcReadAhead.h`: drop `ReadFamily::CandidateHead`.
  - `$CA/Gc/CasGc.cpp`:
    - remove `head_candidates` and the hint helpers at 2558-2591;
    - remove `head_blob` (2634-2676);
    - `blobHeadOf` (2624-2632) calls `classifyBlobBody` and keeps only its side effects (`undecodableHead`). Peek,
      pending, spare and the fresh job all classify through `classifyBlobBody`; no second copy of the envelope
      arithmetic;
    - add the fresh job and its take closure;
    - in the read-ahead sets at 4469-4503:
      - drop the push into `head_candidates`;
      - build `last_verdict_is_remove` only when `keep_read_ahead_sets` holds, with the same rules (spec, section
        "Concurrency and memory", last bullet);
      - rewrite the comment at 4469-4476;
    - drop `head_hint_shard` from the shard loop at 4637-4639;
    - drop `discardLiveHeadHints` from `discardReservedReads` at 4577-4586;
    - change the metrics.
- Test:
  - `src/Disks/tests/gtest_cas_blob_indegree.cpp`: the 13 designated-initializer uses of `.head_blob` and
    `.create_intent` (lines 428, 624, 660, 702, 703, 730, 1286, 1437, 1515, 1556, 1616, 1697, 1725), plus new tests;
  - `src/Disks/tests/gtest_cas_gc_read_ahead.cpp`: 2796-2876, and 2956-2975;
  - `src/Disks/tests/gtest_cas_gc_intents.cpp`, the rebuild test included, since the request journal lives there;
  - `src/Disks/tests/gtest_cas_observability.cpp`: new tests only.
- Includers: every file that includes `CasBlobInDegree.h` or `CasIntentRules.h` recompiles. Build failures in
  files not listed above are fixed in this task, with an include only.

**Interfaces:**
- Consumes: `startJob` and `Gc::createIntentOnWorker` (Task 2); the held record and `DecidedRow` (Task 3).
- Produces:

```cpp
// CasIntentRules.h
/// The decision of a blob with no row that reached zero in a touched key; nullopt for an undecodable body.
std::optional<IntentDecision> decideFreshTransition(const BlobHead & head, IntentRuleInput input);

// CasRetiredEntry.h
/// The fold's view of a blob `HEAD`: absent, undecodable when shorter than the envelope, else the payload size.
BlobHead classifyBlobBody(std::optional<Meta> observed, uint64_t blob_header_len);

// CasBlobInDegree.h
struct FreshTransitionAnswer
{
    BlobHead head;
    std::optional<IntentDecision> decision;     /// unset when `head.undecodable`
    std::optional<IntentCreateResult> created;  /// set iff `decision->step == IntentStep::Create`
    uint64_t heads_issued = 0;                  /// blob `HEAD`s this job sent, counted on the worker
};
using FreshTransitionTake = std::function<FreshTransitionAnswer()>;

/// Two independent capabilities on one executor, sharing `window`.
struct FoldJobs
{
    std::function<FreshTransitionTake(const BlobRef &, const IntentRuleInput &)> start_fresh;
    std::function<IntentCreateAnswer(const BlobRef &, const CanonicalIdentity &)> start_create;
    size_t window = 1;
};
// ShardFoldOptions: `FoldJobs jobs = {};` replaces `head_blob` and `create_intent`.
```

- The held record gains `struct Unresolved { uint64_t job; std::optional<Layout::ParsedBlobIntentKey> nomination; };`.
  Only `WithRow` and `WithoutRow` are writable.
- A fresh transition has no row, no `cur_condemned` and `cur_edges == 0`, so its nomination already meets the
  adoption guard of Task 3. The record carries the nomination only in that case.
- **Fold, fresh transition with `start_fresh` set.** The steps follow the spec's sections "The job" and "Taking the
  answer":
  1. build the input without `head`, with `create_budget_admits = start_create && budget admits`;
  2. charge the create slot if it admits;
  3. emit `Unresolved`;
  4. call `start_fresh`;
  5. drain at `create_window`.
- **Without `start_fresh`:** no job. The rest of `closeBlob` (adoption, `Zero` marker) runs as today.
- **At take:** `noteUndecodable` or `noteTokenRejected`; a row from `decision` and `created` (`pending` if confirmed,
  else `candidate`); `adoptOrphan` only when there is no row and a nomination; resolve; write every writable record.
- **The Gc job** (`CasGc.cpp`) is a lambda that captures only values, the `Gc` object and the `Layout`. It holds no
  fold local, `ShardFoldOptions` or held record. Steps:
  1. `op.head(blob key, Retry::standard())`;
  2. `classifyBlobBody`, and `heads_issued = 1`;
  3. call `decideFreshTransition`;
  4. on `Create`, call `createIntentOnWorker`. That keeps the log line and the three outcome counters on the worker
     thread, as creates do today;
  5. return the raw `std::optional<Meta>` and the `FreshTransitionAnswer`.
- **The Gc take closure** runs on the round thread, in this order:
  1. take the job's answer first. It rethrows a failed job, so a failed job emits nothing;
  2. `IndegZero`;
  3. `GcRetireObserve` (raw token);
  4. if undecodable: `CorruptDecode` and `CASGCUndecodableBlobBody`;
  5. if the decision is `Create` or `Candidate`: `report.candidates`, `report.condemned`, `CASGCRetiredCondemned`,
     `BlobRetire`;
  6. then `candidate_head_reads_issued += answer.heads_issued` and `++candidate_head_takes`. Issued and takes come
     from different places, so their equality is a check, not a tautology.
- **`fold_reduce`:**
  - `candidate_head_reads_issued` and `candidate_head_takes` come from those counters;
  - `candidate_head_awaited`, `_unhinted`, `_discarded` and `_wait_us` are removed;
  - the `CandidateHead` term leaves `reduce_wait_us`.

- [ ] **Step 1: Write the Gc-level tests.** They build against the unchanged fold.
  - **Cap-1 trace, `CASGcIntents.WidthOneRequestTraceWithACreateCapOfOneSkipsTheSecondPut`.** Task 1's fixture with
    `makeSweepingPool({.create_budget = 1})`. The journal equals Task 1's golden without
    `{Write, currentIntentKey(b)}`. `row(b)` is `candidate`.
  - **Rotation, `CASGcIntents.CreateBudgetChargedAtSendRotatesOverRounds`.**
    - Two shards, a create cap, and widths 1 and 8.
    - Fresh transitions, some with no body, mixed with candidate rows from an earlier round. Run rounds until no
      candidate row is left.
    - **Property:** an admitted absent fresh transition spends its slot.
    - **Red on the old fold:** in a round whose admitted cohort includes absent fresh transitions, the intents
      created equal the cap minus those absent ones. The old fold creates up to the cap.
    - **Also pinned:**
      - creates per round never exceed the cap;
      - every present blob is created within `ceil((N + A) / B) + 1` rounds;
      - rows are equal across widths after every round;
      - the resume position wraps at least once.
  - **Failed commit, `CASGcIntents.AFailedCommitKeepsTheCreateResumePosition`.**
    - **Property:** a round whose final `gc/state` commit fails, after its fold sent creates, publishes no new resume
      position. The next round admits from the position published before it.
    - Arm the fault after `fold_reduce`, as `LeaderDiesAfterTheCreateThenAdoptionConfirms` does (2445-2459). A
      `gc/state` write earlier in the round is a lease write, not the commit.
    - Assert that the failed round's create landed, so the test cannot pass because nothing was sent.
    - It is characterization coverage, green on the old fold.
  - **Stale-run tests in `gtest_cas_gc_read_ahead.cpp`.** Migrate every assertion of 2796-2876.
    - `expectSameDecisionsAndTailReadAhead`:
      - drops the `_unhinted` and `_discarded` asserts (2820-2823);
      - asserts `one.stale_heads == 0` and `eight.stale_heads == 0`;
      - asserts `candidate_head_reads_issued == candidate_head_takes == fresh_total` at both widths.
    - `PassedCandidateHintsDoNotPinTheHeadWindow` becomes `AStaleRunBehindAFreshTakeIsNeverRead`. Line 2840 changes
      from `kWindowAtEight - 1` to 0.
    - `AStaleRunBeforeTheFirstFreshTakeIsNeverRead` keeps its name and loses line 2851 (`candidate_head_discarded`).
    - `TheCandidateAtTheMergeKeepsItsHintedSlot` becomes `EveryFreshCandidateIsReadOnceOnAWorker` and loses line 2863.
    - `PassedCandidateHintsAreDrainedAtEachShardEnd` becomes `NoCandidateHeadCrossesAShardEnd`. Line 2875 changes
      from `EXPECT_GT(…)` to `EXPECT_EQ(eight.stale_heads, 0u)`.
  - **Interleaved test (2956-2975).** Rename `PendingRowsAreHintedWhileUnmergedCandidatesFillTheirOwnWindow` to
    `PendingRowsAreReadAheadBesideFreshTransitionJobs`: candidates are no longer hinted.
    - Width 1: `pending_head_hinted_at_settle == 0` and `pending_head_reads_issued == pending_head_takes`.
    - Width 8: `pending_head_hinted_at_settle <= 1` and `pending_head_reads_issued >= pending_head_takes`.
    - No `candidate_head_discarded`.
  - **Trail, `CASObservability.FreshTransitionTrailIsTheSameAtWidthOneAndEight`.**
    - The `SharedEventLog` and `setEventSink` pattern.
    - Per blob: `IndegZero`, `GcRetireObserve`, then `BlobRetire` or `CorruptDecode`, adjacent.
    - One `IndegZero` per `candidate_head_takes`.
  - **Failed job, `CASObservability.AFailedFreshTransitionJobLeavesNoTrail`.**
    - A backend that throws on `head` of one fresh key. Separately, one that throws on `write` of that key's intent.
    - The round fails, and no event names that blob.
  - **Rebuild, `CASGcRebuild.RebuildSendsNoCandidateHeadAndNoIntentWrite`**, in `gtest_cas_gc_intents.cpp` next to
    the request journal. On a pool with a fresh transition, the journal during the rebuild holds no `Head` on
    `/blobs/` and no `Write` on `/blob-intents/`.
- [ ] **Step 2: Run them on the unchanged fold.**
  - Run G-rel (`N=4`) with the filter
    `CASGcIntents*:CASGCReadAhead.*:CASObservability*:CASGCRebuild*:CASGcRebuild*`, logged to
    `build/test_t4_red.log`.
  - Expected red:
    - the cap-1 trace: `b`'s `PUT` is sent;
    - the failed-job trail: the old code emits `IndegZero`;
    - `AStaleRunBehindAFreshTakeIsNeverRead`: 31 stale `HEAD`s;
    - `NoCandidateHeadCrossesAShardEnd`;
    - the rotation test, on its charged-at-send assertion;
    - the gate.
  - Expected green:
    - the rebuild test;
    - `EveryFreshCandidateIsReadOnceOnAWorker` and `AStaleRunBeforeTheFirstFreshTakeIsNeverRead`, which have no
      stale blob behind a take;
    - `AFailedCommitKeepsTheCreateResumePosition`, whose two blobs are present.
  - Record any difference from this list in the commit message.
- [ ] **Step 3: Write the fold tests** in `gtest_cas_blob_indegree.cpp`. They need `FoldJobs` and do not compile
  yet.
  - **Test helpers:** `headOnlyJobs`, `createOnlyJobs` and `bothJobs` build a `FoldJobs` whose `start_fresh` calls
    `decideFreshTransition`. Port the 13 existing `.head_blob` / `.create_intent` uses to them.
  - **`CASThreeCursorMerge.FreshTransitionJobsAreAnsweredInSendOrder`.**
    - **Fixture:** Task 3's fixture plus fresh transitions of every outcome in the spec's "Outcomes" table. It
      includes a nominated fresh blob with an absent body and one with a present body.
    - **Double:** a `FoldJobs` double whose answers complete in reverse start order; the fold still takes them in
      send order.
    - **Property:** every record is written from its own answer, whatever the completion order. Compare against
      `bothJobs` at window 1:
      - equal run bytes and `still_retired`;
      - `ReplacedEntry::row` points at the replacing row;
      - `rejected_tokens` and `undecodable_bodies` have equal counts, and each retained example names one of the
        fixture's rejected or undecodable keys. Each is a `CountWithExample`, which keeps a count and one example,
        and the example may differ by width.
    - **Adoption property:** one adoption `peek_head` per key whose record resolves without a row and carries a
      nomination, Task 3's orphan included. None for a nominated fresh transition that gets its own row.
    - **Positive control:** completion order differs from start order.
  - **`CASThreeCursorMerge.HeldRecordsStayWithinTheBoundBehindAnUnansweredJob`.**
    - **Property:**
      - `held` is never above `kHeldRunRecords + 1`, and is at most `kHeldRunRecords` after each overflow drain;
      - an overflow drain happens only once `held` exceeds `kHeldRunRecords`, not earlier.
    - **Fixture:** more than `kHeldRunRecords` records behind one unanswered job, with a window too large to drain
      first.
    - Mutation probes: Step 8.
  - **`CASThreeCursorMerge.FoldCapabilitiesAreIndependent`.** The four rows of the spec's "Capabilities" table:
    - with `start_fresh` only, the decision is `Candidate` and `start_create` is never called;
    - with `start_create` only, no fresh job starts, and the blob gets its `Zero` marker or an adoption;
    - with neither, the blob gets a `Zero` marker.
  - **`CASThreeCursorMerge.CreateSlotIsChargedWhenAFreshTransitionIsSent`.**
    - Cap 1. Fresh absent, then fresh present.
    - The second `start_fresh` input has `create_budget_admits == false`.
    - Its row is `candidate(t)` and no create is started.
    - The same rows at window 1 and window 8.
  - **`CASThreeCursorMerge.ASuppressedRoundStillCreatesForAFreshTransition`.** With `suppress_destructive`, a present
    fresh blob gives a `Create` and a `pending` row on confirm.
- [ ] **Step 4: Implement** the interfaces above.
- [ ] **Step 5: Run** `--gtest_filter='CASGCReadAhead.*:CASThreeCursorMerge.*:CASGcIntents*:CASObservability*:CASGCRebuild*:CASGcRebuild*'`.
  - Expected: PASS, the gate test included. At width 8 the gate gives `stale_heads == 0` and
    `candidate_head_reads_issued == 16`.
- [ ] **Step 6: Gates.** Run G-rel, G-asan and G-fast (`N=4`). Expected: all green. The allowed failure is gone.
- [ ] **Step 7: Commit.**
  - Files: every file above, including the new header.
  - Message: `Send the candidate HEAD in the intent-create job`.
  - The body lists the red and green results of Step 2.
- [ ] **Step 8: Mutation probes, not committed**, on the Step 7 commit.
  - In `emit`, change the bound check from `>` to `>=`; separately, add 1 to the bound.
    `HeldRecordsStayWithinTheBoundBehindAnUnansweredJob` must FAIL on each.
  - Restore each probe with `git -C $PR1 checkout -- $CA/Gc/CasBlobInDegree.cpp`, which returns the file to the
    Step 7 commit, and rebuild.

### Task 5: `fold_reduce` key surface and width identity

**Files:**
- Modify: `$CA/Gc/CasGc.cpp:4752-4769`. Remove `pending_head_awaited`, `pending_head_discarded` and
  `pending_head_wait_us`.
- Test:
  - `src/Disks/tests/gtest_cas_gc_read_ahead.cpp`: `FoldIsIdenticalAtConcurrencyOneAndEight` (1000) and
    `ReduceCondemnsTheSameBlobsWithTheSameHeadsAtConcurrencyOneAndEight` (1050);
  - `src/Disks/tests/gtest_cas_gc_intents.cpp`: 3415-3450.

**Interfaces:** consumes the keys of Tasks 2 and 4. Produces the final key set:
- `candidate_head_reads_issued`, `candidate_head_takes`;
- `pending_head_reads_issued`, `pending_head_takes`, `pending_head_hinted_at_settle`;
- `reduce_wait_us`, `read_ahead_blobs`.

- [ ] **Step 1: Write the failing tests.**
  - **`CASGCReadAhead.ReduceKeysAreTheKeptSet`.** At widths 1 and 8, every round's `fold_reduce` metrics:
    - contain each of the seven kept keys;
    - contain none of the ten removed keys (spec, section "Metrics", "Removed").

    Red now: the `pending_head_*` removals are still emitted.
  - **The two width-identity tests.**
    - `withoutTimes` keeps every intake exclusion.
    - For reduce, it also drops `pending_head_reads_issued`, `pending_head_hinted_at_settle`, `read_ahead_blobs` and
      `reduce_wait_us`.
    - The remaining reduce keys must be equal across widths.
    - `pending_head_takes > 0` in at least one round.
    - Per round at width 1: `pending_head_reads_issued == pending_head_takes`, `pending_head_hinted_at_settle == 0`,
      `read_ahead_blobs == 0`.
    - Per round at width 8: `pending_head_reads_issued >= pending_head_takes` and
      `pending_head_hinted_at_settle <= pending_head_takes`.
  - **`read_ahead_blobs`.** `ReadAheadBlobSetsAreKeptOnlyForPendingParentRows` and its neighbour (3431, 3446)
    also run at concurrency 1.
    - **Property:** at width 1, `read_ahead_blobs == 0` and nothing is read ahead.
    - The inherited `CASGCReadAheadHit` assertion (3447) becomes width-dependent: the existing lower bound above
      width 1, and zero hits at width 1, where hints are off (`CasGcReadAhead.cpp:69`).
  - **`CASGCReadAhead.ReduceWaitCountsEveryExecutorTake`.**
    - Fixture: rounds with fresh transitions, pending rows settled with a body `HEAD`, and spared rows with a spare
      `HEAD`. Task 2's `RequestClockBackend` adds one tick per blob `HEAD` and intent `PUT`.
    - **Property, per round:**
      - at width 1, `reduce_wait_us × 1000` equals the ticks of the executor's requests: fresh-job `HEAD`s and
        `PUT`s, row-create `PUT`s, pending-row and spare-row `HEAD`s. Inline `peek_head` and adoption `HEAD`s run
        outside the executor and are excluded, so the fixture counts them apart or has none;
      - at width 8, `reduce_wait_us × 1000` is at most that tick total.
    - **Positive control:** `pending_head_takes` and the backend's count of spare `HEAD`s are both above 0.
    - It passes on arrival, since Task 2 built the sum. Mutation probes, not committed: drop the `PendingHead` term,
      then separately the `SpareHead` term, from `reduce_wait_us`. The test must FAIL on each.
- [ ] **Step 2: Run them.** Expected: `ReduceKeysAreTheKeptSet` fails; the others pass.
- [ ] **Step 3: Implement.** Remove the three emissions.
- [ ] **Step 4: Run** `CASGCReadAhead.*:CASGcIntents*`. Expected: PASS.
- [ ] **Step 5: Gates.** Run G-rel, G-asan and G-fast (`N=5`). Expected: green.
- [ ] **Step 6: Commit.** Message: `Keep only the fold_reduce keys the A/B reads`.

### Task 6: Failure paths of jobs

These are new coverage tests for the job path. Each one gets a mutation probe, because each passes on arrival.

**Files:**
- Test:
  - `src/Disks/tests/gtest_cas_gc_intents.cpp`: extend 1189-1229 (`ThrowingRoundDrainsItsCreatesBeforeReturning`,
    `expectThrowingRoundToDrain`) and 2437-2492;
  - `src/Disks/tests/gtest_cas_gc_read_ahead.cpp`: next to 420-453.

- [ ] **Step 1: Write the tests.** Each one asserts:
  - (a) the round throws;
  - (b) no run of the failing shard;
  - (c) `committedRound` unchanged;
  - (d) a blocked worker finishes before `Gc::fold` returns;
  - (e) the next round, with the fault removed, gives the rows of a clean run.

  The tests:
  - **`CASGcIntents.ThrowingRoundDrainsItsFreshTransitionJobsBeforeReturning`.** Width 8.
    - `commitThenDrop({f, z})`, with `f` before `z` in run order (`inRunOrder`) and in one shard.
    - Then overwrite one byte inside `z`'s record of the committed run of that shard (`blobTargetRunKey` of the
      generation and attempt in `gc/state`). The merge reaches `f` first, so `f`'s job starts. The round throws
      `CORRUPTED_DATA` later, when `z`'s record fails to decode or the run's checksum is verified at its end
      (`CasBlobInDegree.cpp:114`).
    - `f`'s `HEAD` is blocked on the `ManualBarrier`. Positive control: it arrived before the round threw.
  - **`CASGcIntents.APoolRefusalOfAFreshTransitionJobFailsTheRound`.**
    - Width 2. The `on_blob_head` hook enables `CannotAllocateThreadFaultInjector` (probability 1) at the first
      fresh `HEAD`.
    - The fixture has no pending rows, and intake has finished. So the next submission is a job.
    - Assert that the round's exception is the injector's. Jobs already running may finish, so the test asserts
      nothing about later keys.
  - **`CASGcIntents.AnInlineFreshTransitionJobThatThrowsFailsTheRound`.** Width 1, `HEAD` throws.
  - **`CASGcIntents.APoolFreshTransitionJobThatThrowsFailsTheRound`.** Width 8, `PUT` throws. Jobs already
    running may finish, so the test asserts nothing about later keys.
  - **`CASGCReadAhead.AJobStartedAfterAFailureSendsNothing`** (executor level, next to 386-416). It follows
    `CreateStartedAfterAFailureAnswersWithThatFailure` with ordered workers, with `startJob<int>`. The
    first job throws; a job started after its answer is taken runs no request body and rethrows the first
    exception.
  - **`CASGcIntents.AReplacementCreateInAFailedRoundIsDecidedAgain`.**
    - A `pending` row whose `HEAD` shows another incarnation. Its replacement create succeeds, then a later blob's
      job throws.
    - The next round sees the old row and decides it again. It confirms the existing intent, as at 2437-2468.
- [ ] **Step 2: Run them.** Expected: PASS.
- [ ] **Step 3: Mutation probes, not committed.**
  - Probe 1: in `~GcReadAhead`, skip the wait for jobs. `ThrowingRoundDrainsItsFreshTransitionJobsBeforeReturning`
    must FAIL on (d), or ASan must report a use after scope.
  - Probe 2: in the pooled take closure, swallow the job's exception.
    `APoolFreshTransitionJobThatThrowsFailsTheRound` must FAIL.
  - Probe 3: in `startJob`'s inline branch, catch and drop the request's exception.
    `AnInlineFreshTransitionJobThatThrowsFailsTheRound` must FAIL.
  - Probe 4: in `startJob`'s pool submission, catch the scheduling exception and run the request inline.
    `APoolRefusalOfAFreshTransitionJobFailsTheRound` must FAIL: the round's exception is not the injector's.
  - Probe 5: in the job body, drop the `failure->failed` guard. `AJobStartedAfterAFailureSendsNothing` must FAIL.
  - Probe 6: in `settleBlob`, skip the decision of a `pending` row whose `HEAD` shows another incarnation, and
    carry the row unchanged. `AReplacementCreateInAFailedRoundIsDecidedAgain` must FAIL.
  - Restore each file with `git -C $PR1 checkout -- <file>` and rebuild.
- [ ] **Step 4: Gates.** Run G-rel, G-asan and G-fast (`N=6`). Expected: green.
- [ ] **Step 5: Commit.** Message: `Test failure paths of GC fresh-transition jobs`.

### Task 7: Docs

**Files:**
- Modify: `$PR1/docs/en/operations/system-tables/cas_gc_log.md:95`.
- Modify: `$PR1/docs/en/antalya/cas/architecture/garbage-collection.md`, lines 443-450, 477-485 and 512-516.
- Modify: `$PR1/docs/en/antalya/cas/configuration.md`, lines 109 and 282.

- [ ] **Step 1: `cas_gc_log.md:95`.**
  - The `fold_reduce` keys are the seven of Task 5. Each gets its meaning and its width-1 value from the spec's
    metrics table (review comment B).
  - Removed keys are not mentioned.
- [ ] **Step 2: `garbage-collection.md`.**
  - Candidate `HEAD`s are no longer read ahead. They run in the create job, answers are taken in send order, and at
    most `cas_gc_io_concurrency` jobs are outstanding.
  - At 477-479, replace "read ahead when `cas_gc_io_concurrency` is above 1".
  - At 512-516, drop `head_discard_wait_us`.
- [ ] **Step 3: `configuration.md:282`.**
  - The create slot of a blob that lost its last reference is charged when its `HEAD` is sent with a create
    admitted. It stays charged when the `HEAD` shows no body to condemn.
  - The bound becomes `ceil((N + A) / B) + 1`, with its conditions: a fixed cohort, a stable leader, and committing
    rounds that are not suppressed. This follows the spec's "Budget" section.
- [ ] **Step 4: `configuration.md:109`.** Replace "zero-candidate HEADs" with "the `HEAD` and intent create of a
  blob that lost its last reference".
- [ ] **Step 5: Commit.** Message: `Document fold_reduce keys and the candidate HEAD job`.
  No gates: the commit touches docs only.

### Task 7b: Key names, if the observability branch merged first (owner decision 4)

This task runs here, and again in Task 19 Step 4 before handover.

- [ ] **Step 1: Check the merge order.**
  - `git -C $PR1 fetch altinity antalya-26.8`, then
    `git -C $PR1 merge-base --is-ancestor eec0e755fb71 altinity/antalya-26.8`.
  - The Altinity remote is named `altinity` in `$PR1`; check with `git -C $PR1 remote -v`.
  - Exit 1 (not merged; true on 2026-12-08): this branch keeps its names, and the observability branch adopts them
    when it merges second. Nothing more in this task.
- [ ] **Step 2: Get the mapping (exit 0 only).**
  - Ask the lead for the mapping from this branch's keys to `candidate_head_reads_ahead`, `_reads_ahead_used`,
    `_reads_inline` and `_wait_microseconds`. The two sets do not map one to one, so the executor does not guess.
- [ ] **Step 3: Adopt the names (exit 0 only).**
  - Write the mapping to `$W/key-mapping.md`: old name, new name, and meaning.
  - Rename the keys in `$CA/Gc/CasGc.cpp`, in every test that reads them (`grep -rn` the old names under
    `src/Disks/tests`), and in `docs/en/operations/system-tables/cas_gc_log.md`.
  - Add one row per renamed key to `docs/superpowers/specs/2026-12-03-cas-observability-remap.tsv` in the master
    worktree (branch `cas-gc-rebuild`), in that file's column format.
  - Run G-rel, G-asan and G-fast (`N=7`). Expected: green.
  - Commit the `$PR1` files with message `Adopt the observability names for fold_reduce keys`. The lead commits the
    TSV change in master.
  - The reader does not exist yet. Task 12 reads `$W/key-mapping.md` if it exists, and accepts both names, because
    control A keeps the old ones.

### Task 8: PR text (draft only)

**Files:**
- Create: `$W/pr/body.md` and `$W/pr/replies.md`.

- [ ] **Step 1: `body.md`.**
  - Start from `gh pr view 3000 --repo Altinity/ClickHouse --json title,body`.
  - Follow `.github/PULL_REQUEST_TEMPLATE.md`. Changes:
    - (D) name `clickhouse-disks cas-migrate-pool` in the default change: `Tools/CasMigratePool.cpp:152` falls back
      to the setting, so its default also becomes 48;
    - replace "**Candidate `HEAD` slots are freed.**" with the job design;
    - the Metrics bullet lists the seven keys;
    - "Up to three windows…" becomes "two hint windows plus `create_window` jobs";
    - drop "A dropped hint is not cancelled…";
    - add the budget behavior change;
    - fill the changelog entry with (D).
  - Leave the benchmark section as `TBD by Task 18`.
- [ ] **Step 2: `replies.md`.** One reply per review comment A-D. Each names the commit that answers it.
- [ ] **Step 3: Check.** Run `grep -n "CAS-\|BACKLOG\|spec\|plan" $W/pr/*.md`. Expected: only the public PR and
  issue links.

## Part 2: Benchmark

### Task 9: Pinned harness

The master `gc-bench`, `gc-ab` and soak readers use the new `cas_gc_log` schema and cannot read the PR 3000 era
binaries. `fe7bf430e8bb` is the last commit with the old schema.

The tooling of Tasks 10-12 stays in this pinned tmp copy for this measurement. Its port to master
`utils/ca-soak/gc-bench` belongs to the merge of `work/antalya-26.8/cas-observability`, which has to move the harness
to the new schema anyway. The port covers `--mutation`, `--netem`, `netem.sh`, `heads.py`, `pooldump.sh` and the
GC-window `HEAD` count. Task 18 Step 5 names it in `$W/RESULTS.md` as that merge's work item.

**Files:**
- Create: `$W/harness/` (extracted) and `$W/tools/launch.sh`.

- [ ] **Step 1: Extract.**
  - `mkdir -p $W/harness && git -C /home/mfilimonov/workspace/ClickHouse/master archive fe7bf430e8bb utils/ca-soak | tar -x -C $W/harness`.
  - Then symlink `master/utils/ca-soak/configs/aws.env` and `gcs.env` into `$H/configs/`.
  - Check with `test -s` only: never read them.
- [ ] **Step 2: Soak launcher.**
  - Copy `master/tmp/gc-bastille/tools/launch.sh` to `$W/tools/launch.sh`.
  - Set `W=$W` and `S=$H`.
  - Replace its S3 `sed` with the pinned `standup.sh` form that reads `GCB_S3_BUCKET` and `GCB_S3_REGION`, so no
    bucket name is in the file.
  - Point `collect.sh` at `$H/gc-bench/collect.sh`.
- [ ] **Step 2b: One profiler period.**
  - Manual rounds and their workers sample at the query profiler period. `$H/configs/profiling.xml:20-21`, mounted
    in `users.d`, sets it to 10 ms. Scheduled rounds sample at the global period: `prof/global_profiler.xml` sets
    100 ms. A worker that joins the query takes the query period (`ThreadStatusExt.cpp:733-740` at
    `20c90ab6db33`).
  - Local stands: set `query_profiler_real_time_period_ns` and `query_profiler_cpu_time_period_ns` in
    `$H/configs/profiling.xml` to 100000000, the global value.
  - Cloud stands: `docker-compose-awss3.yml` and `docker-compose-gcs.yml` mount no `users.d` file. Create
    `$H/gc-bench/prof/profiler_period_users.xml`, a `<profiles><default>` block with the same two periods and nothing
    else. It is not a copy of `profiling.xml`, whose `s3_max_connections` of 192 is a RustFS cap. In
    `drainseries.sh`, for stores `s3` and `gcs`, the generated `extra.compose.yml` mounts it at
    `/etc/clickhouse-server/users.d/zz_profiler_period.xml` on both servers.
  - The periods come from server config only, never from per-query settings.
  - The first cloud drain (Task 14, S3 run 1) is the cloud check: `pooldump.sh` refuses a period mismatch.
- [ ] **Step 3: Smoke.**
  - `export GCB_WORK=$W`, then
    `$H/gc-bench/drainseries.sh s0 rustfs 27000 2000 A=$W/bin/A/clickhouse:conc48+global_profiler`.
  - Expected:
    - `$W/runs/s0-rustfs-A/drain.json` has `condemned > 0` and `timed_out: false`;
    - `cas_gc_log_27011.jsonl` holds `Phase` rows with `fold_reduce`;
    - `$W/profiles/s0-rustfs-A.*` exist;
    - `docker ps` shows no `gcb-s0-rustfs-A` container.

### Task 10: `drainbench.py`: GC-window `HEAD` count and mutation mode

**Files:**
- Modify: `$H/gc-bench/drainbench.py`.
- Create: `$H/gc-bench/README.rework.md`, one section per new flag.

**Interfaces:**
- **Measured windows.** A window is GC-only: no insert, drop, `TRUNCATE`, mutation or cleanup wait inside it.
  - Unique mode: one window, from right before `SYSTEM CAS GC START` to the done check.
  - Mixed mode: one window per measured manual round, around each `SYSTEM CAS GC RUN` call only. The partition drops
    and waits between rounds (`drainbench.py:157-174` at `fe7bf430e8bb`) stay outside.
  - Mutation mode: one window per measured round (below).
- `drain.json` gains three fields:
  - `windows`: a list of `[start, end]` pairs in server time (`SELECT now64(6)` on the leader port, read before and
    after);
  - `head_objects_gc_window`: the sum over windows and over both servers of the `system.events` `DiskS3HeadObject`
    delta;
  - `head_objects_by_port`.
- Every figure a reader takes from the logs is restricted to `Phase` rows whose end time lies in a window: phase
  metrics, `fold_reduce` time and profiler samples. Setup rounds therefore never count.
- New flag `--mutation`, with `--parts N` (default 200) and `--columns C` (default 100):
  - Table: C `String` columns, `p UInt32` with `PARTITION BY p` (the pinned table's `p UInt8` holds only 256
    partitions), one part per partition, `min_bytes_for_wide_part = 0` and
    `old_parts_lifetime = 3600`.
  - Every column's values are distinct across columns, so column blobs do not deduplicate.
  - No `STOP MERGES`. With one part per partition, nothing merges.
  - Sequence:
    1. insert N parts;
    2. manual rounds until a round condemns 0;
    3. `ALTER TABLE drain UPDATE c0 = concat(c0, 'x') WHERE 1 SETTINGS mutations_sync = 2`;
    4. one manual round, which folds the new parts;
    5. `MODIFY SETTING old_parts_lifetime = 1`, then `wait_outdated_gone`;
    6. measured manual rounds, each in its own window, until a round condemns 0.
  - `drain.json` gets `mode: "mutation"`, plus `condemned`, `bodies_deleted` and `round_seconds` for the measured
    rounds only.

- [ ] **Step 1: Test the window.**
  - Rerun Task 9's smoke into `s1` (`drainseries.sh s1 rustfs 27000 2000 A=…`).
  - Expected: `head_objects_gc_window >= condemned`. Each condemned blob is read at least once.
- [ ] **Step 2: Test the mutation mode.**
  - `DRAIN_ARGS="--mutation --parts 20" drainseries.sh s2 rustfs 27000 0 A=$W/bin/A/clickhouse:conc48+global_profiler`.
  - Expected, on the measured round of `heads.py` (Task 12) or a direct `jq` over `cas_gc_log_*.jsonl`:
    - `SELECT count(DISTINCT partition), count() FROM system.parts WHERE table = 'drain' AND active` gives 20 and
      20 before the mutation;
    - `candidate_head_takes <= 6 × 20`;
    - `candidate_head_reads_issued >= 10 × candidate_head_takes`. This shows control A's waste on a low take ratio.
- [ ] **Step 3: Record** the commands and the two results in `README.rework.md`.

### Task 11: `tc netem` mixture on RustFS

**Files:**
- Create: `$H/gc-bench/netem.sh`.
- Modify: `$H/gc-bench/drainbench.py`. Add `--netem`: `netem.sh NAME on` right after the window opens, and
  `netem.sh NAME off` before it closes.

**Interfaces:**
- `netem.sh NAME on|off|show` runs
  `docker run --rm --net container:gcb-NAME-rustfs1-1 --cap-add NET_ADMIN --entrypoint sh ${GCB_NETEM_IMAGE:-series-measure-fault-tools:local} -c '<tc commands>'`.
- `on` sets up:
  - a `prio` root with 3 bands, and every `priomap` entry set to band 1;
  - band 1 (`1:2`): `netem delay 20ms limit 100000`;
  - band 2 (`1:3`): `netem delay 200ms limit 100000`;
  - filter: `basic match 'meta(random mask 0xffffffff lt 429496730)' flowid 1:3`, which sends 10 % of packets to
    band 2.
- `off` deletes the root qdisc.

- [ ] **Step 1: Test.**
  - Stand up a RustFS stand (`standup.sh n0 rustfs $W/bin/A/clickhouse 27100`), then `netem.sh n0 on`.
  - From the `ch1` container's network namespace, ping `rustfs1` 1000 times at 10 ms into `$W/runs/n0/ping.txt`.
  - Expected:
    - the fraction of RTT ≥ 200 ms is in [7 %, 13 %];
    - every RTT is ≥ 20 ms;
    - after `off`, the RTTs of 100 pings are under 5 ms.
  - If the filter fails to attach (no `em_meta` or `cls_basic` in the kernel), stop and ask the owner to load the
    module. Do not substitute another delay shape.
  - Remove the stand with `finish.sh n0 27100`.
- [ ] **Step 2: Record** the ping summary in `README.rework.md`.

### Task 12: Readers: per-run figures and pool occupancy

**Files:**
- Create: `$H/gc-bench/heads.py` and `$H/gc-bench/pooldump.sh`.
- Create: `$H/gc-bench/tests/test_heads.py`.
- Modify: `$H/gc-bench/finish.sh`. Call `pooldump.sh NAME PORT` for both ports before the stand is removed.

**Interfaces:**
- `pooldump.sh NAME PORT` writes `$GCB_WORK/profiles/NAME.pool_PORT.tsv`, with one row per (`round`, `thread_id`).
  It skips a run dir without `drain.json`: such a run has no measured windows, so no occupancy.
  - **Phases:** `fold_reduce` `Phase` rows that end inside a `drain.json` window. Each phase spans from its end time
    minus its duration to its end time, as in `tracedump.sh`.
  - **Samples:** `Real` samples of any thread name inside those phases. GC workers run under
    `ThreadGroupSwitcher(…, ThreadName::UNKNOWN)` (`CasGcReadAhead.cpp:27-33` at `20c90ab6db33`), so a name filter
    loses them.
  - **Columns**, over the demangled full trace:
    - `samples`;
    - `worker_busy`: samples with a `DB::Cas::` frame and no `DB::Cas::Gc::runRegularRound` frame, so that the
      round thread is excluded;
    - `round_thread`: samples with a `DB::Cas::Gc::runRegularRound` frame;
    - `period_ns`: the profiler period read back from the stand. `pooldump.sh` exits non-zero unless
      `global_profiler_real_time_period_ns` (`system.server_settings`) and `query_profiler_real_time_period_ns`
      (`system.settings`) are equal.
  - Occupancy is taken only from drain-bench runs, whose windows have no foreground CAS work.
- `pooldump.sh` also writes `$GCB_WORK/profiles/NAME.poolstacks_PORT.tsv`, before the stand is removed. It uses the
  same phases, samples and full traces, and has one row per (class, stack) with its count. Class is `worker_busy`,
  `round_thread`, or `other` for the remaining samples of thread ids that ever had a `worker_busy` sample. The
  stack is the symbolized frames joined by ` < `.
- `heads.py` accepts each key under its name in this branch and, when `$W/key-mapping.md` exists (Task 7b), under
  its mapped name.
- `heads.py RUN_DIR... [--table]` reads, per run:
  - **Keys:** the leader's `fold_reduce` `Phase` rows from `cas_gc_log_*.jsonl` (drain runs) or
    `runs/LABEL/raw/gc_log_*.tsv` (gc-ab runs, `phase_metrics` as `'k':v`, the `PE_RE` of `gc-ab/extract.py`).
  - **Figures:**
    - `issued` and `takes`, summed over the measured rounds, and `ratio = issued / takes`;
    - `fold_reduce_s`;
    - `reduce_wait_s` (treatment only);
    - `heads_per_condemned = head_objects_gc_window / condemned`;
    - `blobs_per_s = bodies_deleted / round_seconds`, both from `drain.json`. This is computed here, not read from
      the `blobs_per_s` field. In unique mode that field divides by the elapsed drain time
      (`drainbench.py:226-230`), while `REPORT.md` divides by round time: `d1-s3-win48` gives 11340 / 114.2 = 99, not
      85.3;
    - `occupancy = Σ worker_busy × period_s / fold_reduce_s`, with `period_s` from the `period_ns` column.
  - `--table` prints a markdown table, one row per run.
  - A key absent from every round is printed as `n/a`, never 0. Control B has no candidate keys.

- [ ] **Step 1: Write the tests.** `tests/test_heads.py`, with pytest, over fixture copies:
  - `master/tmp/gc-bastille/runs/d1-s3-win48` (drain, old schema);
  - one gc-ab run dir with `raw/gc_log_*.tsv`, from `master/tmp/gc-cuts-stand/runs/` (September);
  - a hand-made `pool_PORT.tsv`.

  Assert:
  - `issued` and `takes` equal sums computed by hand with `jq` and `grep` for one round;
  - `n/a` for a missing key;
  - occupancy for the hand-made file;
  - `blobs_per_s` of `d1-s3-win48` is 99.3, not 85.3.
- [ ] **Step 2: Run** `python3 -I -m pytest $H/gc-bench/tests -q`. Expected: fail first (no module), then pass.
- [ ] **Step 3: Validate occupancy on a live run.**
  - Rerun the smoke (`s3` series, BLOBS 20000) with the new `finish.sh`.
  - Expected:
    - in `fold_reduce`, `0 < occupancy <= 48`;
    - the distinct thread ids with `worker_busy > 0` number at most 48;
    - exactly one thread id per round has `round_thread > 0`;
    - by reading `NAME.poolstacks_PORT.tsv`, these three hold:
      - the five most frequent `worker_busy` stacks bottom out in a pool worker;
      - the five most frequent samples of those thread ids without a `DB::Cas::` frame are idle pool waits;
      - no `worker_busy` stack has a `Gc::runRegularRound` frame.
  - Both periods read back as 100000000. The median gap between consecutive `Real` samples of one `worker_busy`
    thread is 100 ms ± 10 %, in scheduled and in manual rounds.
  - Repeat with a mixed-mode smoke (`DRAIN_ARGS=--mixed`), whose rounds are manual `SYSTEM CAS GC RUN` queries. The
    same checks must hold.

### Task 13: Arm binaries and pilot

- [ ] **Step 1: Treatment binary.**
  - After Task 6 is reviewed, build `clickhouse` in `$PR1/build` (G-rel build command, target `clickhouse`,
    `N=13`).
  - Copy it to `$W/bin/T/clickhouse`.
  - Add a line to `LEDGER.md` with the branch head SHA and the `sha256sum`.
- [ ] **Step 2: Pilot.**
  - Run `drainseries.sh p1 rustfs 27000 2000 T=…:conc48+global_profiler A=…:conc48+global_profiler`.
  - Expected:
    - `heads.py --table` gives ratio 1.00 for T;
    - both runs give `timed_out: false`.

### Task 14: W1, low take ratio (S3 cloud, RustFS local)

**Commands.**
- Environment:
  - `export GCB_WORK=$W` and `export GCB_S3_BUCKET GCB_S3_REGION`, set as in Global Constraints;
  - `C=conc48+global_profiler`;
  - `LT=T=$W/bin/T/clickhouse:$C`, `LA=A=$W/bin/A/clickhouse:$C` and `LB=B=$W/bin/B/clickhouse:$C`.
- S3:
  - run 1: `DRAIN_ARGS="--mutation --parts 200" $H/gc-bench/drainseries.sh w1r1 s3 25000 0 $LT $LA $LB`;
  - run 2: the same with series `w1r2` and labels `$LA $LT`;
  - run 3, only under the Global Constraints rule: series `w1r3`, labels `$LT $LA`.
- RustFS: the same with store `rustfs`, base 27000 and `--parts 1000`. No other local stand may be up.
- The `BLOBS` argument is 0: mutation mode sizes the backlog by `--parts`.

**Runs:** 5 per store, 7 if both third runs are needed. That is 10 to 14 in total; half run on S3 (cloud).

**Figures**, from `heads.py --table $W/runs/w1r*`:
- candidate `HEAD`s per take, for T and A;
- `heads_per_condemned`, `fold_reduce_s` and `occupancy`, for all arms.

**Accept, verbatim:** "W1: candidate `HEAD`s / takes = 1.00; `DiskS3HeadObject` per condemned blob below control A;
`fold_reduce` ≤ control A."

**How it is read:**
- the ratio is 1.00 in every T run;
- the other two figures compare the cell figures (Global Constraints, "Runs per cell").

- [ ] Run the S3 series, then the RustFS series. Save `heads.py --table` output to `$W/results/w1.md`.

### Task 15: W2, gate and health (S11 local, `main` on S3 cloud)

**Commands.**
- S11 ci with 300 s rounds, on the default local compose (RustFS strict). Arm X runs in the order of "Runs per
  cell", without B:
  `cd $W && GC_AB_OUT=$W $H/gc-ab/longround/seq2.sh w2s11-X-r<n> $W/bin/X/clickhouse 0 ci`.
- Soak `main` on S3, same order:
  `$W/tools/launch.sh w2main-X-r<n> s3 $W/bin/X/clickhouse 25200 30m`. Wait for `$W/runs/w2main-X-r<n>/run.done`.
  The launcher keeps the stand (`--keep-stand`), so finish each run before the next one starts:
  `GCB_WORK=$W $H/gc-bench/finish.sh w2main-X-r<n> 25200`. This writes `cas_gc_log_25211.jsonl` and
  `cas_gc_log_25221.jsonl` into the run dir, stops the collector, and removes the stand with its volumes.
- `pooldump.sh` skips these run dirs (Task 12). `heads.py` uses every `fold_reduce` row of such a run: a soak
  has no setup rounds to exclude.
- W2 stands run with defaults (Global Constraints, Bench). The S11 wrapper mounts only `gc-long-interval.xml`.
- Control B is not run: the accept rule names only treatment and control A, and B has no candidate keys.

**Runs:** 4 per workload, 6 with third runs: 8 to 12 in total. Half run on S3 (cloud).

**Figures:**
- **The gate ratio, gated.** It comes from `heads.py` over the `fold_reduce` rows of `$W/runs/w2s11-*` (the gc-ab raw
  `gc_log` files) only.
- **The `main` soak ratio.** Recorded, not gated.
- **Drain to zero, gated.** It comes from each `w2main-*/run.log`, which needs both lines:
  - `drain: GC drained the pool: blobs=0 intents=0`;
  - `objects left after drain (offline fsck): blobs=0 intents=0`.
- **S11 end checkpoint, recorded, not gated.** `RUN_RC` and the `S11 DONE` line of `$W/longround/<label>.log`. S11
  ci with 300 s rounds failed its end checkpoint in September on the base too (`long-final-a`,
  `docs/superpowers/reports/2026-09-30-cas-gc-request-cuts/03-long-rounds-and-latency.md:13`).

**Accept, verbatim:**
- "W2: the gate holds, and treatment and control A drain to no blob and no intent."
- The gate: "local store check: S11 ci 300 s rounds, HEADs total/takes must stay under about 1.35 (September's
  figure)."

**How it is read:**
- every T run of S11 has a ratio under 1.35;
- every T and A run of `main` has both drain lines.

- [ ] Run S11 (local), then `main` (S3). Save the figures to `$W/results/w2.md`.

### Task 16: W3, throughput (S3 and GCS, cloud)

**Commands.** For mode ∈ {unique: `DRAIN_ARGS=`, mixed: `DRAIN_ARGS=--mixed`}, runs and labels as in Task 14:
- S3: `$H/gc-bench/drainseries.sh w3<u|m>r<n> s3 25000 12000 <labels>`.
- GCS: the same with store `gcs` and base 26000.
- The S3 and GCS series may run at the same time: one stand per store.
- BLOBS 12000 matches `d1-s3-win48` and `m3-s3-pr` in `master/tmp/gc-bastille/runs/`.

**Runs:** 5 per store and mode, 7 with third runs: 20 to 28 in total, all cloud (10 to 14 per store).

**Figures:** `blobs_per_s`, `heads_per_condemned`, `fold_reduce_s` and `occupancy`; `reduce_wait_s` for T.

**Accept, verbatim:** "W3, W4: blobs per second at least 95 % of control A and of control B. (Two control runs on S3
differed by 2 %, `tmp/gc-bastille/REPORT.md`.)"

**How it is read:** per store and mode, T's cell figure over A's, and over B's, is at least 0.95.

- [ ] Run, and save to `$W/results/w3.md`.

### Task 17: W4, skewed latency (RustFS + netem, local)

**Commands.** For both modes, runs and labels as in Task 14:
`DRAIN_ARGS="--netem [--mixed]" $H/gc-bench/drainseries.sh w4<u|m>r<n> rustfs 27000 12000 <labels>`.
No other stand may be up.

**Runs:** 5 per mode, 7 with third runs: 10 to 14, all local. BLOBS is 12000, not 190000: with 20 ms per request a
RustFS drain runs at cloud rates.

**Figures and accept:** as in Task 16.

- [ ] Check `netem.sh … show` before the first run. Run, and save to `$W/results/w4.md`.

### Task 18: Second arm, decision and report

- [ ] **Step 1: Should a second arm run?** Run it only if a W3 or W4 cell fails the accept rule. Owner decision 1
  allows the change only for a time gain.
- [ ] **Step 2: Variant binary.**
  - Edit `create_window` in `$CA/Gc/CasGc.cpp` (the `window =` line of `create_intent`, `CasGc.cpp:2772` at
    `20c90ab6db33`) to `std::max<size_t>(1, reads.window())`.
  - Build `clickhouse` (`N=18`), copy it to `$W/bin/T4/clickhouse`, and record it in `LEDGER.md`.
  - Restore with `git -C $PR1 checkout -- $CA/Gc/CasGc.cpp` and rebuild.
- [ ] **Step 3: Run T4** on every W3 and W4 cell: two runs each, a third under the 5 % rule, label `T4`.
- [ ] **Step 4: Decide.**
  - **T4 shows a time gain over T:** in some W3 or W4 cell, the lowest `blobs_per_s` of T4 is above the highest
    `blobs_per_s` of T. Then:
    1. apply the change again, and add a Gc-level test that asserts `create_window == reads.window()` at width 8.
       It is red on T, where the window is 8. A width-1 test cannot be red: both windows are 1 there;
    2. run G-rel, G-asan and G-fast (`N=18`). Expected: green;
    3. update the bound on outstanding jobs in `docs/en/antalya/cas/architecture/garbage-collection.md` (Task 7
       Step 2) to `4 × cas_gc_io_concurrency`, and the same sentence in `$W/pr/body.md`;
    4. commit the code, the test and the doc as `Raise the GC create window to the read-ahead window`;
    5. rebuild T from that commit;
    6. rerun W1-W4 (Tasks 14-17) for T. This matches the spec: the variant reruns W1-W4 only once it is chosen.
  - **Neither window passes W3 and W4:** stop and report to the owner. Do not tune further (spec).
- [ ] **Step 5: Report.**
  - Write `$W/RESULTS.md`:
    - one table per workload, the accept verdict per rule, and the run dirs;
    - every gap to the controls explained from stacks, occupancy or logs;
    - a section "Harness port", which lists the Task 10-12 tooling as a work item of the
      `work/antalya-26.8/cas-observability` merge.
  - Fill the benchmark section of `$W/pr/body.md`.

### Task 19: Whole-branch review and PR update

- [ ] **Step 1: Opus review.** Run `ca-review` on `git -C $PR1 diff 20c90ab6db33..HEAD`, with the spec and this plan.
  The report goes to `$W/review/opus.md`.
- [ ] **Step 2: Codex review.** From `master`:
  `codex exec -m gpt-6-astra -c model_reasoning_effort="high" -c approval_policy="never" --sandbox read-only --color never - < $W/review/prompt.txt > $W/review/astra.log 2>&1`.
  The prompt asks for the same review over the same diff.
- [ ] **Step 3: Fix the findings.**
  - Fix in new commits, each with gates.
  - If a fix touches `Gc/`, rebuild T and rerun the treatment arm of W1-W4.
- [ ] **Step 4: Hand over.**
  - Rerun Task 7b Step 1. If the observability branch has merged since, do Task 7b before handing over.
  - Give the owner the branch head, `$W/pr/body.md`, `$W/pr/replies.md` and `$W/RESULTS.md`.
  - The push, `gh pr edit 3000 --body-file`, and the replies wait for the owner.

## Run budget

**Owner decision 5: trimmed volume, about 25-30 cloud runs.**
- T and A get two runs per cell, and B gets one. A third run is added only under the 5 % rule.
- **Planned: 29 cloud runs** (S3 19, GCS 10) and 19 local runs.
- The 5 % rule can add up to 12 cloud runs. A third run that would take the cloud total past 30 needs the lead's
  go-ahead first.
- Each third run is listed in `$W/RESULTS.md` with the 5 % difference that triggered it.

| Workload | S3 (cloud) | GCS (cloud) | RustFS / local |
|---|---|---|---|
| W1 | 5 to 7 | 0 | 5 to 7 |
| W2 | 4 to 6 (`main`) | 0 | 4 to 6 (S11 ci) |
| W3 | 10 to 14 | 10 to 14 | 0 |
| W4 | 0 | 0 | 10 to 14 |
| **Total** | **19 to 27** | **10 to 14** | **19 to 27** |
| Second arm (T4 only, W3 and W4), if run | 4 to 6 | 4 to 6 | 4 to 6 |

**Estimated wall time per store, serial** (from the gc-bastille run logs; no new measurement):
- **S3: 6.3 to 9.2 h.**
  - A drain is about 12 min: standup, about 100 s of load, about 120 s of rounds, finish and teardown.
  - A mutation run is about 12 min (estimate).
  - A `main` soak is about 50 min: `v1-s3-pr` ran from 06:50 to 07:37 for 30 m of workload, then the drain.
- **GCS: 2.8 to 4.0 h.** A drain is about 17 min: about 200 s of load and 160 to 200 s of rounds.
- **Local: 3.7 to 5.2 h.**
  - S11 ci is about 15 min, a 208 s run (`03-long-rounds-and-latency.md:94`) plus standup and teardown.
  - A netem drain is about 10 min, and a mutation run about 12 min.
- S3 and GCS may overlap (one stand per store), so the cloud part takes about the S3 time.

Smoke and pilot runs (Tasks 9-13) are local.
