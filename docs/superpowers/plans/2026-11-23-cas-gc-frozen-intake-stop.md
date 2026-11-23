# CAS GC Frozen Intake Stop Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A folding GC round fixes every namespace life's ref-log stopping point before it reads the first manifest, so writers that keep appending no longer move the round's target.

**Architecture:** After the catalog read `C` a planner finds, per life, the first absent key of the ref-log chain by exact body `GET`s (hinted by the round's existing global listing) and saves it as the stop. The ordered walk ends at that key without another request. Hints reach the planner and read-ahead through one source-agnostic structure, so backlog CAS-29.1 can later replace the hint source alone.

**Tech Stack:** C++ (ClickHouse, Allman braces), gtest (`unit_tests_dbms`, filter `CAS*`), builds `build` (release) and `build_asan`.

**Spec:** `docs/superpowers/specs/2026-11-23-cas-gc-frozen-intake-stop-design.md` (binding rules 1–23, the hint seam, the eight tests, the cut order). Background: `tmp/intents/frontier/SPEC-astra-r2.md` §2 and §5, `tmp/intents/frontier/REVIEW-opus-r2.md` (§3(iii) lists the existing tests that encode the 60 s slice or count ref-log `GET`s, §4a re-checks the narrowed scope).

Worktree: `/home/mfilimonov/workspace/ClickHouse/cas-pr1`, branch `work/antalya-26.8/cas-blob-intents`, base `eb1b785b2db`. Paths below starting with `Gc/` are relative to `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/`. Lane rules (commit trailers, build and test commands, gates): `tmp/intents/stab/IMPL-GUIDE.md`.

A stopped earlier attempt exists as a patch: `tmp/intents/frontier/attempt1/wip.patch` (1,314 added lines, unreviewed, written against an older contract with different names). An implementer may read it for fixture ideas. Nothing in it is authoritative, and no hunk may be applied without meeting this plan's rules.

## Global Constraints

- A wrong deletion is data loss. If a task finds a schedule in which a life is proven although a record durable at `C` was not applied, stop and report; do not work around it.
- Every proof-making observation is an exact body `GET` answered `nullopt`. Never `HEAD`. Never catch a read exception in the planner; every error propagates.
- A saved absence is valid for this attempt, this physical life and this exact key only, and only when the ordered walk expects that key.
- No new `LIST` request of any kind. The global `cas/ns/stream/` listing keeps every role it has.
- Do not touch: `enumerateRefPrefix`, `listRefPrefix`, `RefScanSummary`, `RefPlan`, `shouldDeferRound`, `witnessAbove`, the baseline guard, `readCheckpointWitnesses`, `chooseRecoveryGrounding`, the body of `resolveRefCursorSuccessor`, `cleanupRefObjects`, `planRefCleanup`, parent validation, the reduce, `Gc/CasIntentRules.cpp`, `Gc/CasBlobInDegree.cpp`, `Gc/CasOrphanManifestSweep.*`, `GcReadAhead`, `Backend/*`, the `gc/state` codec, writer code, anything under `src/IO`.
- No on-store format change, no new setting, no shared (non-CAS) code change.
- Product changes only in `Gc/CasGc.cpp` and `Gc/CasGc.h`.
- Tests: no sleeps, no wall-clock waits; thrown-code assertions use `expectThrowsCode` with the real code (`NETWORK_ERROR`); no `EXPECT_ANY_THROW`; `LOGICAL_ERROR` expectations are death tests in debug and sanitizer builds.
- "Hidden" in a test means hidden from the global listing by `HintHoleBackendOn<CountingBackend>` (`src/Disks/tests/gtest_cas_list_liar_end_to_end.cpp`).
- Commits: one per task, exact file list in `git add`, `git diff --cached --name-only` in a separate command, trailers by hand: `Signed-off-by: Mikhail Filimonov <mfilimonov@altinity.com>` then `Co-Authored-By: Claude Fable 5.2 <noreply@anthropic.com>`. No push.
- Any test that fails once and passes on rerun is reported with its name, assertion and log path, not skipped.

## Review Focus

Failure modes the spec implies and the eight spec tests do not exercise. Each has a test in the task that owns the code.

1. A life whose chain crosses more seals than the planner follows (64): the life ends unproven, the round deletes nothing, and the applied prefix is kept. Task 2.
2. A sequence at the top of the `UInt64` range: probing saturates, never wraps, and proves nothing by arithmetic. Task 2.
3. A life with a carried hold: it is still planned, and the hold clears only through the existing path. Task 2.
4. `gc_io_concurrency = 1`: the round is strictly sequential, issues no speculative read, and reaches the same adopted cursors as at concurrency 16. Task 3.
5. A healthy quiet pool: a folding round issues the same number of requests per quiet life as today (one `_ckpt` `GET`, one absent first-key `GET`) and no `LIST` beyond today's. Task 2.

---

### Task 1: Test seams and guards that already hold

Establishes the fixtures later tasks need and pins behaviour that must not change. No product logic changes apart from one inert hook.

**Files:**
- Modify: `Gc/CasGc.h` (`RoundPointForTest::AfterDiscovery`)
- Modify: `Gc/CasGc.cpp` (fire the hook in `Gc::fold` after the setup loop over `walk_targets`, before pass 1)
- Modify: `src/Disks/tests/cas_test_helpers.h` (one-shot hook before a served `GET`)
- Test: `src/Disks/tests/gtest_cas_sentinel_probe.cpp`, `src/Disks/tests/gtest_cas_gc_intents.cpp`

**Interfaces:**
- Produces: `RoundPointForTest::AfterDiscovery` (fires exactly once per folding round, after the last intake setup read and before the first manifest read; later tasks move nothing, the planner is inserted before it).
- Produces: a `CountingBackend` subclass in `cas_test_helpers.h` with `armBeforeGet(key_predicate, std::function<void()>)`: runs the callback once, before serving the first matching `GET`.

- [ ] **Step 1: Write the guards**

  - `CASSentinelProbe.ANativeReadThrowsOnAMissingBucketAndReturnsAbsentOnAMissingKey`: over `ThrowingS3ObjectStorage`, `read` throws for `NO_SUCH_BUCKET`, returns `nullopt` for `NO_SUCH_KEY`.
  - `CASGcIntents.ABucketLevelMissOnARefLogReadEndsTheRoundWithoutADelete` (spec test 1): the backend throws `S3Exception(NO_SUCH_BUCKET)` on `GET F` for one round. Assert: the round throws `NETWORK_ERROR`, zero deletes, cursor unchanged; the next round folds `F`; `t` survives.
  - `CASGcIntents.ALeaderDeposedAfterDiscoverySendsNoDelete` (spec test 5): at `AfterDiscovery` leader B takes the lease, folds, adopts and cleans; leader A resumes. Assert: A sends no body delete, A's adoption is refused, B's adopted state is unchanged, fsck reports zero dangling.

- [ ] **Step 2: Run them**

  Run the three tests in `build` and `build_asan`. Expected: the first two PASS on the unchanged product code; the third fails to compile until the hook exists.

- [ ] **Step 3: Add the inert hook and the `GET` hook**

  `RoundPointForTest::AfterDiscovery` and its single call site; `armBeforeGet` in the test helper.

- [ ] **Step 4: Run the three tests and the touched suites**

  Expected: all PASS in both builds; `CASGcRoundPoint.*`, `CASSentinelProbe.*`, `CASGcIntents.*` unchanged in count apart from the three new tests.

- [ ] **Step 5: Commit**

  Subject: `Add a round point after GC intake setup and guards for the read path`.

### Task 2: Plan each life's stop and end the walk there

The core change: spec §1 (hint seam) and rules 1–16, 18, 19.

**Files:**
- Modify: `Gc/CasGc.cpp` (`RefLifeHint`, `hintFromListing`, `RefStopPlan`, `planRefStops`; `NamespaceIntake` gains the plan; the `resolveStart` call site; `topUpFirstWalkHints` leaves pass 1; `walkNamespace`; `finishNamespace`; `FrontierDeficit::count` and `total`)
- Modify: `Gc/CasGc.h` (`FoldResult::FrontierUnproven::DiscoveryIncomplete`, its deficit counter and phase-row key)
- Test: `src/Disks/tests/gtest_cas_gc_intents.cpp`, `src/Disks/tests/gtest_cas_gc_arithmetic_intake.cpp`

**Interfaces:**
- Consumes: `RoundPointForTest::AfterDiscovery`, `armBeforeGet`, `HintHoleBackendOn<CountingBackend>`.
- Produces (names fixed by the spec; the implementer fixes parameter types and reports the final signatures):
  - `struct RefLifeHint`: the sorted `RefTxnId`s of one physical life's `_log` objects, possibly empty. No other fields.
  - `RefLifeHint hintFromListing(const RefTableListing &)`: the only producer.
  - `RefStopPlan planRefStops(...)`: takes the life, cursor, resolved first key and open transition, and a `const RefLifeHint &`; never reads `RefTableListing`.
  - `struct RefStopPlan`: per epoch reached, the last sequence observed present and, in the final epoch only, the stop observed absent; plus the hint ids (for Task 3).
  - `FoldResult::FrontierUnproven::DiscoveryIncomplete`.
  - The planner fires before `RoundPointForTest::AfterDiscovery`.

- [ ] **Step 1: Write the failing tests**

  - `CASGcIntents.ARecordSeenDuringPlanningThatLaterVanishesHolds` (spec test 2): records `{1,4..6}` exist, `{1,5}` and `{1,6}` hidden, `{1,6}` owns `t`; `{1,5}` removed at `AfterDiscovery`. Assert: hold `GapBelowWitness` at `{1,5}` with the message fragment `probed present, read absent`, cursor `{1,4}`, `suppress_destructive`, zero deletes.
  - `CASGcIntents.ASavedAbsenceIsUsedOnlyInItsOwnAttempt` (spec test 3): round 1 misses `F`; the `AfterDiscovery` hook writes `F` (owner of `t`) and throws `NETWORK_ERROR`. Assert: round 2 issues a `GET` of `F`, folds it, `t` survives. Second half: after a clean round the memo successor is `GET`-ed again in the next round.
  - `CASGCArithmeticIntake.ASealSendsThePlannerToTheHeadItsBodyNames` (spec test 4): cursor `{1,2}`; `{1,3}` seals to epoch 5; `{5,1}` (backlink `{1,3}`) owns `t`; `{5,2}` ordinary; epoch 5 hidden. Assert: zero `GET`s of `{1,4}`, cursor `{5,2}`, proven, `t` survives. Variant: `{5,1}` absent: proven, `intake_absent_probes == 1`.
  - Review Focus 1: `CASGCArithmeticIntake.MoreSealCrossingsThanThePlannerFollowsLeaveTheLifeUnproven`: 66 seal-only epochs above the cursor. Assert: `frontier_proven < frontier_namespaces`, deficit `DiscoveryIncomplete == 1`, zero deletes, the adopted cursor is past the base (prefix kept), no hold minted.
  - Review Focus 2: `CASGCArithmeticIntake.ProbingSaturatesAtTheTopOfTheSequenceRange`: a record at sequence `UINT64_MAX - 1`. Assert: no `GET` of a wrapped id, the round ends through the decoder's verdict, zero deletes caused by arithmetic.
  - Review Focus 3: `CASGcIntents.ALifeWithACarriedHoldIsStillPlanned`: a life carrying a hold whose missing record has reappeared. Assert: the planner reads it, the walk applies it, the hold clears.
  - Review Focus 5: `CASGCArithmeticIntake.AQuietLifeCostsOneCheckpointReadAndOneAbsentFirstKey`: three quiet lives, warm cursors. Assert per life: one `_ckpt` `GET`, one `_log` `GET` answered absent, no other `_log` request; the round's `LIST` count equals the count on the base commit (record that number in the test).

- [ ] **Step 2: Run them and record the red lines**

  Expected on the base: the vanishing-record test fails (the walk proves `{1,5}`), the seal test fails on the `{1,4}` request count, the crossing and saturation tests fail to compile or fail on the new reason; the saved-absence and quiet-life tests may pass (guards). Record test name and failing assertion line for each red test.

- [ ] **Step 3: Implement the seam, the planner and the walk rules**

  Rules 1–9, 11 (planner), 10 and 15 (retained bodies under a 64 MiB aggregate cap), 12 (no first-walk hints), 13, 14, 16 (walk), 18, 19 (unchanged listing roles and pass order). The planner runs for every intake with `s.expected` set or `s.resolve_start` true, including a life with a carried hold.

- [ ] **Step 4: Run the new tests, then the touched suites, then `CAS*` in `build`**

  Expected: all PASS. For every existing test whose expectation had to change, write one line: what it proved, what it proves now. `EpochStartThatAnswersOnlyEveryOtherReadIsFoldedOnItsFirstAnswer` must pass unchanged (it depends on retained bodies).

- [ ] **Step 5: Mutants for the three guards**

  Build, run and restore byte-identically three wrong variants; each must turn its test red: (a) the planner accepts a `HEAD`-style "absent" on a bucket error → `ABucketLevelMissOnARefLogReadEndsTheRoundWithoutADelete`; (b) rule 16 removed → `ARecordSeenDuringPlanningThatLaterVanishesHolds`; (c) the saved stop kept across attempts → `ASavedAbsenceIsUsedOnlyInItsOwnAttempt`.

- [ ] **Step 6: Run `CAS*` in `build_asan`**

  Expected: all PASS, no sanitizer report.

- [ ] **Step 7: Commit**

  Subject: `Fix each ref log's stopping point before a GC round folds it`. Body: what was seen (after the ref-log append became one request a round had to reach each chain's live end; on S3 at about 145 ms per request GC folded about 14 ref logs per second against about 67 produced and deleted nothing in 105 minutes) and what changes.

### Task 3: Read ahead only over hinted ids

Spec rule 17 and tests 6 and 8.

**Files:**
- Modify: `Gc/CasGc.cpp` (`topUpLookahead`)
- Test: `src/Disks/tests/gtest_cas_gc_arithmetic_intake.cpp`, `src/Disks/tests/gtest_cas_gc_round_interleave.cpp`

**Interfaces:**
- Consumes: `RefStopPlan` (hint ids, last sequence observed present per epoch, the stop), `armBeforeGet`.
- Produces: nothing new.

- [ ] **Step 1: Write the failing tests**

  - `CASGCArithmeticIntake.AnEmptyHintIsFoldedWithoutReadAhead` (spec test 8a): a life with 300 new records, all hidden. Assert: all 300 applied, proven, `RefLog` `reads_issued` equals takes, the journal shows no speculative `GET`.
  - `CASGCArithmeticIntake.AHintBehindTheTailStopsAtTheObservedMiss` (spec test 8b): the top 200 records hidden; the slot of the first doubling miss is written right after that miss. Assert: the adopted cursor is the record below the observed miss, the late record is not folded, planner misses are at most `2 * ceil(log2(201)) + 2`.
  - `CASInterleaveMatrix.ACopyBetweenTwoLivesProbesKeepsEveryNamedBody` (spec test 6): hook the `GET` of the second life's first key; copy without bytes into the first life, drop the source in the second; both orders. Assert: no body delete while a part names it, reclaim after the last drop, zero dangling.
  - Review Focus 4: `CASGCArithmeticIntake.ConcurrencyOneIsSequentialAndDecidesAsSixteen`: the same pool folded at `gc_io_concurrency` 1 and 16. Assert: at 1, `RefLog` `reads_issued` equals takes; adopted cursors, holds and delete keys are equal between the two.

- [ ] **Step 2: Run them and record the red lines**

  Expected on Task 2's head: 8a fails on the speculative-read count; the rest may pass (guards).

- [ ] **Step 3: Implement membership read-ahead**

  `topUpLookahead` hints only hint ids in `expected`'s epoch with `expected < id <=` the last sequence the planner saw present there, skipping retained keys; no arithmetic fill.

- [ ] **Step 4: Run the new tests, the touched suites, `CAS*` in `build`**

  Expected: all PASS. Re-read the tests the review lists as counting ref-log `GET`s (`getCount(logKey)` sites) and report each whose count changed.

- [ ] **Step 5: Commit**

  Subject: `Read ahead only over ref logs the listing returned`.

### Task 4: Raise the intake slice to 30 minutes and prove the goal

Spec rule 20 and test 7.

**Files:**
- Modify: `Gc/CasGc.h` (`kRefIntakeBudgetMs`)
- Test: `src/Disks/tests/gtest_cas_gc_bounded_walk.cpp`, `src/Disks/tests/gtest_cas_gc_intents.cpp`

**Interfaces:**
- Consumes: the planner and the frozen stop of Task 2.
- Produces: `kRefIntakeBudgetMs == 30 * 60 * 1000`.

- [ ] **Step 1: Write the failing test**

  `CASGCBoundedWalk.ARoundDeletesWhileWritersAppendPastItsStops` (spec test 7): a confirmed `pending(t)`, a live sentinel, two hot lives above one read window; every served `GET` of a hot life's log appends one record to that life and advances the clock 10 s. Assert: `frontier_proven == frontier_namespaces`, `t` deleted, sentinel readable, adopted cursors equal the stops minus one, the appended records not folded, no `GET` of a stop during the walk.

- [ ] **Step 2: Run it**

  Expected on Task 3's head: FAIL (pass 2 is cut at 60 s; `IntakeSliceCut`).

- [ ] **Step 3: Change the constant and rewrite the three slice tests**

  `CASGCBoundedWalk.PassOneIsNeverCutAndPassTwoRotatesByRound`, `CASGcRoundPoint.BetweenNamespacesInPassOneFiresBetweenTheTwoWalks`, `CASGcRoundPoint.BetweenNamespacesInPassTwoFiresInBothOrders`: retarget their marks to manifest reads or `AfterDiscovery` and their clocks to the new bound; keep every copy, cursor and suppression assertion. One line per test: was, now.

- [ ] **Step 4: Run the touched suites and `CAS*` in both builds**

  Expected: all PASS, no sanitizer report.

- [ ] **Step 5: Commit**

  Subject: `Give a GC round 30 minutes to reach its fixed ref-log stops`.

### Task 5: Operator lines and documentation

Spec rules 21 and 22.

**Files:**
- Modify: `Gc/CasGc.cpp` (two `INFO` lines)
- Modify: `docs/en/antalya/cas/architecture/garbage-collection.md`
- Test: `src/Disks/tests/gtest_cas_gc_log.cpp`

**Interfaces:**
- Consumes: the planner's counters.

- [ ] **Step 1: Write the failing test**

  `CASGCLog.APlannedRoundLogsItsStopsOnce`: a folding round with one quiet and one hot life. Assert: exactly one line containing `round=`, lives, quiet and hot counts, empty-hint lives, crossings followed, lives ended by the crossing limit, planner misses, retained bytes.

- [ ] **Step 2: Run it**

  Expected: FAIL (no such line).

- [ ] **Step 3: Implement the two lines and the docs paragraph**

  The planning line (rule 21). The pass-2 progress line (rule 22): at most one per 60 s on a monotonic clock, pacing only. Docs: correct the intake paragraph that describes the walk to the first absent key and the 60 s slice; make the sentence about a concurrent writer true (records appended after a life's stop was fixed are folded by the next round). Operator words, no source identifiers, headers keep their `{#anchor}`.

- [ ] **Step 4: Run the test, the touched suite, `ninja clickhouse`**

  Expected: PASS; `ninja clickhouse` exits 0.

- [ ] **Step 5: Commit**

  Subject: `Log a GC round's fixed ref-log stops and its progress`.

---

## After the last task

- Whole-branch review of `eb1b785b2db..HEAD` by two independent reviewers (the most capable model, and `codex review` with `gpt-6.2-astra` at high effort).
- Gates on the final head: `CAS*` in `build` and `build_asan`, `ninja clickhouse`.
- Two-hour fault-injection soak (the `combined` profile, as `tmp/intents/soak-merge/runs/combined-2h-20261123-stab8`).
- The one measurement of spec §6 on the 80 ms delayed stand, control `528db6e88f4` against the candidate.

## Cut order

If the day runs out, cut in this order and say so: Task 5's progress line (keep the planning line); spec test 8b and parallel first-key hints; bisection (the first doubling miss becomes the stop); seal following in the planner (a crossing then ends the life `DiscoveryIncomplete`). Never cut: rules 2, 5, 6, 10, 11, 13–18, 20; spec tests 1, 2, 5, 7, 8a.
