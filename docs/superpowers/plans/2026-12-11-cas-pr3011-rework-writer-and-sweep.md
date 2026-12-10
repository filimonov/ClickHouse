# PR 3011 rework: a writer fix PR and a sweep PR

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Split Altinity/ClickHouse PR 3011 in two. PR 3011 becomes the writer bug fix (spec PR A, five commits).
The sweep speed-up (spec PR B) moves to a new pull request whose branch starts at the tip of the reworked PR 3011.

**Architecture:** PR A refuses a precommit of a build that a self-remount superseded at three points: the
precommit closure (typed retry-later), a one-sided ledger assertion in `CasRefLedger::flushRefBatch`, and a check
before catalog birth in `CasRefLedger::namespaceLife`. A refusal that provably sent nothing becomes typed, so the
writer deletes the staged body it owns alone, and the stale-precommit sweep stays on the runtime it scanned. PR B
lets `planManifestCursorPage` skip the protection view only for a missing coverage row or rule 1, with two new
`skipped_*` counters that do not drive the retention log line.

**Tech Stack:** C++ (ClickHouse, CAS under `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/`),
gtest suites `CAS*` in `unit_tests_dbms`, Markdown docs under `docs/en/antalya/`, Python bench under
`utils/ca-soak/gc-bench/` (branch `cas-gc-rebuild` only).

**Spec:** `/home/mfilimonov/workspace/ClickHouse/master/docs/superpowers/specs/2026-12-10-cas-pr3011-rework-writer-and-sweep-design.md`
(draft 5). The spec is the authority. Where this plan and the spec differ, the difference is listed in
[Open points and decisions taken](#open-points-and-decisions-taken).

Paths below are relative to `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/` unless they start
with `src/`, `docs/`, `utils/` or `/`. Short names: `Txn.cpp` = `Pool/CasPartWriteTxn.cpp`, `Ledger.cpp` =
`Pool/CasRefLedger.cpp`, `Sweep.cpp` = `Gc/CasOrphanManifestSweep.cpp`, `Gc.cpp` = `Gc/CasGc.cpp`, writer tests =
`src/Disks/tests/gtest_cas_ref_writer.cpp`. Line numbers are of `6b746bd9b38f` (worktree
`/home/mfilimonov/workspace/ClickHouse/pr-3011`) unless marked "26.8". `Txn.cpp`, `Ledger.cpp`, their headers, the
writer tests and `gtest_cas_ref_install_safety.cpp` are byte-identical between `altinity/antalya-26.8`
(`e3f122864955`) and `c0713b1de97c`, so PR A line numbers hold on the new branch. `Gc.cpp`, `Pool/CasPool.h`
(+1 line above `remount_epoch_published_hook_for_test`, `:286` on 26.8), `src/Common/ProfileEvents.cpp`,
`docs/en/antalya/metrics_and_events.md` (`:240` still holds), `gtest_cas_orphan_sweep_requests.cpp` (+1 after line
652, so `:706`, `:761`, `:769`, `:793` shift by one) and `garbage-collection.md` differ: find sites in those by
function or test name.

## Global Constraints

- Allman braces.
- No sleep to fix races. Synchronize with the existing test hooks and condition variables.
- No fallback paths: errors propagate; fail-closed. Every new refusal is a retain or a retry-later, never a delete
  or a grant.
- Say "exception", not "crash", for logical errors.
- Names of functions as `f`, not `f()`, in comments, docs and commit messages.
- Literal names (SQL, classes, functions, settings, metrics, log excerpts) in backticks.
- `LOGICAL_ERROR` expectations are death tests: `#ifndef DEBUG_OR_SANITIZER_BUILD` release variant with an
  exception expectation, `#else` a `*DeathTest` suite with `CAS_EXPECT_DEATH` (split precedent
  `src/Disks/tests/gtest_cas_blob_upload_pool.cpp`, `CASBlobUploadPoolDeathTest`; an in-place `CAS_EXPECT_DEATH`
  that sets `abort_on_logical_error` itself, as `gtest_cas_part_write.cpp` `AbandonRemovesStagedDebrisAndDisables`,
  needs no split). Read the thrown code at the site before writing any `EXPECT_THROW`.
- gtest gate filter is exactly `CAS*`. Death suites keep the `CAS` prefix (`CASRefWriterAppendLaneDeathTest`).
- Build command, from the worktree root:
  `flock /home/mfilimonov/workspace/ClickHouse/master/tmp/ninja.lock ninja -C build unit_tests_dbms > build/<log> 2>&1; echo NINJA_EXIT=$? >> build/<log>`.
  No `-j`, no `nproc`. Analyse the log with a subagent; report only `NINJA_EXIT` and the first error.
- Test logs go to the build directory and carry the exit code:
  `build/src/unit_tests_dbms --gtest_filter='<filter>' > build/test_<task>_<name>.log 2>&1; echo GTEST_EXIT=$? >> build/test_<task>_<name>.log`.
  A test result is evidence only if the build log of the same tree ends in `NINJA_EXIT=0`.
- Comments explain why and carry no references to plans, tasks, reviews, backlog ids or history.
- On-disk and wire formats are frozen (forward compatible only). Neither PR changes an on-store format, a ref-log
  op, a catalog row or a setting.
- Commits are new commits: no amend, no rebase. Stage exact files (`git add <path>...`), never `git add -A` or a
  directory. Trailers typed by hand, in this order, nothing else:
  `Signed-off-by: Mikhail Filimonov <mfilimonov@altinity.com>` then
  `Co-Authored-By: Claude Fable 5.2 <noreply@anthropic.com>`. Heredocs for messages are quoted (`<<'EOF'`).
- No push. Pushes, force-pushes and PR edits are controller steps that need the owner's word each time.
- Docs headers carry `{#anchor}`. User docs use plain words: no invariant tags (`INV-*`), no rule numbers that the
  page does not define.
- Mermaid: no `;` inside node or edge text.
- Integration tests are not run locally by implementers.
- Tests must fit a CI budget of seconds. No real sleeps; bounded waits on condition variables only (10 s bound,
  as the writer tests already use).
- From the spec: no new setting, no new on-store field, no new lock, no new backlog task. Leftovers go into the
  existing tasks named in Task 12.
- Spec gates, per PR, on the exact pushed tree: unit gate `CAS*` in release and under ASan + UBSan; the Fast test
  configuration compiles; `ci/jobs/check_style.py` passes; the CAS regression job is ticked in the PR template
  (`- [x] <!---ci_regression_cas--> CAS (content-addressed storage; Antalya only)`). PR B also needs the B3
  measurement before it leaves draft.

## Review Focus

1. **A refusal that may have been sent must keep the body.** Only the three "nothing sent" arms become
   `RefAdmissionRefusedException`; the `Refused` arm, the fence and supersession gates of `flushRefBatch` (top of
   flush and before the carve) and every wedge stay plain and keep `Uncertain`. Pinned by test 8
   `CASRefInstallSafety.PreAttemptRefusedPrecommitIsAbandonedWithItsBody` (typed, body deleted), test 9
   `CASRefInstallSafety.UncertainPrecommitThatNeverLandedStillAbandonsCleanly` (untyped, body kept), test 12
   `CASRefWriterRemount.SupersededBuildWithUncertainPrecommitKeepsItsBody`, and the existing
   `CASRefInstallSafety.UncertainPrecommitKeepsItsCleanupOwnerAndItsBody` (sent, outcome unknown, body kept).
   Owner: Task 4.
2. **The ledger assertion is one-sided and stays out of replay.** `>=` against the record's epoch, only in
   `flushRefBatch`; a stored cross-epoch grant still loads. Pinned by test 3
   `CASRefWriterAppendLane.OlderEpochPrecommitOpIsRefusedByTheLedger` and test 5
   `CASRefStateMachine.TrustedReplayAcceptsACrossEpochPrecommit`. Owners: Tasks 1, 2.
3. **The pre-birth check fires only where a birth is about to start.** A name with a `Live` row must take today's
   path. Pinned by test 6 `CASRefWriterRemount.StalledFirstPrecommitStartsNoNamespaceBirth` and test 7
   `CASRefWriterRemount.PromoteStalledAcrossARemountAfterTheStaleSweepIsRefused`. Owner: Task 3.
4. **The stale-precommit sweep must not loop or write into the successor after a remount.** Pinned by test 13
   `CASRefWriterStalePrecommitSweep.RemountDuringTheSweepEndsIt`. Owner: Task 5.
5. **Only a missing coverage row and rule 1 skip the view; a hold must still reach the log line.** A coverage row
   classified `Absent` also reports `NoCoverage` and must take the old path. Pinned by B2 test 2a
   `CASSweepDeletionPremise.AbsentClassifiedCoverageStillBuildsTheView`, test 2b
   `CASSweepDeletionPremise.UncoveredNamespaceDoesNotHideAHold` and test 1
   `CASSweepDeletionPremise.DistinctRetainReasonsLandInDistinctCounters`. Owner: Task 7.

## What happens to the commits of PR 3011

PR 3011 (`work/antalya-26.8/cas-gc-orphan-sweep-premise`, head `6b746bd9b38f`) shows four commits on GitHub.

| Commit | Subject | Fate |
|---|---|---|
| `3d9fdb790ea2` | Raise the default of `cas_gc_io_concurrency` from 16 to 48 | Dropped. It belongs to PR 3000 (open). PR A branches from `antalya-26.8`. |
| `c0713b1de97c` | Run the candidate `HEAD` of a CAS GC round in the intent-create job | Dropped. PR 3000 head. |
| `3208f663f71a` | Check the sweep premise before building the namespace view | Moves to PR B: base of Task 7 (`git cherry-pick -n`, then the B1 changes). |
| `6b746bd9b38f` | Refuse a precommit whose build a self-remount superseded | Stays in PR A, replaced by commit A1 (`git cherry-pick -n`, then the A1 changes). |

## Task 0: worktree (controller)

Not an implementer task. Nothing is committed.

- [ ] `git -C /home/mfilimonov/workspace/ClickHouse/master fetch altinity antalya-26.8` (the local
  `altinity/antalya-26.8` is `e3f122864955`, 2026-12-10). Record the fetched SHA as `BASE`.
- [ ] Create the worktree with the script, never `git worktree add` plus `git submodule update`:
  `cd /home/mfilimonov/workspace/ClickHouse && nohup bash create_subtree_branch.sh cas-pr3011-rework altinity/antalya-26.8 > master/tmp/cas-pr3011-rework-create.log 2>&1`.
  Then `git -C cas-pr3011-rework branch -m cas-pr3011-rework fix/antalya-26.8/cas-precommit-superseded-build`.
  The script configures `build` (release, tests on).
- [ ] Configure `build_asan` (`-DSANITIZE=address,undefined -DENABLE_TESTS=1`) and `build_fast` (the Fast test
  configuration, `-DENABLE_TESTS=0`, as in `/home/mfilimonov/workspace/ClickHouse/cas-pr1/build_fast`).
- [ ] Build `unit_tests_dbms` in `build` once on `BASE` and run `CAS*`; record the pass count as the baseline.
  A red on `BASE` is triaged before Task 1 starts.

Implementer worktree for every task below: `/home/mfilimonov/workspace/ClickHouse/cas-pr3011-rework`.

---

## PR A: writer (becomes PR 3011, category Bug Fix)

### Task 1: A1, refuse a precommit of a superseded build

**Files:**
- Modify: `Pool/CasPartWriteTxn.cpp`, `Pool/CasPartWriteTxn.h`, `Pool/CasRefLedger.h`, `Pool/CasRefLedger.cpp`,
  `src/Common/ProfileEvents.cpp`, `docs/en/antalya/metrics_and_events.md`
- Test: `src/Disks/tests/gtest_cas_ref_writer.cpp`, `src/Disks/tests/gtest_cas_ref_ckpt.cpp`,
  `src/Disks/tests/gtest_cas_ref_contiguous_alloc.cpp`, plus any other test file the assertion fires in (step 9)

**Interfaces:**
- Consumes: `PartWriteTxn::precommitAdd`, `Pool::liveWriterEpoch`, `nextRefSlot(const RefTableState &, uint64_t)`
  (`Pool/CasRefProtocol.h:515`), `tryClassifyOwnerTransitionShape(const RefOp &)` (`Formats/CasRefLogFormat.h`).
- Produces:
  - `String supersededMountIncarnationMessage(uint64_t build_epoch, uint64_t live_epoch);` declared in
    `Pool/CasRefLedger.h` next to `RefAdmissionRefusedException`, defined in `Ledger.cpp` (see open point 3).
  - ProfileEvent `CASPrecommitRefusedSupersededBuild`.
  - `PartWriteTxn::setPrecommitBeforeAppendHookForTest(std::function<void()>)`,
    `PartWriteTxn::precommitIntentForTest()` (from the cherry-pick).

- [ ] **Step 1: cherry-pick without committing.** `git cherry-pick -n 6b746bd9b38f`. It applies cleanly (the four
  touched files are identical on `BASE` and `c0713b1de97c`). Unstage nothing; later steps edit on top.

- [ ] **Step 2: write test 3 (red).** In the writer tests, below the definition of `fenceOutRefMount` (`:4505`; it
  is defined after `:2265`, so the test cannot sit next to its model), modelled on
  `CASRefWriterAppendLane.InvalidBatchEntryGetsOwnExceptionBatchSurvives` (`:2265`):
  ```cpp
  /// A grant must not be older than the record that carries it; a newer manifest in an older chain is allowed.
  #ifndef DEBUG_OR_SANITIZER_BUILD
  TEST(CASRefWriterAppendLane, OlderEpochPrecommitOpIsRefusedByTheLedger)
  {
      // open; remount once (fenceOutRefMount + tryRemountOnce) so liveWriterEpoch() >= 2;
      // publishEmptyPart(ns, "good") on the new epoch; park the lane in the pre-carve hook as :2265 does;
      // thread 1: store->appendRefOps(ns, MutationScope::ref("old"), closure returning one AddPrecommit
      //           for ManifestRef{store->liveWriterEpoch() - 1, 900, 1}, Writer, Precommit);
      // thread 2: store->dropRef(ns, "good");
      // expectThrowsCodeWithMessage(DB::ErrorCodes::LOGICAL_ERROR, "older than the epoch of its record", rethrow(bad_error));
      EXPECT_FALSE(store->resolveRef(ns, "good").has_value()) << "the neighbour in the batch is appended";
      EXPECT_TRUE(store->livePrecommitsForTest(ns).empty());
  }
  #else
  TEST(CASRefWriterAppendLaneDeathTest, OlderEpochPrecommitOpIsRefusedByTheLedger)
  {
      // same setup without the neighbour; CAS_EXPECT_DEATH({ abort_on_logical_error = true; append }, "older than the epoch of its record");
  }
  #endif
  ```
  The manifest id need not be staged: the closure is the test's own, not `precommitAdd`'s.

- [ ] **Step 3: write test 4 (red),** in the `CASRefWriterRemount` block the cherry-pick adds, below its helpers
  (`beforePrecommitAppend`, `remountOf`, `admissionRefusalOf`, after `:6791`), which it uses.
  ```cpp
  TEST(CASRefWriterRemount, SupersededBuildReAddingALiveTargetIsRefused)
  {
      // build = startBuildFor(store, ns, "x"); id = stageManifest({}); precommitAdd(ns, "x", id); promote(ns, "x", buildId, id);
      // beforePrecommitAppend(build, remountOf(backend, store));
      const std::optional<String> refusal = admissionRefusalOf([&] { build->precommitAdd(ns, "x", id); });
      ASSERT_TRUE(refusal.has_value()) << "the idempotent re-add arm answered before the epoch check";
      EXPECT_NE(refusal->find("superseded mount incarnation"), String::npos) << *refusal;
  }
  ```

- [ ] **Step 4: edit the cherry-picked tests** (spec A1 "Test fixes"):
  - `PrecommitStalledAcrossARemountIsRefused`: a fresh `startBuildFor(store, ns, "late")` stages the same content,
    `precommitAdd` and `promote` succeed, and `resolveRef(ns, "late")` is set (CAS-391 criterion 2).
  - `RefusedStalledPrecommitFailsAloneInItsBatch`: drop the `ASSERT_TRUE` inside the `void` lambda; set a
    `std::atomic<bool> entered_in_time` and assert it in the test body. Replace the `yield` poll with a
    `store->setRefFollowerWaitHookForTest` that, on `FollowerWaitPhase::Queued`, sets a flag and notifies the
    test's own condition variable and records `std::this_thread::get_id()`. The hook runs under
    `ref_queue_mutex` inside the wait predicate (`Ledger.cpp:2624-2629`): it must call nothing on the pool. The
    reverse holds for the pre-carve hook: call `refQueuePendingForTest` into a local before taking the test mutex,
    then lock and store it. The `Queued` hook takes the test mutex under `ref_queue_mutex`, so holding the test
    mutex while calling into the pool deadlocks. The pre-carve hook waits on that condition variable (10 s bound) instead of polling, and records the leader's
    thread id. The production closure has no hook of its own, so "the stale closure ran on the leader's thread"
    is asserted as: the `Queued` hook fired on the stale caller's thread (it waited as a follower, so a leader ran
    its closure), and the leader's id is the healthy caller's thread. Keep the existing grant counts. Clear both
    hooks in `SCOPE_EXIT`.
  - `RefusedStalledPrecommitLeavesNoDuty`: change the message of the last `EXPECT_EQ` to
    `"the refused build's sequence is retired"`. Its expectations flip in Task 4, not here.
  - `PrecommitWithoutARemountAppendsOnce`: remove `RecordProperty("journal", ...)`. Count journal entries that
    start with `"PUT "` and contain `"/_log/"`; assert the count equals the value the current journal shows
    (one faulted and one retried create of one key: 2, both the same key). If the journal shows another number,
    stop and report.
  - Delete `EpochPublishedWithoutARemountRefusesTheStalledPrecommit`.
  - Change `kSupersededPrecommit` to `"superseded mount incarnation"` (step 6 merges the two texts).

- [ ] **Step 5: show red.** Build; run
  `--gtest_filter='CASRefWriterAppendLane.OlderEpochPrecommitOpIsRefusedByTheLedger:CASRefWriterRemount.SupersededBuildReAddingALiveTargetIsRefused'`
  (release `build`). Expected: test 3 fails (no exception, the old-epoch precommit is appended); test 4 passes
  already, because the cherry-picked check precedes the re-add arm. To show test 4 red, move the cherry-picked
  epoch check below the re-add arm in a scratch edit, build, run: it fails with "the idempotent re-add arm
  answered before the epoch check". Restore the order. Record both outputs in the task report.

- [ ] **Step 6: one message.** In `Pool/CasRefLedger.h` declare `supersededMountIncarnationMessage`; define it in
  `Ledger.cpp`: `"PartWriteTxn (writer_epoch {}) belongs to a superseded mount incarnation (live epoch {}): the
  mount was self-remounted; restart the build"`. `PartWriteTxn::requireAlive` (`Txn.cpp:264-267`) and the closure
  (`Txn.cpp:852-858`) both use it.

- [ ] **Step 7: closure.** Before the `throw` in the closure:
  `ProfileEvents::increment(ProfileEvents::CASPrecommitRefusedSupersededBuild);`. Declare the event in
  `src/Common/ProfileEvents.cpp` right after `CASRefAppendPreAttemptRefused` (26.8: grep the name), text:
  "Number of CAS precommits refused because their build belongs to a mount incarnation that a self-remount
  superseded. The caller retries with a new build." Add the row after `CASRefAppendPreAttemptRefused` in
  `docs/en/antalya/metrics_and_events.md:240`. Add `extern const Event CASPrecommitRefusedSupersededBuild;` to the
  writer tests' `namespace ProfileEvents` block (`:61`), and in `PrecommitStalledAcrossARemountIsRefused` read
  `ProfileEvents::global_counters[ProfileEvents::CASPrecommitRefusedSupersededBuild]` before and after the refused
  call: `EXPECT_EQ(after - before, 1u)`. Replace the closure comment with two lines: this check decides
  a caller that reached a runtime created after the remount; a runtime captured before the remount is refused by
  `superseded_by_remount` in the flush.

- [ ] **Step 8: `promote` comment.** In `promote`'s closure, above the `WPromote` owner guard
  (`state.getPrecommits().contains({final_ref_name, id.ref})`, `Txn.cpp:1019`): one sentence, "No epoch check:
  this requires the exact live precommit binding, and a live binding protects its manifest in the fold and in the
  sweep."

- [ ] **Step 9: ledger assertion.** In `CasRefLedger::flushRefBatch`, inside the `try` after
  `item_ops = it->build_ops(working);` (`Ledger.cpp:3873`) and before the caps:
  ```cpp
  const uint64_t record_epoch = nextRefSlot(working, life_epoch).id.writer_epoch;
  for (const RefOp & op : item_ops)
      if (op.kind == RefOpKind::OwnerTransition
          && tryClassifyOwnerTransitionShape(op) == OwnerTransitionShape::AddPrecommit
          && op.new_binding->manifest_ref.writer_epoch < record_epoch)
          throw Exception(ErrorCodes::LOGICAL_ERROR,
              "CAS namespace '{}': a precommit of manifest {} (epoch {}) is older than the epoch of its record ({})",
              ns.string(), manifestRefDebugString(op.new_binding->manifest_ref),
              op.new_binding->manifest_ref.writer_epoch, record_epoch);
  ```
  `Ledger.cpp` reaches `Formats/CasRefLogFormat.h` only transitively; include it explicitly.
  `tryClassify` (not `classify`): a malformed shape keeps failing where it fails today. Comment (two lines): the GC
  invariant is that a grant is not older than its record; one-sided because a newer manifest in an older chain is
  the safe direction; replay does not run this loop.

- [ ] **Step 10: test helpers.** In `gtest_cas_ref_ckpt.cpp:75-87` and `gtest_cas_ref_contiguous_alloc.cpp:238-250`
  `publishRef` builds `ManifestRef{1, ordinal, 1}` in a lambda that captures `[&ref, ordinal]`: read
  `const uint64_t epoch = store->liveWriterEpoch();` before `appendRefOps`, capture it, and use
  `ManifestRef{epoch, ordinal, 1}`. Leave
  direct `applyRefLogTxn` calls (`gtest_cas_ref_contiguous_alloc.cpp:354-386`) alone: they do not enter the flush.
  Test 3 keeps the one deliberately older epoch.

- [ ] **Step 11: run.** Build `build`; run `CASRefWriter*:CASRefCkpt*:CASRefContiguousAlloc*`, then full `CAS*`.
  Expected: all pass; test 3 release variant green. Every other failure that names "older than the epoch of its
  record" is a test helper appending a fixed-epoch grant on a successor mount (candidates:
  `grep -ln "appendRefOps(" src/Disks/tests/*.cpp` with `ManifestRef{1,` or `manifestRef(1,`): fix it as in step
  10 and add the file to this commit. A failure from production code means fact 3 of the spec is wrong: stop and
  report.

- [ ] **Step 12: commit.** Stage exactly the files listed above plus any helper file fixed in step 11.
  Subject: `Refuse a precommit whose build a self-remount superseded`. Body: the closure check, the ledger
  assertion (one-sided, flush only), the event.

### Task 2: A2, a log that holds a cross-epoch grant still loads

**Files:** Test: `src/Disks/tests/gtest_cas_ref_statemachine.cpp`. (The TLA comment of spec A2 is a controller step
in Task 6.)

**Interfaces:** Consumes `replay(const std::optional<RefTableSnapshot> &, std::span<const RefLogTxn>)`
(`Pool/CasRefProtocol.h:504`), `makeTxn`,
`birthOp`, `addPrecommitOp`, `manifestRef` (all in the file). Produces nothing.

- [ ] **Step 1: write test 5 (compat).** After `TrustedReplayEquivalentToLiveAppendOnValidTail` (`:1023`):
  ```cpp
  /// The flush refuses a grant older than its record; a log that already holds one must still load.
  TEST(CASRefStateMachine, TrustedReplayAcceptsACrossEpochPrecommit)
  {
      const std::vector<RefLogTxn> tail{
          makeTxn(kNs, RefTxnId{2, 1}, {birthOp(), addPrecommitOp("a", manifestRef(1, 1, 1))}),
      };
      RefTableState state;
      EXPECT_NO_THROW(state = replay(std::nullopt, tail));
      EXPECT_TRUE(state.getPrecommits().contains({"a", manifestRef(1, 1, 1)}));
  }
  ```
  If a genesis in epoch 2 is rejected for a reason other than the grant, use a tail
  `{1,1} birth`, `{1,2}` epoch seal, `{2,1}` (with `prev_epoch_seal {1,2}`) adding the precommit, as the other
  multi-epoch tails of the file do.
- [ ] **Step 2: run.** Build; `--gtest_filter='CASRefStateMachine.*'`. Expected: pass, on this commit and on
  Task 1's tree alike (it is compat). A failure means the assertion reached replay: stop and report.
- [ ] **Step 3: commit.** `git add src/Disks/tests/gtest_cas_ref_statemachine.cpp`. Subject:
  `Pin that replay loads a precommit grant across epochs`.

### Task 3: A3, a superseded build starts no namespace birth

**Files:** Modify `Pool/CasRefLedger.h`, `Pool/CasRefLedger.cpp`, `Pool/CasPool.h`, `Pool/CasPool.cpp`,
`Pool/CasPartWriteTxn.cpp`. Test: writer tests.

**Interfaces:**
- Produces (new last parameter, defaulted):
  ```cpp
  RefTxnId CasRefLedger::appendRefOps(const RootNamespace & ns, MutationScope scope,
      std::function<std::vector<RefOp>(const RefTableState &)> build_ops, RootMutationOrigin origin,
      RootMutationKind kind, bool skip_stale_precommit_sweep = false,
      std::optional<uint64_t> expected_writer_epoch = std::nullopt);
  RefTxnId Pool::appendRefOps(/* same */);
  std::shared_ptr<RefTableRuntime> CasRefLedger::acquireMutableRefTableRuntime(
      const RootNamespace & ns, std::optional<uint64_t> expected_writer_epoch = std::nullopt);
  NamespaceLifeId CasRefLedger::namespaceLife(
      const RootNamespace & ns, std::optional<uint64_t> expected_writer_epoch = std::nullopt);
  ```
  `Pool::namespaceLife` keeps its signature. The other `acquireMutableRefTableRuntime` callers
  (`Ledger.cpp:2316`, `:5182`) pass nothing.
- Consumes: `supersededMountIncarnationMessage` (Task 1), `throwAdmissionRefused` (`Ledger.cpp:2478`).

- [ ] **Step 1: write test 6 (red).**
  ```cpp
  TEST(CASRefWriterRemount, StalledFirstPrecommitStartsNoNamespaceBirth)
  {
      // backend + openPool; ns with no catalog row; bare store->beginPartWrite(info) (startBuildFor would create the row);
      // id = stageManifest({}); beforePrecommitAppend(build, remountOf(backend, store));
      // backend->clearRequestJournal() after the remount, inside the hook, so only the refused call is recorded;
      const std::optional<String> refusal = admissionRefusalOf([&] { build->precommitAdd(ns, "p", id); });
      ASSERT_TRUE(refusal.has_value());
      EXPECT_NE(refusal->find("superseded mount incarnation"), String::npos) << *refusal;
      // no catalog entry with entry.ns == ns in readCatalogForTest(backend, store->layout()).catalog.entries
      // no journal entry naming "_ckpt" for this namespace,
      // and the journal holds the refused call's catalog GET (positive control: the journal recorded the call)
  }
  ```
- [ ] **Step 2: run, expect red.** Build; filter `CASRefWriterRemount.StalledFirstPrecommitStartsNoNamespaceBirth`.
  Expected failure: the catalog holds a `Live` row for `ns` (birth ran before the closure refused).
- [ ] **Step 3: implement.** Thread the parameter: `Pool::appendRefOps` passes it through
  `mutateRefsAfterWriterCleanup` to `CasRefLedger::appendRefOps`, which passes it to
  `acquireMutableRefTableRuntime`, which passes it to `namespaceLife`. In `namespaceLife`'s cold path
  (`Ledger.cpp:5770-5785`), read `const uint64_t live_epoch = live_epoch_fn();` once, after the catalog read;
  on the branch where the name has no `Live` row, before `resolveNamespaceLife(ns, admitted_generation, live_epoch)`:
  ```cpp
  if (expected_writer_epoch && *expected_writer_epoch != live_epoch)
      throwAdmissionRefused(supersededMountIncarnationMessage(*expected_writer_epoch, live_epoch));
  ```
  Comment (two lines): a generation captured before the remount's re-arm cannot authorize the catalog write; one
  captured after it implies the new epoch is published, so the compare sees it. `PartWriteTxn::precommitAdd` and
  `PartWriteTxn::promote` pass `epoch` (with `skip_stale_precommit_sweep = false` spelled out). The resident path
  and the `Live`-row path stay unchanged.
- [ ] **Step 4: run.** Filter `CASRefWriterRemount.*:CASRefWriter*`; then full `CAS*`. Expected: test 6 passes;
  test 7 `CASRefWriterRemount.PromoteStalledAcrossARemountAfterTheStaleSweepIsRefused` (`:6739`, unchanged)
  passes, proving `promote` on an existing namespace still reaches its closure. Test 1 must still show
  `CASPrecommitRefusedSupersededBuild` +1: it reaches the cold path with a `Live` row, and a check placed before
  the row test would refuse it there with the counter unchanged.
- [ ] **Step 5: commit.** Stage the six files. Subject: `Start no namespace birth for a superseded build`.
  Body: what the check guarantees and what it does not (a birth completed under the old fence, then a remount,
  still leaves an empty `Live` row; the closure check stays the safety line).

### Task 4: A4, the writer deletes a body it provably owns alone

**Files:** Modify `Pool/CasRefLedger.cpp`, `Pool/CasRefLedger.h` (exception comment only),
`Pool/CasPartWriteTxn.cpp`, `Pool/CasPartWriteTxn.h`. Test: `src/Disks/tests/gtest_cas_ref_install_safety.cpp`,
writer tests.

**Interfaces:**
- Produces, in `Ledger.cpp`'s anonymous namespace next to `throwAdmissionRefused`:
  ```cpp
  std::exception_ptr makeAdmissionRefusedPtr(const String & reason);
  String renderGiveUpReason(const GaveUp & gave_up);   /// "the mount fence was lost", "the lease deadline ...", ...
  ```
- Produces in `Pool/CasPartWriteTxn.h`:
  `PartWriteTxn(const PartWriteTxn &) = delete; PartWriteTxn & operator=(const PartWriteTxn &) = delete;`
- Consumes: `GaveUp::Why`, `GaveUp::Source` (`Backend/CasWriteResult.h:63-73`).

- [ ] **Step 1: write test 8 (red)** in `gtest_cas_ref_install_safety.cpp`, after
  `PreAttemptRefusalDoesNotWedgeTheLane` (`:330`). Add `extern const Event CASRefAppendPreAttemptRefused;` to the
  file's `namespace ProfileEvents` block (`:51`, which declares only `CASRefNeedsRecovery`):
  ```cpp
  TEST(CASRefInstallSafety, PreAttemptRefusedPrecommitIsAbandonedWithItsBody)
  {
      // CountingBackend + openPoolFenceControlled; publishEmptyPart(store, ns, "warm") under FENCE_DEADLINE_HEALTHY_MS
      //   (warms the namespace and the lane, so the refusal below comes from the give-up arm, not catalog birth);
      // log_prefix = layout.namespaceStreamPrefix(<catalogued life of ns>) + "_log/", the life read from
      //   readCatalogForTest-equivalent catalog read, NOT fixtureLife(ns);
      // const uint64_t seed_io = backend->ioCountForKeysContaining(log_prefix); ASSERT_GT(seed_io, 0u);
      // build = beginPartWrite(ns, "part_b"); id = stageManifest({}); key = layout.manifestKey(id);
      // pre = global_counters[CASRefAppendPreAttemptRefused];
      // store->setMountDeadline(FENCE_DEADLINE_REFUSES_ATTEMPT_MS); ASSERT_TRUE(store->mayMutate());
      // EXPECT_THROW(build->precommitAdd(ns, "part_b", id), RefAdmissionRefusedException);
      EXPECT_EQ(counter_after - pre, 1u);
      EXPECT_EQ(backend->ioCountForKeysContaining(log_prefix), seed_io) << "no ref-log PUT";
      EXPECT_EQ(build->precommitState(), PartWriteTxn::PrecommitState::NotAttempted);
      // store->setMountDeadline(FENCE_DEADLINE_HEALTHY_MS); build->abandon();
      EXPECT_FALSE(manifestKeyExists(backend, key)) << "abandon removes the staged body it owns alone";
  }
  ```
- [ ] **Step 2: update test 10 (red)** `CASRefWriterRemount.RefusedStalledPrecommitLeavesNoDuty`: replace the
  `expectThrowsCodeWithMessage(... build->abandon())` with `EXPECT_NO_THROW(build->abandon())`; assert the staged
  manifest key is absent (`DB::Cas::tests::OperationForTest op(*backend); (*op).head(key, Retry::once())`, as the
  writer tests do at `:4419`), then after `build.reset()`
  `EXPECT_FALSE(store->writerCleanupDutiesPendingForTest())` and
  `EXPECT_EQ(store->minActive(), store->peekNextBuildSeq()) << "the refused build's sequence is retired"`.
- [ ] **Step 3: write test 11 (red).**
  ```cpp
  TEST(CASRefWriter, AbandonEventsNameWhatWasDone)
  ```
  One `SharedEventLog` sink (`store->setEventSink`). Four builds, each ending in one `abandon`:
  (a) `precommitAdd` durable, then `abandon`: one `PrecommitRemoved`, `BuildAbort` reason
  "removal appended, body left for GC"; (b) `Uncertain` with no binding: open with
  `attempt_timeout_ms = lease_safety_margin_ms = 100` and `setMountDeadline(100)` as the second block of
  `RefusedStalledPrecommitKeepsAnEarlierDuty` does; the refusal comes before the flush and is untyped. Assert
  `precommitState() == Uncertain`. Then set a deadline far in the future (not a remount: a remount supersedes the
  build and `abandon` throws), then `abandon`: no `PrecommitRemoved`, reason "no binding found, body left for the
  orphan sweep" (the install-safety helpers `openPoolFenceControlled`, `FENCE_DEADLINE_*` and `manifestKeyExists`
  are file-local there and not available in the writer tests); (c) no precommit: reason "no precommit attempted, staged bodies removed best-effort";
  (d) `precommitAdd` + `promote`, then `abandon`: reason "no outstanding precommit removal". Then (e) a build
  refused across a remount as in test 10: `abandon` emits one `BuildAbort` with outcome `superseded`; a second
  `abandon` is refused by `requireAlive` ("has been abandoned", `LOGICAL_ERROR`, so
  `CAS_EXPECT_DEATH({ DB::abort_on_logical_error.store(true); build->abandon(); }, "has been abandoned")`) (the
  death expectation is the check: a second pass through the superseded arm would return, not die). Match reasons
  by substring.
- [ ] **Step 4: write test 12 (compat).**
  ```cpp
  TEST(CASRefWriterRemount, SupersededBuildWithUncertainPrecommitKeepsItsBody)
  ```
  Make the first precommit `Uncertain` as the second block of `RefusedStalledPrecommitKeepsAnEarlierDuty` does
  (`setMountDeadline(100)` with a 100 ms budget), then remount
  (`remountOf(backend, store)()`), then
  `expectThrowsCodeWithMessage(DB::ErrorCodes::NETWORK_ERROR, "superseded mount incarnation", [&] { build->abandon(); })`;
  the manifest body is present; after `build.reset()` `store->writerCleanupDutiesPendingForTest()` is true.
- [ ] **Step 5: add one assertion to test 9** `CASRefInstallSafety.UncertainPrecommitThatNeverLandedStillAbandonsCleanly`
  (`:1033`): after `build->abandon()`, `EXPECT_TRUE(manifestKeyExists(backend, store->layout().manifestKey(id)))`
  with message "an untyped refusal keeps `Uncertain` and the body". Correct its comment: the refusal comes from the
  catalog write of the cold namespace birth, not the pre-attempt arm, which is now typed.
- [ ] **Step 6: run, expect red.** Build; filter
  `CASRefInstallSafety.PreAttemptRefusedPrecommitIsAbandonedWithItsBody:CASRefWriterRemount.RefusedStalledPrecommitLeavesNoDuty:CASRefWriter.AbandonEventsNameWhatWasDone:CASRefWriterRemount.SupersededBuildWithUncertainPrecommitKeepsItsBody:CASRefInstallSafety.UncertainPrecommitThatNeverLandedStillAbandonsCleanly`.
  Expected: test 8 fails (the refusal is a plain `Exception`, state `Uncertain`, body kept); test 10 fails
  (`abandon` throws); test 11 fails on the reason texts and on `superseded`; tests 9 and 12 pass.
- [ ] **Step 7: typed "nothing sent" arms** in `Ledger.cpp`, each completing its items with
  `makeAdmissionRefusedPtr(<same text>)` instead of `makeCasWriteRetryLaterExceptionPtr(<same text>)`:
  - `commitRefChunk`, give-up with `!gave_up->sent_any` (`:4704-4732`): the message gains
    `renderGiveUpReason(*gave_up)` (for `Why::Deadline` it names `deadline_source`, `lease` or `policy`; render
    every `Why` value). Comment (two lines): all survivors of a chunk share one encoded object and one create,
    so `sent_any` is false for each of them.
  - `commitRefChunk`, superseded before id allocation (`:4247-4253`).
  - `flushRefBatch`, preceding chunk did not commit (`:3928-3932`).
  Leave untyped, on purpose: the `Refused` arm (`:4660`), the gates at `:3663-3683` and `:3746-3752`, every wedge.
  Update the `RefAdmissionRefusedException` comment (`Pool/CasRefLedger.h:43-45`) to list the throwers in words:
  closed positive admission, a superseded build, an append refused before any request was sent.
- [ ] **Step 8: copy operations.** Add the two `= delete` lines in `PartWriteTxn` with a one-line comment: the
  intent fields are restored in place and the object owns `staged_manifests`.
- [ ] **Step 9: `abandon` superseded arm.** In `PartWriteTxn::abandon` (`Txn.cpp:1191`), after the cancelled arm
  and before `requireAlive`:
  ```cpp
  if (alive && precommit_state == PrecommitState::NotAttempted && epoch != store->liveWriterEpoch())
  {
      alive = false;
      store->retireBuildSeq(build_seq);
      cleanupStagedManifestDebrisBestEffort();
      // emit BuildAbort, outcome "superseded", reason "no precommit attempted, staged bodies removed best-effort",
      // inside try/catch as the cancelled arm does
      return;
  }
  ```
  `precommit_state` stays `NotAttempted`, so `cleanupStagedManifestDebrisBestEffort` skips nothing and the
  destructor retires the sequence again (idempotent). Comment (two lines): no grant exists and none can be made
  for this build; the sweep may delete the same key concurrently and both sides use a conditional remove.
- [ ] **Step 10: event texts.** The removal closure in `abandon` (`Txn.cpp:1256-1270`) reports whether it returned
  an op through a `std::shared_ptr<std::atomic<bool>>` captured by value (the closure's by-value convention).
  `PrecommitRemoved` is emitted only when it is true. The `BuildAbort` reason of the normal path takes one of the
  four texts of step 3, chosen from the state at entry and that flag. None claims a delete it did not observe.
- [ ] **Step 11: check the earlier-duty test.** Run
  `CASRefWriterRemount.RefusedStalledPrecommitKeepsAnEarlierDuty`: its second block needs the first precommit to
  stay `Uncertain`. If its refusal now comes from a typed arm (state `NotAttempted`), the setup reaches a typed arm
  and must move to an untyped one (the fence check in `namespaceLife`, before the flush); stop and report before
  changing it. Tests 11 (b) and 12 copy that setup and get the same check.
- [ ] **Step 12: run.** Filters of step 6, then full `CAS*`. Expected: all pass.
- [ ] **Step 13: commit.** Stage the six files. Subject:
  `Delete the staged manifests of a build whose precommit was not sent`. Body: the rule (only a refusal whose
  contract is "certainly not submitted" restores the earlier intent; removal only from the build's own list and
  only from `NotAttempted`), and the sites that stay `Uncertain`.

### Task 5: A5, the stale-precommit sweep stays on its runtime; a test for the remount handover

**Files:** Modify `Pool/CasRefLedger.cpp`, `Pool/CasRefLedger.h`, `Pool/CasPool.h`. Test: writer tests.

**Interfaces:**
- Produces (names are the builder's; these are proposals):
  ```cpp
  void CasRefLedger::setStalePrecommitSweepChunkHookForTest(std::function<void()> hook);
  void CasRefLedger::setEpochOpenBeforeEpochReadHookForTest(std::function<void()> hook);
  void Pool::setStalePrecommitSweepChunkHookForTest(std::function<void()> hook);     /// forwards
  void Pool::setEpochOpenBeforeEpochReadHookForTest(std::function<void()> hook);     /// forwards
  ```
- Consumes: `CasRefLedger::appendRefOpsOnRuntime` (`Pool/CasRefLedger.h:1071`), `PoolConfig::remount_epoch_published_hook_for_test`
  (`Pool/CasPool.h:285`).

- [ ] **Step 1: hooks.** Add both hooks: the first in `sweepStalePrecommitsNow` after `if (chunk.empty()) return;`
  and before the append (`Ledger.cpp:5552`); the second in `ensureEpochOpenForAppend` immediately before
  `const uint64_t live_epoch = live_epoch_fn();` (`Ledger.cpp:3268`). Members follow the existing
  `append_after_runtime_capture_hook_for_test` pattern; empty in production.
- [ ] **Step 2: write test 13 (red).**
  ```cpp
  TEST(CASRefWriterStalePrecommitSweep, RemountDuringTheSweepEndsIt)
  ```
  Setup as `SweepsOnlyStaleEpochPrecommitsKeepsCurrentEpoch` (`:4035`): a predecessor leaves dangling precommits,
  the successor opens (fake boot clock). On the successor: the chunk hook counts its firings; on the 1st it runs
  `remountOf(backend, successor)()` (fence-out, `tryRemountOnce`); on the 4th it calls `ADD_FAILURE()` and throws
  `std::runtime_error("sweep looped")` to end the loop. After the remount it also arms
  `setAppendAfterRuntimeCaptureHookForTest` to count name-based appends. The triggering mutation is a fresh
  build's `precommitAdd` on `ns`.
  Asserts: the mutation fails with retry-later (`NETWORK_ERROR`, not `std::runtime_error`); the chunk hook fired
  once; the name-based append counter stayed 0 after the remount (the old sweep submitted no item to the
  successor runtime).
- [ ] **Step 3: run, expect red.** Expected: the hook fires a 4th time ("sweep looped"). If it does not, fact 8 of
  the spec is wrong: stop and report, do not continue the task.
- [ ] **Step 4: implement.** In `sweepStalePrecommitsNow`, replace `appendRefOps(ns, MutationScope::wholeShard(), ...)`
  with `appendRefOpsOnRuntime(ns, rt, MutationScope::wholeShard(), <same closure>, RootMutationOrigin::Writer,
  RootMutationKind::ReclaimPrecommit, /*skip_stale_precommit_sweep=*/true, /*terminal_removal_authorized=*/false)`.
  Comment (two lines): the sweep measures progress on `rt->state`, so it must append to `rt`; a superseded `rt`
  fails at the flush gate with retry-later and the successor runs its own sweep. `terminal_removal_authorized`
  must stay `false`: `true` would let the sweep append on a namespace under removal. Update the comment on
  `appendRefOpsOnRuntime` (`Pool/CasRefLedger.h:1066-1070`) to name both users: namespace removal after its
  catalog transition, and the stale-precommit sweep of the runtime it scanned.
- [ ] **Step 5: write test 14 (compat).**
  ```cpp
  TEST(CASRefWriterRemount, AdmittedFlushAtARemountStartRetriesLater)
  ```
  Open the pool with `PoolConfig::remount_epoch_published_hook_for_test` set (use the file's `openPoolWithConfig`).
  `publishEmptyPart(store, ns, "a")`. Arm the epoch-read hook (first firing only): it signals "parked" and waits
  for "release" (10 s bound). Thread A: `store->dropRef(ns, "a")`. When parked, the main thread runs
  `remountOf(backend, store)()`; the remount hook (fires after `setLiveWriterEpoch`, before
  `quiesceRefTablesForRemount`) signals "release" and waits (10 s bound) until thread A's call returned.
  Asserts: thread A got retry-later (`NETWORK_ERROR`); `CASRefAppendSealRejected` unchanged; `resolveRef(ns, "a")`
  still set after the remount.
- [ ] **Step 6: run.** Filter `CASRefWriterStalePrecommitSweep.*:CASRefWriterRemount.*`; then full `CAS*`.
  Expected: all pass.
- [ ] **Step 7: commit.** Stage the three source files and the writer tests. Subject:
  `Keep the stale-precommit sweep on the runtime it scanned`.

### Task 6: PR A gates and PR text (controller)

- [ ] Release: `CAS*` in `build` on the branch tip, log with `NINJA_EXIT` and `GTEST_EXIT`. Expected: baseline of
  Task 0 plus the new tests, no failure.
- [ ] ASan + UBSan: build `unit_tests_dbms` in `build_asan`, run `CAS*`. Expected: same count, no sanitizer
  report, no death outside `*DeathTest` suites.
- [ ] Fast test configuration: build `build_fast` (the touched objects compile).
- [ ] `python3 ci/jobs/check_style.py` from the worktree root. Expected: no finding in touched files.
- [ ] Stateless tests: the spec names none. None are run.
- [ ] TLA comment (spec A2), in the `master` worktree on branch `cas-gc-rebuild`, not in the PR branch: add a
  comment line above `OpIssue` at `docs/superpowers/models/CaGcRootLocalPartManifestCore.tla:251` naming the two
  code sites: the precommit closure in `PartWriteTxn::precommitAdd` (equality, retry-later) and the assertion in
  `CasRefLedger::flushRefBatch` (one-sided). No model change. Commit that one file alone, subject
  `TLA: name the code sites of the grant epoch check`.
- [ ] `git log --oneline BASE..HEAD` shows exactly five commits A1-A5 in order; `git status` clean apart from
  build dirs.
- [ ] PR text, from `.github/PULL_REQUEST_TEMPLATE.md`: first paragraph says a build superseded by a self-remount
  can no longer grant its manifest, start a namespace birth, or keep the body it staged. Category `Bug Fix`.
  Tick the CAS regression job. Link the new PR B once it exists with `Related:`.
- [ ] **With the owner's word only:** force-push the tip to `work/antalya-26.8/cas-gc-orphan-sweep-premise`
  (`git push --force-with-lease=work/antalya-26.8/cas-gc-orphan-sweep-premise:6b746bd9b38f altinity HEAD:work/antalya-26.8/cas-gc-orphan-sweep-premise`),
  then retitle PR 3011 (`Refuse a CAS precommit whose build a self-remount superseded`) and replace its body.

**PR A ends here: branch tip X (the A5 commit on `fix/antalya-26.8/cas-precommit-superseded-build`) is what PR 3011 is force-pushed to.**

---

## PR B: sweep (new PR, category Performance Improvement, branch starts at X)

Controller, before Task 7: `git -C /home/mfilimonov/workspace/ClickHouse/cas-pr3011-rework switch -c work/antalya-26.8/cas-gc-orphan-sweep-premise-first X`.
The build dirs are reused.

### Task 7: B1, skip the view for a missing coverage row and rule 1 only (code and red tests)

**Files:** Modify `Gc/CasOrphanManifestSweep.cpp`, `Gc/CasOrphanManifestSweep.h`, `Gc/CasGc.cpp`. Test:
`src/Disks/tests/gtest_cas_orphan_sweep_requests.cpp`, `src/Disks/tests/gtest_cas_sweep_deletion_premise.cpp`.

**Interfaces:**
- Produces:
  ```cpp
  std::optional<RefCoverage> coverageOf(const std::optional<CasFoldSeal> & seal, const CatalogEntry * catalog_entry);
  struct ManifestSweepResult
  {
      /* ... */
      /// Floor-eligible keys of a catalogued namespace refused before a view existed for it on this page.
      /// They may be live parts, so they are not `retained_*`; both are part of `skipped`.
      uint64_t skipped_no_coverage = 0;      /// no coverage row in the adopted seal
      uint64_t skipped_unfolded_epoch = 0;   /// rule 1: the cursor is not in a later epoch
  };
  ```
  `retained_before_view` and `namespaceFoldView` (declaration `Gc/CasOrphanManifestSweep.h:106-109`, definition
  `Sweep.cpp:411-419`) are removed.
- Consumes: `manifestDeletionPremise(view, key, &reason, &retain_class)`, `SweepRetainClass`.

- [ ] **Step 1: cherry-pick without committing.** `git cherry-pick -n 3208f663f71a`. A dry run applies it to the
  26.8 files with offsets only. If there are conflicts in `gtest_cas_orphan_sweep_requests.cpp` (PR 3000's 5 lines
  of `GcRoundsOverAQuietGenerationThreeNamespaceWasteFewReads`), `Gc.cpp` or `garbage-collection.md`, take the
  `antalya-26.8` side for every PR 3000 line and keep PR 3011's own hunks. Do not stack on PR 3000. Then
  `git restore --staged --worktree docs/en/antalya/cas/architecture/garbage-collection.md`: Task 9 writes that
  paragraph.
- [ ] **Step 2: migrate and write the red tests** (B2 numbers; on `3208f663f71a` each fails or does not compile):
  - Test 1 `CASSweepDeletionPremise.DistinctRetainReasonsLandInDistinctCounters` (`:511`): namespace budget 2, a
    third namespace beyond it; assert `retained_hold == 1` for the held namespace (it now reaches its view) and
    `retained_work_budget` counts the third's keys; drop the `retained_before_view` line (`:551`). Also
    `retained_hold` 0 → 1, `sweep_namespaces_used` 1 → 2, the rollup `top.first` → `Hold` (three classes tie at
    one and the tie resolves by enum order), and its comment ("two classes tie").
  - Test 2: `CASOrphanSweepRequests.FloorIsReadOncePerNamespacePerPage`, `RetainedKeysCostNoBodyRead`,
    `MountVanishingMidPageKeepsTheDecisionsOfTheFloorAsRead` (`:307`, `:338`, `:404`):
    `skipped_no_coverage == 24`, `skipped_unfolded_epoch == 0`, `retained_no_coverage == 0`, no ref-log `GET`; the
    absent-floor control (`:330`) asserts both `skipped_*` at 0.
  - Test 2a (new) `CASSweepDeletionPremise.AbsentClassifiedCoverageStillBuildsTheView`: a catalogued namespace whose
    adopted coverage row has `classification == CoverageClass::Absent`; one floor-eligible key; assert the view
    was built (`sweep_namespaces_used == 1`, a `_ckpt` read) and both `skipped_*` are 0.
  - Test 2b (new) `CASSweepDeletionPremise.UncoveredNamespaceDoesNotHideAHold`: run through `Gc` with
    `ScopedLogCapture capture("CasGc", "information")` as `TheRetentionSummaryAndPhaseRowCountTheWorkBudgetClass`
    (`:361`) does. Namespace U with no coverage row and 10 floor-eligible keys; namespace H held, one unowned key.
    Assert the line is written once, names `'hold'`, and its tail carries `skipped_no_coverage 10`. Second case,
    fresh pool with U alone: no retention line. Seed H's hold as test 1 does
    (`seedCursorAt(..., RefHold{...})`, `gtest_cas_sweep_deletion_premise.cpp:62`); the round's sweep reads the
    seal adopted before it.
  - Test 2c `CASSweepDeletionPremise.ConsecutiveRoundsSurviveAnOrphanOfAnEmptyRefStream` (`:325-356`): per-round
    rows, round 1 `skipped_no_coverage == 1`, rounds 2 and 3 `skipped_unfolded_epoch == 1`; remove the sum over
    `retained_before_view`; the final direct-page assertion (`:356`) becomes `skipped_unfolded_epoch == 1`.
  - Test 6 `CASOrphanSweepRequests.CurrentEpochPageBuildsNoProtectionView` (`:761`):
    `skipped_unfolded_epoch == kListed` (the floor-eligible keys); `next_cursor` empty (the page wraps).
  - Test 8: `CASSweepDeletionPremise.NamespaceRefusedBeforeTheViewSpendsNoBudget` (`:897`) and the direct-page
    assertion at `gtest_cas_sweep_deletion_premise.cpp:313`: `skipped_unfolded_epoch == 1`.
    `UncataloguedNamespaceIsChargedTheBudgetAtItsFirstKey` (`:927`) and
    `CASOrphanSweepRequests.OlderEpochKeyBuildsTheViewOnce` (`:793`): both `skipped_*` == 0. After this step
    `grep -n retained_before_view src/Disks/tests/` is empty.
  - Test 10: `PageOutcome` and `outcomeOf` (`gtest_cas_orphan_sweep_requests.cpp:429-445`) carry both
    `skipped_*`; the width comparison that uses them (`:502-542`) seeds a namespace with no coverage row and a
    namespace of the cursor's epoch, and asserts each counter positive in both runs.
  - Test 11: `CASSweepDeletionPremise.TheRetentionSummaryAndPhaseRowCountTheWorkBudgetClass` asserts the phase row
    has `skipped_no_coverage` and `skipped_unfolded_epoch` (0 here) instead of `retained_before_view`, and the
    captured line ends with `skipped 3, skipped_no_coverage 0, skipped_unfolded_epoch 0` (adapt the `skipped`
    value to what the test produces). New case
    `CASSweepDeletionPremise.TheRetentionSummaryIsNotWrittenForSkippedCountsAlone`: one round whose page has only
    `skipped_*` counts writes no retention line.
- [ ] **Step 3: run, expect red.** Build fails until step 4 (the fields do not exist): that is the red for the
  migrated tests. Tests 1, 2a and 2b are behavioural: after step 4 compiles, confirm red by temporarily restoring
  the cherry-picked condition (every refusal before the view); 1 fails on `retained_hold`, 2a on the view, 2b on
  the top reason. Restore.
- [ ] **Step 4: implement** in `planManifestCursorPage` (`Sweep.cpp:812-836`):
  - Keep the guard `catalog_entry && !active_by_ns.contains(ns)`.
  - Call the premise with `&retain_class`. Retain before the view only when `!view_it->second.coverage`
    (count `skipped_no_coverage`) or `retain_class == SweepRetainClass::UnconsumedSeal` (count
    `skipped_unfolded_epoch`); `++result.skipped`; `decided_through = listed.key`; `continue`. A coverage row
    classified `Absent` also reports `NoCoverage` (`Sweep.cpp:493-496`) and is not a shortcut: test
    `view.coverage`, not the class. Every other outcome, a pass included, falls through to the unchanged path.
  - Logging: one `LOG_DEBUG` per namespace per page at its first refused key, with the reason text
    (a page-local `std::unordered_set<String>` of logged namespaces).
  - `coverageOf` takes the `CatalogEntry *`: the page passes `catalog_entry` (`:813`), `activeManifestKeys` passes
    `&catalog_entry` (`:390`), `sweepNamespace` computes `catalog_entry` before its coverage (`:592-593`). A null
    or `Creating` entry gives `nullopt`, as today.
  - Delete `namespaceFoldView`.
  - Comments: the new block states the delete-direction argument in two lines (an early exit only retains; a
    deleted key went through view, active-set skip, full premise and floor). `manifestDeletionPremise`'s header
    (`Gc/CasOrphanManifestSweep.h:83-103`): "ONE predicate both sweep paths call" becomes "The predicate every sweep
    path calls"; add that a caller may pass a view without `tail_removal_targets` and may then act only on a
    refusal. The comment above `ManifestSweepResult` (`:118-125`) no longer says the `retained_*` counters are the
    only report of the page. `sweepNamespace` (`Sweep.cpp:576`) gets one line: it builds its view first because it
    serves one namespace, for `Tools/CasDecommission.cpp:453`.
  - `Gc.cpp`, the `orphan_sweep` phase row in `Gc::runRegularRound` (26.8: next to
    `t.metric("retained_work_budget", ...)`): `skipped_no_coverage` and `skipped_unfolded_epoch` replace
    `retained_before_view`. Comment: a row with `deleted` and every `retained_*` at zero means nothing was retained
    by the premise after a view; the `skipped_*` keys may still be positive.
  - `Gc::reportSweepRetention`: append `", skipped_no_coverage {}, skipped_unfolded_epoch {}"` after `skipped {}`.
    The two counts do not enter `topRetainReason` and do not trigger the line.
- [ ] **Step 5: run.** Filter `CASSweepDeletionPremise.*:CASOrphanSweepRequests.*`, then full `CAS*`. Expected: all
  pass.
- [ ] **Step 6: commit.** Stage the five files. Subject:
  `Skip the CAS sweep view only for missing coverage or an unfolded epoch`. Body: the two conditions, the two
  counters and why they are not `retained_*`, the budget effect (a namespace refused before the view spends no
  slot).

### Task 8: B2 compat tests

**Files:** Test: `src/Disks/tests/gtest_cas_orphan_sweep_requests.cpp`, `src/Disks/tests/gtest_cas_sweep_deletion_premise.cpp`.

**Interfaces:** Consumes `SweepReadHookBackend` (`src/Disks/tests/cas_sweep_test_support.h:14`),
`seedFoldCursorForTest` (`cas_test_helpers.h:1553`), `CurrentEpochFixture` (`gtest_cas_orphan_sweep_requests.cpp:706`).
Seeding code is the builder's.

- [ ] **Step 1: write the tests.** Each is green on Task 7's tree; each pins behaviour B1 must not change.
  - Test 3 `CASSweepDeletionPremise.TailRemovalTargetIsRetainedOnThePagePath`: a tail record above the cursor names
    an older-epoch unowned manifest as a removal target; the page does not nominate it. The class is asserted on
    `manifestDeletionPremise` directly (`retain_class == TailRemoval`): the page skips active-set keys first, so
    `retained_tail_removal` cannot rise there. Comment says so in one line.
  - Test 4 `CASOrphanSweepRequests.OwnedOlderEpochKeysSurviveTheView`: own seeding, not `CurrentEpochFixture`.
    Owner chain in epoch 1, cursor in epoch 2 (`seedFoldCursorForTest(..., RefTxnId{2, 1})`), three owned epoch-1
    keys and one unowned. Assert: one nomination, the unowned key; `sweep_namespaces_used == 1`.
  - Test 5 `CASOrphanSweepRequests.HoldArrivingAtTheResampleRetains`: `SweepReadHookBackend` swaps the adopted
    seal to one whose coverage holds the namespace at the resample inside `activeManifestKeys`; the key is of an
    older epoch so it reaches the view. Assert `retained_hold == 1` and no nomination.
  - Test 7 `CASOrphanSweepRequests.SecondPageOfCurrentEpochKeysBuildsNoView`: `CurrentEpochFixture`, list limit
    splitting it in two pages. Assert `listed > 0` on both pages, no ref-log `GET` on either page, and the first
    page's `next_cursor` equals its last listed key.
  - Test 9 `CASOrphanSweepRequests.RoundsOverOneEpochWalkNoChain`: GC lease established, then
    `seedFoldCursorForTest` with a cursor in the keys' epoch; three rounds, the clock advanced by
    `orphan_manifest_sweep_interval_sec` before each. Assert in every round `listed > 0` and zero ref-log `GET`s
    by the sweep. `GcRoundsOverAQuietGenerationThreeNamespaceWasteFewReads` keeps its bounds unchanged.
    Attribute by key: a protection view replays the chain from its head, the fold reads from its cursor. Seed the
    cursor past the chain's first record and assert zero `GET`s of that first record's key
    (`layout.refLogKey(life, RefTxnId{E, 1})`) over the three rounds, plus a positive control that the fold ran (a
    `GET` of the key after the cursor). This is the technique of
    `GcRoundsOverAQuietGenerationThreeNamespaceWasteFewReads` ("the fold reads the head once; any further read of
    it is a sweep walk").
- [ ] **Step 2: run.** Build; filter the five tests, then full `CAS*`. Expected: all pass. A red here is a B1 defect:
  report it, do not loosen the test.
- [ ] **Step 3: commit.** Stage the two test files. Subject: `Pin the CAS sweep paths that still build the view`.

### Task 9: B3 docs

**Files:** Modify `docs/en/antalya/cas/architecture/manifests-and-refs.md`,
`docs/en/antalya/cas/architecture/garbage-collection.md`.

- [ ] **Step 1: flowchart** (`manifests-and-refs.md:118-150`): between `ROW -->|yes|` and `C`, insert a decision
  `PRE{"pre-view check<br/>on the adopted seal"}`; `PRE -->|"no coverage row, or folded and not held<br/>with the cursor not in a later epoch"| SKIP2`;
  `PRE -->|"otherwise"| C`. No `;` in node text. Below the diagram, one sentence: a namespace whose keys are all
  refused at that check gets no view and spends no slot of `gc_round_sweep_namespace_budget`.
- [ ] **Step 2: phase metrics** (`garbage-collection.md`, the `orphan_sweep` metric list; find by
  `retained_work_budget`): add, after the `retained_work_budget` item, a paragraph: `skipped_no_coverage` and `skipped_unfolded_epoch`
  count floor-eligible keys of a catalogued namespace refused before a view existed for it on that page, for a
  missing coverage row and because the namespace's fold cursor is not yet in a later epoch than the build. Both
  include live parts and are part of `skipped`. `skipped_unfolded_epoch` depends on page order: after an older key
  builds the view, live keys of the same epoch are skipped as protected and unowned ones count in
  `retained_unconsumed_seal`. The retention log line carries both counts at its end and is not written for them
  alone.
- [ ] **Step 3: check.** Every header touched keeps its `{#anchor}`; the edited mermaid block contains no `;`
  (grep the block's lines) and every edge label is one quoted string.
- [ ] **Step 4: commit.** Stage the two files. Subject: `Document the CAS sweep checks made before the view`.

### Task 10: PR B gates and PR text (controller)

- [ ] Release `CAS*`, ASan + UBSan `CAS*`, `build_fast`, `ci/jobs/check_style.py`, as in Task 6, on the tip of
  `work/antalya-26.8/cas-gc-orphan-sweep-premise-first`. Stateless tests: the spec names none.
- [ ] `git log --oneline X..HEAD` shows the three PR B commits.
- [ ] PR text (template; category `Performance Improvement`; CAS regression job ticked). Changelog entry states
  the two conditions: the catalogued namespace has no coverage row yet; or its coverage is `Folded` or
  `Unchanged`, not held, and every floor-eligible key of it on the page is of the cursor's epoch or later. Say
  that until PR 3011 merges the branch also carries its five commits. `Related:` PR 3011.
- [ ] **With the owner's word only:** push the branch and open PR B as a draft against `antalya-26.8`. It leaves
  draft only after Task 11. After PR 3011 merges, merge `antalya-26.8` into PR B's branch (no rebase).

### Task 11: B3 measurement (controller)

Not an implementer step: it needs S3 credentials, docker and two binaries. Credentials are never printed.

- [ ] **Bench change** on branch `cas-gc-rebuild` in the `master` worktree, file
  `utils/ca-soak/gc-bench/drainbench.py`: a `--restart` step (`docker restart` of the servers and a wait for a GC
  leader, as `utils/ca-soak/gc-bench/bigpool.py:246-266`), and a query that takes wall samples
  (`trace_type = 'Real'`, 20 Hz) of the GC leader thread inside the measured round's `fold_reduce` window from
  `system.cas_gc_log`, with full stacks, and reports the share containing `walkRefChain` under the sweep page.
  `gcstacks.sh` merges rounds and truncates stacks, so it is not used. Commit the bench file alone.
- [ ] **Runs:** S3, the PR 3011 drain (795 parts, `cas_gc_io_concurrency` set to 48 on both binaries; 26.8's default
  is 16), base X (the PR A tip) against the PR B tip (open point 21), two runs each, three cases: (1) load with GC stopped, then drain; (2) load, one GC round, then
  drain; (3) load, restart, one `INSERT` per table, one GC round, then drain.
- [ ] **Rules:** rounds matched, not picked by outcome (a measured round has the sweep due per
  `Gc/CasOrphanManifestSweepSchedule.cpp:18-31` and `listed > 0`; the same round of the same case on both
  binaries; an all-zero row is kept). Record per measured round on both binaries: target namespaces, the page's
  input cursor, floor-eligible key count, each target's coverage row and adopted cursor. Per run: seconds of each
  round's `fold_reduce`; `listed`, `skipped`, the `retained_*` classes and on the branch the two `skipped_*` (base:
  "not available"). A saving is attributed to a shortcut only when that shortcut's counter is positive in that
  round; a page with both, or with keys that reached the view, is "mixed". Case 3 is expected to show none.
- [ ] **Report** in the PR B description: saving per case with the class that produced it, and the `walkRefChain`
  share on both binaries. Then, with the owner's word, take PR B out of draft.

### Where the spec's dispositions land

Not a task. Each disposition of the spec is carried by the step named here:

| Disposition | Where |
|---|---|
| Invariant enforced in one closure | Task 1 step 9 |
| Refused first precommit leaves an empty namespace | Task 3 (narrowed); rest in Task 12, CAS-379 |
| Second `precommitAdd` rollback unreachable in production | unchanged; Task 12, CAS-196 |
| `retained_tail_removal` cannot rise on the page path | Task 8 test 3 comment; Task 12, CAS-358 |
| Keys refused before the view mix unowned bodies and live parts | Task 9 docs; Task 12, CAS-626 |
| Sweep diagnostics for a fully refused namespace arrive later | Task 7 commit body (risk "detection moved") |
| `skipped_unfolded_epoch` depends on page order | Task 9 step 2 |
| A namespace without a coverage row leaves the log line | Task 7 (counter in the phase row and the line's tail) |
| No ProfileEvent or `cas_log` row for the writer refusal | Task 1 step 7 (event); Task 4 step 9 (`BuildAbort` `superseded`) |

### Task 12: backlog updates (owner, not implementers)

Implementers do not edit the backlog. Backlog edits need the owner's word; they are made through the `backlog` CLI
when the PRs merge. No task is created. The edits to propose:

| Task | Edit |
|---|---|
| CAS-391 | criteria 1, 2, 3 (first half) and 4 done by PR 3011; open for the `cas-fsck` check. Note: the writer check is equality with retry; the ledger assertion is one-sided (`>=`). |
| CAS-379 | notes: remount form closed for `precommitAdd`; `promote` safe by its owner guard; pre-birth check added, and it does not cover a birth completed under the old fence followed by a remount, nor a build cancelled by `DROP`; criterion 2 open. |
| CAS-624 | Done by PR 3011. Note the refusal sites that stay `Uncertain`: the `Refused` arm, the fence and supersession gates of `flushRefBatch` (top of flush and before the carve), every wedge. |
| CAS-548 | Done by PR 3011. |
| CAS-350 | note: test `AdmittedFlushAtARemountStartRetriesLater` added; criterion 3 (reacquire path) open. |
| CAS-196 | note: PR 3011 keeps the second-call restore; criterion 2 needs the "slot used" state; `ARefusedSecondPrecommitKeepsTheDurableDuty` becomes "second call refused" once the guard exists. |
| CAS-515 | note: a build cancelled by `DROP` is one more source of an empty `Live` row. |
| CAS-358 | note: PR B removes the view build for uncovered and rule-1-refused namespaces; the snapshot owner view stays open; `retained_tail_removal` cannot rise on the page path. |
| CAS-626 | note: keys refused before the view count in `skipped_*` together with live parts; after an older key builds the view, unowned ones still reach `retained_unconsumed_seal`. |
| CAS-533 | note: PR B does not hand the fold's live set to the sweep. |

## Open points and decisions taken

1. **Number of commits in PR 3011.** The brief says three; GitHub shows four, two of them PR 3000's
   (`3d9fdb790ea2`, `c0713b1de97c`). Decided: the table in "What happens to the commits of PR 3011". Cost if
   wrong: none in code.
2. **PR B is stacked on PR A.** The spec bases PR B on `antalya-26.8`; the owner fixed "built on top of the updated
   PR 3011 commits"; the project `CLAUDE.md` forbids stacked PRs, meaning PRs whose GitHub base is a feature
   branch. Decided: the branch starts at X but the PR targets `antalya-26.8`, so CI runs; its diff carries PR A's
   commits until PR 3011 merges, then `antalya-26.8` is merged in. Cost if wrong: retarget, or recreate the branch
   from `antalya-26.8` by cherry-picking the three PR B commits.
3. **Where the shared message lives.** A1 says "one static helper in `Txn.cpp`"; A3 says the ledger throws "the A1
   message", and `Ledger.cpp` cannot see a static of `Txn.cpp`. Decided: one free function declared in
   `Pool/CasRefLedger.h` beside `RefAdmissionRefusedException`, from Task 1 on. Cost if wrong: move one function.
4. **Text of the merged message.** `requireAlive` said "fenced out and self-remounted", the closure "self-remounted
   before its precommit was appended". Decided: one text containing "superseded mount incarnation"; the test
   constant `kSupersededPrecommit` matches that. No other test or doc matches either old text (grepped).
5. **Test 4 is not red against the cherry-pick.** The PR 3011 closure already checks the epoch before the re-add
   arm. Decided: red is shown by a scratch reorder (Task 1 step 5), never committed. Same for tests 1 and 2,
   whose red was shown in PR 3011; they are not re-proved.
6. **Ledger assertion shape test.** The spec says "every op whose shape is `AddPrecommit`". Decided:
   `tryClassifyOwnerTransitionShape`, so an op that does not classify fails later where it fails today, not as a
   `CORRUPTED_DATA` from the new code. `nextRefSlot` is computed once per item from `working` and `life_epoch`
   (`flushRefBatch` locals, `Ledger.cpp:3728-3733`).
7. **Test helpers beyond the two files.** The spec names `gtest_cas_ref_ckpt.cpp` and
   `gtest_cas_ref_contiguous_alloc.cpp`; 14 test files call `appendRefOps`, several with `ManifestRef{1, ...}`. Raw
   seeds (`appendRefLogSeed`, `publishAt`, `applyRefLogTxn`) do not enter the flush. Decided: fix the two named
   files, then let the `CAS*` run name the rest (Task 1 step 11). Cost if wrong: one more helper per red.
8. **A second `abandon` (test 11).** After the superseded arm `alive` is false, so a second `abandon` reaches
   `requireAlive`, which throws `LOGICAL_ERROR` "has been abandoned". The spec asks that it "does not clean or emit
   again" without saying how it ends. Decided: keep that existing behaviour and assert it as a death test; the
   death expectation is the check, since a second pass through the superseded arm would return. Not decided: making a repeated `abandon` a no-op (a behaviour change for every
   build). Cost if wrong: a small change in `abandon` and in the test.
9. **State after the superseded arm.** The cancelled arm sets `Settled` before its cleanup; the superseded arm
   keeps `NotAttempted`; `Settled` would behave the same, because the restored `precommit_manifest` names no staged
   id. Decided: leave `NotAttempted`; the
   destructor then retires the sequence again, which is idempotent.
10. **The A4 typed give-up may change an existing setup.** `RefusedStalledPrecommitKeepsAnEarlierDuty` (second
    block) needs an `Uncertain` first precommit from a short mount deadline. If that refusal now comes from the
    typed give-up arm, its state becomes `NotAttempted`. Decided: check in Task 4 step 11 and stop if it changed;
    the likely source is the fence check in `namespaceLife`, before the flush. Tests 11 (b) and 12 copy the same
    setup and have the same check.
11. **How the abandon closure reports an op.** Left to the builder by the spec. Proposed: a
    `std::shared_ptr<std::atomic<bool>>` captured by value, matching the closure's capture convention.
12. **Test 13 detection.** The spec says "the old sweep submits no item to the successor runtime". Decided:
    count `setAppendAfterRuntimeCaptureHookForTest` firings after the remount (the sweep no longer uses the
    name-based path); the 4th chunk-hook firing throws to end a loop on the unfixed code.
13. **Test 14 timing.** "New epoch published while the old runtime is attached" maps to
    `PoolConfig::remount_epoch_published_hook_for_test`, which runs after `setLiveWriterEpoch` and before
    `quiesceRefTablesForRemount`. The parked flush is released there, reads the new epoch, and fails the
    `may_mutate` gate (fence still lost). Cost if wrong: the test passes for the supersession gate instead; both are
    retry-later, so it still pins "no seal rejection".
14. **Test 2a/2b/11 names.** The spec names 2a and 2b; the "one new case" of test 11 is named
    `TheRetentionSummaryIsNotWrittenForSkippedCountsAlone`. The exact tail text of the retention line is the
    builder's per the spec; the plan fixes `skipped_no_coverage {}, skipped_unfolded_epoch {}` so tests can match it.
15. **Split of B1 into commits** (left to the builder): code with the red tests (the migrated tests cannot compile
    without the new fields), compat tests, docs. Three commits.
16. **Stateless tests in the gate tasks.** The brief asks for "the stateless tests the spec names"; the spec's
    Gates name none. Decided: none are run.
17. **Measurement tooling lives outside the PR branch.** `utils/ca-soak/gc-bench/` exists only on
    `cas-gc-rebuild`. Decided: the bench change is a controller commit there (Task 11), not part of PR B.
18. **PR 3011's head branch name** (`work/antalya-26.8/cas-gc-orphan-sweep-premise`) will carry the writer fix.
    The spec's PR A branch name is used locally only. Renaming the head of an open PR needs a new PR; not done.
19. **Spec line references that drifted:** `quiesceRefTablesForRemount` starts at `Ledger.cpp:2210` (spec
    2250-2259 is inside it); `CasRefLedger::appendRefOps` is at `:2437`; `promote`'s owner guard is at
    `Txn.cpp:1019`, not `:967` (the closure starts there); `outcomeOf` is at `gtest_cas_orphan_sweep_requests.cpp:438`;
    in `antalya-26.8`, `reportSweepRetention` is at `Gc.cpp:4801` and the phase row at `:1709`.
20. **Test 2 thread assertion.** Spec A1 says "the closure records its thread id"; the production closure has no
    hook. Decided: asserted through the `Queued` follower hook (it fires on the stale caller's thread) and the
    leader's thread id recorded in the pre-carve hook. Cost if wrong: one test-only hook in `precommitAdd`'s
    closure.
21. **Measurement base and settings.** The spec says "base `antalya-26.8` against the branch". The PR B tip
    contains PR A, and PR B's description must show PR B's own effect. Decided: compare X (the PR A tip) with the
    PR B tip, and set `cas_gc_io_concurrency` to 48 on both binaries (26.8's default is 16; 48 is PR 3000's
    default and the value of the PR 3011 drain). Cost if wrong: one more pair of runs against BASE.
