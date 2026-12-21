# CAS review follow-up Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Close the small, converged review comments of PRs 3122, 3144, 3165, 3166 and 3174 in one pull request to `antalya-26.8`.

**Architecture:** Two code changes in the GC lifecycle commands (`SYSTEM CAS GC STOP` signals before it waits; a queued rebuild is visible and never dropped silently), dashboard JSON edits, and text and test edits. Nothing touches the fold, the rebuild body or any deletion path.

**Tech Stack:** C++ (`src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/`, below `CA/`), gtest, Grafana JSON in `utils/cas-monitoring/`, stateless and integration tests.

**Spec:** `docs/superpowers/specs/2026-12-21-cas-review-findings-followup-design.md`, sections A3, A4, B1, B3, B4, B5 and "Small items" only. Sections A1, A2 and B2 are deferred (`docs/superpowers/cas/reports/2026-12-21-review-followup/README.md`). Evidence: `2026-12-21-cas-review-findings-followup-evidence.md`, sections "A3: why the early signal is safe", "Series B: panels and sites left as they are", "Checklist".

## Global Constraints

- Branch `fix/antalya-26.8/cas-review-findings-followup` from `87a4515908ab` (head of PR 3167). The pull request opens after PR 3167 is in `antalya-26.8`; base `antalya-26.8`; no stacked pull request.
- Line references are at `87a4515908ab`. Re-find a site with `grep` before editing it.
- No change in `CA/Gc/CasGc.cpp` except the `std::move` of Task 5. No change in `src/IO/S3` product code without asking.
- Not in scope, even if a file is open: A1 (error codes, read boundary), A2 (condemned rows), B2 (alert rule copies), a stop-pending marker, `forgetDisk` ordering.
- No rebase, no amend. Commit exact files: `git add -- <paths>`, `git commit -F <file> -- <paths>`. Trailers typed by hand: `Signed-off-by: Mikhail Filimonov <mfilimonov@altinity.com>`, then `Co-Authored-By: Claude Sonnet 5.5 <noreply@anthropic.com>`. No push.
- Builds: no `-j`, no `nproc`, under `flock /home/mfilimonov/workspace/ClickHouse/master/tmp/ninja.lock`, logs in the build directory. Every build, server and test binary runs in `systemd-run --user --scope -q -p MemoryMax=<N>G -p MemorySwapMax=0` (56G ninja, 24G tests); one heavy job at a time; `free -g` first; background jobs with `nohup`, `timeout` and a marker file.
- Tests that expect `LOGICAL_ERROR` are death tests. No test depends on thread timing: park in a hook, wait with a deadline, release every parked thread in every outcome.
- Allman braces. Comments say why, one or two lines, no history wording. "exception", not "crash". Functions as `f`.
- gtest suites touched here start with `CAS`; the gate filter is exactly `CAS*`.

## Review Focus

- STOP while FSCK holds `lifecycle_mutex`: the running round is signalled at once. Test in Task 1.
- STOP's second signal must be what cancels a round admitted after a restart, not `stop` itself. Test in Task 1 (RUN2 holds `gc_scheduler_mutex`).
- A rebuild request queued just before the loop exits on a terminal pool: taken and logged once, never left in the slot. Test in Task 2.
- `REBUILD FORCE` then `REBUILD` without `FORCE`: the second command reports forced. Test in Task 2 (the reverse order passes at the base).
- Newest generation has `NULL` counters while an older generation has the later `statistics_time`: the panel shows `NULL` and the age of the newest. Test in Task 3.

---

### Task 1: A3, STOP signals the running round before it waits

**Files:**
- Modify: `CA/ContentAddressedMetadataStorage.cpp` (`gcStop`, near line 1142), `CA/ContentAddressedMetadataStorage.h`
- Test: `src/Disks/tests/gtest_cas_gc_teardown_stop.cpp`
- Docs: `docs/en/antalya/cas/operations/debugging.md` (section at line 524), `docs/en/antalya/cas/architecture/garbage-collection.md:1471-1473`

**Interfaces:**
- Produces: test seam `std::function<void()> gc_stop_after_early_signal_hook_for_test` on the storage, called in `gcStop` between the early signal and `lifecycle_mutex`, modelled on `gc_verb_admit_window_hook_for_test`.

- [ ] **Step 1: Write three failing tests** in suite `CASGCTeardownStop`, each parking the rebuild in the `RoundStart` hook and waiting with a deadline for `gcLiveState()->gc_stopped_since` (as lines 545-554 do):
  - `StopEndsARebuildThatARunAndAStartWaitBehind`: RUN and START are seen asleep (`threadSleeps`) before STOP starts; the stop time appears; after release `RoundFinish` is `Cancelled`.
  - `StopSignalsWhileFsckHoldsTheLifecycleMutex`: the scan is parked in its `check_interrupted` callback; the stop time appears while it is parked.
  - `SecondStopSignalCancelsARoundAdmittedAfterTheFirst`: STOP parks in the new seam; START restarts; REBUILD2 is admitted and parked in `RoundStart`; RUN2 is seen asleep behind it holding `gc_scheduler_mutex` (as lines 535-543 do); STOP is released; the stop time appears before REBUILD2 is released.
- [ ] **Step 2: Build and run** `--gtest_filter='CASGCTeardownStop*'`. Expected: the first two fail on the deadline, the third does not compile until the seam exists (add the seam declaration first, then it fails on the deadline when the early signal is absent).
- [ ] **Step 3: Implement.** In `gcStop`: take a snapshot of `gc_scheduler` under `pointer_mutex` and call `requestStop` before `std::lock_guard lifecycle(lifecycle_mutex)`; call the seam; keep the existing signal under `lifecycle_mutex` and the final `stop` under both locks. Rewrite the function comment to state the promise: STOP cancels the round that runs when the command arrives; it does not bound when the query returns.
- [ ] **Step 4: Run** `--gtest_filter='CASGCTeardownStop*:CASGCRebuild*'`. Expected: all pass, including the pins `StopEndsARebuildThatAManualRoundWaitsBehind` and the second-REBUILD case.
- [ ] **Step 5: Docs.** In `debugging.md`: the promise, the known limit (two `START` commands, a rebuild and a manual round during one STOP; workaround: a second STOP), and the visible state (`state = 'Running'` and `gc_stopped_since` `NULL` until the round ends; a waiting manual round still runs). Fix `garbage-collection.md:1471-1473` to match.
- [ ] **Step 6: Commit** `Signal SYSTEM CAS GC STOP before waiting for lifecycle commands`.

### Task 2: A4, a queued rebuild is visible and every dropped request is logged

**Files:**
- Modify: `CA/Gc/CasGcScheduler.h`, `CA/Gc/CasGcScheduler.cpp`, `src/Storages/System/StorageSystemCasGc.cpp`, `src/Interpreters/InterpreterSystemQuery.cpp` (log line near 2564)
- Test: `src/Disks/tests/gtest_cas_gc_rebuild_request.cpp`, `src/Disks/tests/gtest_cas_gc_live_state.cpp` (`ColumnOrderAndTypes`, lines 1790-1806), `tests/queries/0_stateless/05821_cas_gc_table.reference`
- Docs: `docs/en/operations/system-tables/cas_gc.md`, `debugging.md:548-549` and `:757-766`

**Interfaces:**
- Produces: `void CasGcScheduler::requestStop(std::string_view reason = "GC STOP")`.
- Produces: private `std::optional<bool> CasGcScheduler::closeQueueAndTakeRebuild(QueueClose how) TSA_REQUIRES(mutex)` with `enum class QueueClose { Stopped, LoopExited }`. It sets the closing state and returns `std::exchange(rebuild_request, std::nullopt)`. Callers: `requestStop`, the catch of a failed `start`, `mark_loop_exited`.
- Produces: the caller logs outside the lock, at warning level, once: `CAS GC rebuild on disk '{}': the queued request is dropped: {}` with reason `GC STOP`, `the pool is terminal or being forgotten`, `teardown` or `the scheduler failed to start`.
- Produces: `RebuildRequestReport::is_forced` is the value stored in `rebuild_request` after the OR, read under `mutex`; `bool joined` added to the report for the command's log line.
- Produces: fields `rebuild_queued` and `rebuild_queued_is_forced` in the struct returned by `gcLiveState`, and two `UInt8` columns of the same names at the end of `system.cas_gc`.

- [ ] **Step 1: Write failing tests** (suite `CASGCRebuildRound` or `CASGCRebuildRequest`, whichever the file uses):
  - `QueuedRequestDroppedByStopIsLoggedOnce`, `QueuedRequestDroppedOnTerminalPoolIsLoggedOnce`, `QueuedRequestDroppedOnTeardownIsLoggedOnce`: the warning appears exactly once with its reason; `rebuild_queued` is 0 afterwards. FORGET variant: exactly one line, either reason.
  - `SecondRequestReportsTheEffectiveForceFlag`: loop parked so it cannot take the request, `gc/state` absent; queue with `force = true`, then `false`; the second report has `is_forced == true` and `joined == true`; both live fields are 1.
  - `RequestAfterLoopExitIsRefused`: `queueRebuild` throws and the slot is empty.
  - `RequestQueuedWhileARebuildRuns`: `rebuild_queued` is 1 during the run.
  - Extend `RequestWhoseTickFindsTheLeaseGoneIsDropped` (line 748) with the warning text.
  - Add the two columns to `ColumnOrderAndTypes` and to the `05821_cas_gc_table` reference.
- [ ] **Step 2: Run** `--gtest_filter='CASGCRebuild*:CASGCLiveState*'`. Expected: the new tests fail (no log line, caller's flag returned, missing columns).
- [ ] **Step 3: Implement** the interfaces above. `mark_loop_exited` passes the reason of its caller. Column comments in `StorageSystemCasGc.cpp`.
- [ ] **Step 4: Run** the same filter and `05821_cas_gc_table`. Expected: pass.
- [ ] **Step 5: Docs:** the two columns in `cas_gc.md`; in `debugging.md` the list of events that drop a queued request and that a process death loses it without a line.
- [ ] **Step 6: Commit** `Show a queued CAS GC rebuild and log every dropped request`.

### Task 3: SQL dashboards (B1, B4, B5 text)

**Files:**
- Modify: `utils/cas-monitoring/dashboards/sql/cas-sql-gc.json` (panel 25; description of panel 44; 8 targets), `cas-sql-overview.json` (panels 30, 48; 4 targets), `cas-sql-incident.json` (4 targets)
- Test: new stateless test via `./tests/queries/0_stateless/add-test cas_sql_dashboard_panels.sh`

- [ ] **Step 1: Write the test.** It reads the JSON with `python3`, like `06037_cas_runbook_queries_analyse`, and fails with a clear message when `utils/cas-monitoring` is absent.
  - JSON checks over the three files: no target of a `timeseries` panel has `extrapolate: true`; `query` equals `rawQuery` on every target that has both.
  - Panels gc 25 and overview 30 run against a fixture table created `AS system.cas_gc` (the test substitutes the table name and the `$disk` macro): two disks, two generations; the newer generation has `NULL` counters on one disk and the older has the later `statistics_time`. Expected: `NULL` for that disk with the age of the newer generation; gc 25 also returns the newer `generation`.
- [ ] **Step 2: Run it.** Expected: fails on 16 `extrapolate` targets and on the older value in panels 25 and 30.
- [ ] **Step 3: Edit the JSON.** Panels 25 and 30: one `argMax(tuple(...), statistics_generation)` per row, `statistics_time` from the same tuple, `query` and `rawQuery` together. Panel 48: choose the newest generation before the "both measurements" filter; a minute whose newest server lacks a measurement is no endpoint. `extrapolate: false` on the 16 timeseries targets. Panel 44 of `cas-sql-gc.json`: description says the line sums the selected disks and adds the deletions of the selected servers.
- [ ] **Step 4: Run the test.** Expected: pass. Panel 48 has no automatic test (its query needs the Grafana time macros): run it by hand on a local server with a 6 h range and record the result in the commit message body.
- [ ] **Step 5: Commit** `Fix newest-generation selection and extrapolation in the CAS SQL dashboards`.

### Task 4: Prometheus dashboards (B3, B5)

**Files:**
- Modify: `utils/cas-monitoring/dashboards/prom/cas-prom-overview.json` (panel 44), `cas-prom-gc.json` (panel 38)
- Test: `utils/cas-monitoring/alerts/tests/` (one new `promql_expr_test` file), `utils/cas-monitoring/README.md` (the `jq` and `sed` line that extracts a panel expression)

- [ ] **Step 1: Write `promql_expr_test` cases** for panel 44, one per row of the table in spec section B3 (8 rows), and for panel 38: two disks with unequal slopes, deletions on one, a partial host selection, one line as the result.
- [ ] **Step 2: Run `promtool test rules`** on the file with the current expressions. Expected: rows "read-only", "selection excludes the reporting server" and "a server leads, no statistics" fail for panel 44; panel 38 fails on the number of lines.
- [ ] **Step 3: Edit.** Panel 44: baseline "generation series, or `CASDiskIsLive == 1`", each `max by (namespace, chi, disk)` over `$hostname`; fifth value `no statistics` with a neutral colour; rows that exist today keep their value. Panel 38: one line, garbage summed over the selected disks plus the deletion rate of the selected servers; description updated.
- [ ] **Step 4: Run `promtool test rules` and `promtool check rules`.** Expected: pass. Keep the output for the pull request text.
- [ ] **Step 5: Commit** `Show disks without statistics and fix garbage arrival in the CAS Prometheus dashboards`.

### Task 5: Operator-facing text

**Files:**
- Modify: `docs/en/antalya/cas/operations/monitoring.md:433`, `debugging.md:588`, `debugging.md:538`; `CA/Gc/CasGcScheduler.cpp:285-287`; `CA/Pool/CasServerRoot.cpp:684`, `:691`; `CA/Pool/CasPool.cpp:993`; `src/Interpreters/InterpreterSystemQuery.cpp:1150` (comment); `CA/Gc/CasGc.cpp:7474` (`std::move(owners_at_cursor)`)
- Test: every test that pins the old refusal text (untruncated `grep -rn "is_leader in system.cas_gc" src tests`)

- [ ] **Step 1:** Replace "the manifest lands later" with the real state: the writer stores the manifest before the precommit; the state is a manifest lost after it was written. Rename the matching test labels listed in the evidence checklist (`gtest_cas_gc_pool_statistics.cpp:3641`, `:3690`, `:4333`, `:4343`, `:3884` with `:3932`, `gtest_cas_gc_fold.cpp:491`).
- [ ] **Step 2:** Replace the advice "run the command where `is_leader` is 1" at every listed site with: compare `gc_id` with `leader_gc_id` on each member; `leader_gc_id` can be empty or stale; REBUILD needs a running scheduler on the lease holder, so run `SYSTEM CAS GC START` there first. Update the tests the grep finds.
- [ ] **Step 3:** Add two runbook queries to `debugging.md` (deduplication efficiency, GC progress) and extend `06037_cas_runbook_queries_analyse` if it enumerates queries by count.
- [ ] **Step 4:** Build; run `--gtest_filter='CAS*'` and `06037_cas_runbook_queries_analyse`. Expected: pass.
- [ ] **Step 5: Commit** `Correct CAS operator advice about the GC leader and the manifest order`.

### Task 6: Test-only edits

**Files:**
- Modify: `src/IO/S3/tests/gtest_s3_expected_answers.cpp:1763`, `tests/integration/test_cas_request_window/test_paced_body.py:188`, `tests/integration/test_cas_request_window/test.py` (lines 1614, 1626, 2318)

- [ ] **Step 1:** Add a second variant of `CASObjectStorageBackendS3.HeadOfAMissingKeyIsNotARequestError` with `single_attempt_control_plane = true`; each variant asserts that it ran its client profile. If it is red, stop and report: a fix outside the CAS single-attempt client clone needs the owner's word.
- [ ] **Step 2:** `test_paced_body.py:188`: pattern `failed to resume paced PUT` instead of `resume.*complete`.
- [ ] **Step 3:** The merge, mutation and move controls of `test.py` use `pause_after_bytes` instead of the 1 s margin. Own commit.
- [ ] **Step 4:** Run the gtest; run the two integration files natively with `DISABLE_CLEANUP=1` (never `PYTEST_CLEANUP_CONTAINERS=1`, never local praktika integration). Expected: pass.
- [ ] **Step 5: Commit** twice: `Cover the single-attempt client in the HEAD 404 test and fix a paced-body assertion`; `Use pause_after_bytes in the request window controls`.

### Task 7: Gates and final review

- [ ] **Step 1:** On the exact tree: `cas-pr1/tmp/intro_gates.sh <tag> 'CAS*'` (release and ASan unit tests, fast build), C++ style check, the touched stateless tests, the two integration files.
- [ ] **Step 2:** Final review of the whole branch: Opus and codex `gpt-6.3-astra`, focus on Tasks 1 and 2 (lock order, the seam, the single log line).
- [ ] **Step 3:** One fix wave, re-run the affected gates.
- [ ] **Step 4:** Pull request text by `.github/PULL_REQUEST_TEMPLATE.md`, `ci_regression_cas` ticked, `promtool` output included. Push and open only on the owner's word, after PR 3167 is merged.
