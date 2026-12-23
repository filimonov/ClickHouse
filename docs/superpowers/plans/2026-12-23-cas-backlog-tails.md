# Close the CAS backlog tails: plan

**Goal:** close every task listed in the streams of the spec, with proof per acceptance criterion.

**Spec:** `docs/superpowers/specs/2026-12-23-cas-backlog-tails-design.md`. The exact step, files and proof per task are the `SMALL` and `RUN` rows of `tmp/backlog-tails/reports/T0.md` to `T6.md`; the task file is the authority when the two differ.

**Ledger:** `tmp/backlog-tails/LEDGER.md`. One line per task: commit or run, proof, verdict of the reviewer.

## Global constraints

- Branch `fix/antalya-26.8/cas-backlog-tails` at base `65159a3eefb0`. No rebase, no amend, no push. Commits by the controller only, exact files.
- Workers edit and do not build. The controller builds once per wave: `flock /home/mfilimonov/workspace/ClickHouse/master/tmp/ninja.lock`, no `-j`, with `MemoryMax` at the available memory minus 12 GB. TLC takes the same lock.
- Servers, stands and gates: one at a time, `MemoryMax=24G`, `free -g` first, every background job with `timeout` and a marker file.
- Before every integration or stand run: list containers, networks and volumes. `tests/integration/conftest.py` runs `docker network prune --force`, and `cluster_boot.py` runs `down -v` on the soak project. Start only when no stopped container, unused network or soak project of others exists.
- Stand: `CA_SOAK_CLICKHOUSE_BINARY` names the binary copied from `cas-pr1`; `docker update --memory 14g` on each server right after start, because the compose file allows 28 GB per server; check free disk space first.
- Integration tests: native pytest with `DISABLE_CLEANUP=1` and `PYTEST_CLEANUP_CONTAINERS` unset. Ports and containers of others stay untouched.
- Allman braces. No sleep to fix a race. `LOGICAL_ERROR` expectations are death tests. Test names start with `CAS`.
- Failpoint tests carry `no-fasttest`. No new `no-*` tags otherwise.
- `src/Common/ProfileEvents.cpp`, `docs/en/**` pages of PR 3185 and the `system.cas_*` pages: avoid; if a task needs one, record it for stream G.

## Waves

### Wave 0: checks without edits
- [ ] Stream H: a second reader confirms or refutes each `DONE` and `STALE` verdict.
- [ ] No edit in `cas-pr1` before the base binaries are built and copied aside with their SHA.
- [ ] Base build of `clickhouse` and `unit_tests_dbms`; baseline run of `CAS*` in release. Known failures are written down before any edit.

### Wave 1: code and tests (four workers in one worktree, disjoint files)
- [ ] Stream A. Owns `Gc/**`, `Tools/**`, `programs/disks/CommandFsck.cpp`, `CasDiskMetrics.*`, `gtest_cas_gc_*`, `gtest_cas_fsck*`, `gtest_cas_disk_metrics*`.
- [ ] Stream B. Owns `Pool/**`, `Parts/**`, `ContentAddressedTransaction.*`, `ContentAddressedMetadataStorage.*`, `Backend/CasRequests.*`, `Backend/CasHotKeys.*`, `ContentAddressedSettings.*` and the gtests of these. The member rename of CAS-236 goes here. Also owns `src/Disks/tests/cas_test_helpers.h`.
- [ ] Stream C. Owns `Formats/**`, `Backend/**` except the files of B, `src/IO/**`, `src/Interpreters/tests/gtest_filecache.cpp`, `gtest_cas_owner_stop.cpp`, `gtest_cas_ref_lane_exception_safety.cpp`, `gtest_cas_aws_s3_client.cpp`, `ci/jobs/functional_tests.py`. The `05011` edit of CAS-236 goes to D.
- [ ] Stream D. Owns `tests/integration/**`, `tests/queries/**`.
- [ ] Criteria that the edits do not meet stay open in the task: 9 AC2 (marker per family), 135 AC2, 142 (AC3: two refused rebuilds of one generation), 180 AC1, 539 AC1, 625 AC3 (cloud stand), 267 AC2.
- [ ] CAS-526 is its own commit with a test at the GC level, not only of the error mapping.
- [ ] CAS-226: gtest temp directories only; the `ci/jobs` check is a separate commit, tested with a planted file.
- [ ] CAS-529: first finish the four open call-path traces of the task. The guard is its own commit and needs projection `ALTER`, fetch and mutation tests on an ASan server; otherwise only the suite rename lands.
- [ ] CAS-267 and CAS-600 run alone after the commits of A, B and C.
- [ ] Where a task needs a file of another stream, the worker writes the exact hunk into its report and does not edit the file.
- [ ] Controller: build, touched suites, failing-first or mutation proof per test, commits per topic, independent review of each stream's diff.

- [ ] Proofs in batches: one build with the named mutations applied (tests must be red), then one restored build (green).
- [ ] The gate filter also names `*CASTransactionFinished*`, which `CAS*` misses. Private `TMPDIR` from the baseline on.
- [ ] ASan build after the wave. CAS-211 stays open for its Debug part.

### Wave 2: harness, specs, docs (parallel with wave 1, other worktrees)
- [ ] Save `git diff` and `git status` of `master` first; one patch and one file list per stream at the end.
- [ ] Stream E in `master/utils/ca-soak`: edits plus `utils/ca-soak/tests`; no commit.
- [ ] Stream F in `master/docs/superpowers`: edits; TLC re-runs one at a time, inside a memory limit; no commit.
- [ ] Stream G in `cas-docs`: one local commit, `check_docs.py`, review. CAS-521 and CAS-603 need a local rehearsal first.

### Wave 3: local runs, one at a time
- [ ] Gate runs first: 200 with 601, 211, 536. Then server checks: 229, 76, 71.5, 101, 585, 571. Then cards: S16 (5), S13 (574), S40, S43 and S46 (312, 316), S15, S29, S22, S10, S01 (220.1, 220.2, 220.4, 98, 100). Then 535, 430, S23 (96), the module runs of 563, 590, 7, 254. Then the two stand sessions of the spec.
- [ ] Each run: build SHA, store, command, figures into the task. A failing run gets a cause or stays open; it is not repeated until it passes.

### Wave 4: comment sweeps
- [ ] 130, 564 over the final tree: comments only, checked by a diff that ignores comments.

### Wave 5: closing
- [ ] Whole-branch review by two models, fixes, re-review, then the full gates of the spec on the final commit.
- [ ] Backlog statuses, notes and CAS-653 updated in the master worktree, not committed. `backlog` CLI only.
- [ ] Report to the owner: closed, still open and why, decisions needed, what to push.
