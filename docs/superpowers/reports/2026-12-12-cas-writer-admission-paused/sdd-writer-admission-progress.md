# SDD ledger — plan: /home/mfilimonov/workspace/ClickHouse/master/docs/superpowers/plans/2026-12-12-cas-writer-admission-across-remount.md

Spec: /home/mfilimonov/workspace/ClickHouse/master/docs/superpowers/specs/2026-12-12-cas-writer-admission-across-remount-design.md
Worktree cas-pr1, branch fix/antalya-26.8/cas-writer-admission, base 7c5228c9d7cd (PR 3076 tip 7e36707c88cb + 44 PR A commits). Baseline release CAS*:S3BulkDeleteFallback* 5778 passed.
Implementer: codex gpt-6.3-astra (owner trial), one fresh run per task. Reviewer: Claude ca-review / ca-review-lite per task.

## Rulings
- Ruling: the dispatch packet is the task-brief extract plus an instruction to read plan sections Global Constraints..Commands (lines 17-187) and the Interfaces/Produces of the consumed tasks in the plan file, and the named spec sections; codex reads files itself — copying every expanded contract by hand into 53 briefs costs controller context for no gain — cost if wrong: an implementer misses a contract; the task review catches it.
- Ruling: local gates are release CAS* per task, ASan+UBSan and Fast at phase ends; CI lanes after push; bench compile only — available builds; concurrency tests are interleaving-independent by construction — cost if wrong: a TSan-only race found in CI.

## Tasks
BASE task1 7c5228c9d7cd
Task 1: implementer DONE_WITH_CONCERNS fcb039724a3e (red compile fail at static_assert; release 5780 passed). Concern: codex sandbox sees worktree gitdir read-only; it committed via temp GIT_INDEX_FILE + commit-tree + update-ref; controller synced the index (git restore --staged, 6 paths). Review dispatched (ca-review, task-1-review.md).
Ruling: implementers keep the commit-tree route, controller resyncs the index after each task — the sandbox cannot be widened per worktree gitdir — cost if wrong: a stale index staged by mistake; checked by `git status` before each dispatch.
Note: first ASan baseline compiled astra's red working tree (static_assert error), not a product failure; rerun on fcb039724a3e.
Task 1: complete (commits 7c5228c..fcb0397, review clean; 2 PROSE minors carried into Task 2 dispatch as a separate commit)
BASE task2 fcb039724a3e
Task 2: implementer DONE 7844147ca511 (Task 1 prose M1/M2) + b81ffae68e87 (red: 2 focused tests failed as stated; release 5783 passed). Index resynced (git reset, tree == HEAD verified). Review dispatched (ca-review, task-2-review.md).
Note: ASan baseline on fcb039724a3e: 5770 passed, GTEST_EXIT 0 (the 44 picks + Task 1 are ASan-clean).
Task 2: complete (commits fcb0397..b81ffae, review clean; 1 TEST + 3 PROSE minors carried into Task 3 dispatch as a separate first commit)
BASE task3 b81ffae68e87
Carry: Task 2 review — 9 raw mountRequests() uses in 5 production files and the ledger's integer resume still write on observe-only opens; the adapter-closure task (50) absence check must cover them.
Task 3: implementer DONE fb1714f8cb37 (Task 2 minors) + acea61ff08c9 (red: 3 focused failed as stated; release 5786 passed). Index resynced. Review dispatched (task-3-review.md). Phase 1 ASan+Fast running on acea61ff08c9 (master/tmp/pr3011-ci/phase_wa.sh phase1; logs build_asan/cas_phase1_asan.log, build_fast/cas_phase1_fast.log).
Task 3: review approve (spec ✅): 2 CODE/TEST + 5 PROSE minors, all carried into Task 4 first commit. Later-task notes: writeFile S3 path takes two more pointer snapshots after admission (Task 26/27); finalize requireCurrent has no end-to-end test (Task 27 LatePartFinalizeCannotAllocateOrStage, StaleAbortLeavesOnlyItsOriginalKey); integer Pool::checkFenceOrThrow(uint64_t) now test-only -> Task 50 absence check with the 9 mountRequests() uses.
BASE task4 acea61ff08c9 (dispatch waits for phase1 marker so ASan/Fast build an unchanged tree)
Task 3: complete (commits b81ffae..acea61f, review clean; minors carried into Task 4)
Phase 1 gate on acea61ff08c9: ASan+UBSan 5777 passed GTEST_EXIT 0; Fast NINJA_EXIT 0. Task 4 started after the marker.
Ruling (OWNER 2026-12-12): small/simple tasks and review-minor fix rounds go to codex gpt-6.1-sol; astra keeps multi-file judgment tasks. Classify each task at dispatch by its Files list and brief.
Task 4: implementer DONE fc918b89e132 (Task 3 minors) + 64aa19205576 (43 files; one intermediate release run failed 6 inherited duty/wedge tests, final release 5786 passed). Index resynced. Review dispatched with focus on how those 6 went green.
Task 4: review approve (spec ✅): 2 CODE + 3 PROSE minors -> fix round by codex sol (task-4-fix-dispatch.md). BASE task4fix 64aa19205576
