# CAS writer admission across self-remount: paused status, 2026-12-12 {#status}

Work stopped on owner request at Task 4 of 53. PR 3011 is closed. The backlog task that tracks the
remaining work points here.

## What PR 3011 was {#pr-3011}

- https://github.com/Altinity/ClickHouse/pull/3011, branch `work/antalya-26.8/cas-gc-orphan-sweep-premise` at
  `6b746bd9b38f`: "CAS GC: check the orphan sweep premise before reading refs".
- The review found a writer defect under it: work admitted before a self-remount could act after it. Spec
  `docs/superpowers/specs/2026-12-10-cas-pr3011-rework-writer-and-sweep-design.md` (the previous spec) split it:
  - **PR A, Bug Fix:** a build superseded by a self-remount cannot grant, cannot start a namespace birth and
    deletes its staged manifest body.
  - **PR B, Performance Improvement:** the orphan sweep skips the namespace protection view when the deletion
    premise refuses the key. Code: commit `3208f663f71a` "Check the sweep premise before building the namespace
    view" (local branch `pr-3011`).

## Stage 1: PR A by the previous spec {#stage-1}

- Worktree `cas-pr3011-rework`, branch `fix/antalya-26.8/cas-precommit-superseded-build`, 44 commits
  `e3f122864955..e33792c213b1`. Plan `docs/superpowers/plans/2026-12-11-cas-pr3011-rework-writer-and-sweep.md`.
- 5 tasks, then fence fixes F1 parts 1 and 2, then 5 fix waves after codex review rounds 1-6. Last gates:
  release `CAS*` 5580, ASan 5571 + 12 skipped, x200 under load, Fast, no-S3 compile.
- Each review round found new cases of one class: a request admitted under the old mount lands after the
  remount. Ledger: `sdd-pr3011-rework-progress.md` in this directory.

## Stage 2: redesign {#stage-2}

- Spec `docs/superpowers/specs/2026-12-12-cas-writer-admission-across-remount-design.md`, commit `6855c0447304`,
  converged in review round 3 (sol READY, Opus minors applied). Reviews: `spec-reviews/`.
- Guarantee: after a self-remount, old work acts only under its own old identity (writer epoch, build prefix,
  observed tokens). It never takes the successor's epoch, runtime, caches or a fresh admission, and its replies
  never install into successor state. Its late store requests equal a fenced zombie process's requests, which
  the protocol already covers (seal, epoch-first orphan floor, tokens, intents, TLA models). Consult:
  `spec-reviews/zombie_consult_sol.md`.
- Owner decisions: `MountAttempts` removed (no transport hooks, no S3 changes). After a remount, a superseded
  never-precommitted build leaves its staged manifest body to the orphan sweep; cancellation within one
  incarnation still deletes at once. Lazy duty retirement went to CAS-628.
- Plan `docs/superpowers/plans/2026-12-12-cas-writer-admission-across-remount.md`, commit `24b87af72fce`:
  53 tasks in 9 phases. One review round (sol, NOT READY, 1 critical + 4 important), all applied.

## Stage 3: implementation {#stage-3}

Worktree `cas-pr1`, branch `fix/antalya-26.8/cas-writer-admission`, created from the PR 3076 tip
`7e36707c88cb` with the 44 stage-1 commits cherry-picked (`-x`; 2 test-file conflicts in
`gtest_cas_observability.cpp`, both sides kept). Base tip `7c5228c9d7cd`: release `CAS*` 5778, ASan 5770.

| Commit | Task | Release `CAS*` | Review |
|---|---|---|---|
| `fcb039724a3e` | 1 · `MountIncarnation` per pool open | 5780 | approve, 2 prose minors |
| `7844147ca511` | Task 1 minors | — | in Task 2 review |
| `b81ffae68e87` | 2 · `MountRequests::resume` per mount domain | 5783 | approve, 1 test + 3 prose minors |
| `fb1714f8cb37` | Task 2 minors | — | in Task 3 review |
| `acea61ff08c9` | 3 · storage admission by one snapshot | 5786 | approve, 2 code/test + 5 prose minors |
| `fc918b89e132` | Task 3 minors (passkey for the storage gate) | — | in Task 4 review |
| `64aa19205576` | 4 · ref tables bound to the origin | 5786 | approve, 2 code + 3 prose minors |

- Phase 1 gate on `acea61ff08c9`: ASan + UBSan 5777 passed, Fast compiled.
- Task reviews: `task-1-review.md` to `task-4-review.md`. SDD ledger: `sdd-writer-admission-progress.md`.

## Open items at the stop {#open-items}

- **Task 4 minors not committed.** The codex sol fix run was stopped mid-work. Its partial diff is in
  `task-4-fix-partial.patch` and still in the `cas-pr1` working tree (4 files). Findings: M1 presence probe throws
  210 on a just-invalidated runtime instead of consulting the catalog; M2 `RefResolve` "resolved" event is
  emitted before the final check; P1-P3 comments. Redo from `task-4-review.md` rather than trust the patch.
- Carried to later tasks: `writeFile` S3 path takes two more pointer snapshots after admission (Tasks 26-27);
  finalize `requireCurrent` has no end-to-end test (Task 27); integer `Pool::checkFenceOrThrow(uint64_t)` and
  9 raw `mountRequests()` uses in 5 production files must be gone at the Task 50 absence check.
- PR B: cherry-pick `3208f663f71a` on top of PR A and open it as a draft with measurements.

## How the run worked {#process}

- Implementer: codex `gpt-6.3-astra` high per task; small tasks and review-minor rounds go to `gpt-6.1-sol`
  (owner). Reviewer: Claude per task. Dispatch template and briefs: `.superpowers/sdd/` in `cas-pr1`
  (git-ignored).
- The codex sandbox sees the worktree git dir read-only. Implementers commit with a temporary
  `GIT_INDEX_FILE`, `git commit-tree` and `git update-ref`; the controller resyncs the index afterwards.
- Pace: about 45 minutes per task, mostly the full release build and run. Forecast for the 49 tasks left was
  45-50 hours. Proposed before the stop, not decided: one astra run per phase with a commit per task, focused
  tests per task, full gates and one review per phase (20-25 hours).

## CI notes from PR 3076 at `7e36707c88cb` {#ci-notes}

Reds unrelated to the change, seen also on PR 3000 and 3011 where noted:
- `00974_query_profiler` under TSan cas-s3 4/4: zero profiler samples, rerun in the CI diagnosis passed.
- Regression `cas_aggregate_functions_3` and `cas_s3_cache_aggregate_functions_3`: snapshot of
  `hex(uniqThetaState(1))` differs in one digit; same on 3000 and 3011.
- `Build (ppc64le)`: "unw_getcontext fix is missing" in `contrib/llvm-project/libunwind`; same on 3000 and 3011.
- Grype image scans.

## Resume {#resume}

1. In `cas-pr1`: the 4-file partial diff is saved in `task-4-fix-partial.patch`; restore those files by name and check out
   `fix/antalya-26.8/cas-writer-admission` at `64aa19205576`.
2. Redo the Task 4 minors, then continue at Task 5 with the dispatch template.
3. Decide the batching proposal above before dispatching.
