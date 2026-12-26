---
id: CAS-564
title: 'Correct misleading CAS stop, retry and GC documentation'
status: Done
assignee: []
created_date: '2026-11-27 00:35'
updated_date: '2026-12-26 13:28'
labels:
  - 'user-impact:medium'
  - 'area:docs'
  - 'origin:review'
  - 'confidence:plausible'
  - 'complexity:small'
  - 'risk:low'
dependencies: []
references:
  - 'https://github.com/Altinity/ClickHouse/pull/2970'
  - tmp/intents/gaps/AB-FINAL-REVIEW-r6-astra.md
  - tmp/intents/gaps/AB-FINAL-REVIEW-r6-sol.md
  - >-
    /home/mfilimonov/workspace/ClickHouse/cas-pr1/.superpowers/sdd/PLAN-STOP-WL/integfix2-report.md
priority: low
type: docs
ordinal: 669000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Some CAS documentation promises outcomes or limits that the code may not provide.

**Example.** The troubleshooting page says a restart reopens writes after an uncertain removal. That is not true if the removal already landed.

**Goal.** Check each claim against the code and correct the affected docs and header comments.

**Details.**
- PR 2970 shipped the claims below. The reports cited at the end give the original review evidence. Verify each case against current code.
- **Removal:** `operations/troubleshooting.md` has an `a removal write may still land` row; `architecture/namespaces.md` describes removal. After 100 refused catalog submissions, the lane closes with all sends accounted for. The diagnostic alone does not prove a write can still land. A restart does not reopen writes if `Live -> Removing` already landed. The namespace page promises success whenever the fence holds, despite the submission cap. It also promises a warning per attempt, although a retry that sends nothing inherits the latch without a new warning.
- **Exits after a veto:** `Backend/CasOwner.h` and `operations/troubleshooting.md#stopping-cas-work` need review. A vetoed resend still settles and can end `Committed` or as a rival's conflict. Callers map results differently: a stopped recovery-stamp conflict can become 210; `stageManifest` turns a refusal into 210. A stopped background owner can replace a failed read with its verdict. A scan head can throw a stored cause with a code other than 394 or 159. A stopped native sentinel probe can return `Indeterminate`.
- **Bounds:** `Backend/CasRetry.h` and `configuration.md#contention-bound` need review. A catalog submission spends separate windows on queue wait, base read, write and settling read. An admitted request can stream past its window, so "about 100 windows" is not a worst case. Completed-removal erase uses a growing pause, so 20 s for 100 flat pauses does not bound it. `cappedAt` does not end an admitted request. Recovery reaching the structural-restart limit on walk 8 can report a hole or vanished snapshot. The current configuration table now says the eighth walk returns its own error, correcting the old "did not converge" claim.
- **`CASBlobPublishGaveUp`:** `operations/troubleshooting.md` should account for a kill during the pause after one counted failure.
- **GC:** Review `architecture/garbage-collection.md`, `docs/en/operations/system-tables/cas_gc_log.md` and `operations/troubleshooting.md`. Scheduler stop can interrupt the pre-fold drain; `STOP` can return while a manual round continues. A killed manual round in post-commit cleanup can finish `Error` on `READONLY`; the troubleshooting page now records that possibility. A stopped first-page `LIST` keeps its cursor. Exact janitor deletes of `_ckpt` and `_files` run on the caller thread and appear in the phase's `ProfileEvents`. `SYSTEM CAS GC STOP` also stops cleanup of the mount's own `Creating` rows. A `Stopped` row can have `round = 0` after `gc/state` was applied. `objects_deleted` can miss a delete whose outcome-log write failed, or count an adopted earlier attempt's deletes.
- After a restart, `SYSTEM CAS GC RUN` returns `acquired_lease = 0` until the background loop takes the dead process's lease, about two GC intervals. The troubleshooting text says only "a live leader holds it".
- A manual `SYSTEM CAS GC RUN` runs read-ahead and delete workers in the round's thread group. The query's memory limit and settings apply; this is not documented.
- Reports: `tmp/intents/gaps/AB-FINAL-REVIEW-r6-astra.md` and `AB-FINAL-REVIEW-r6-sol.md` (prose minors); `/home/mfilimonov/workspace/ClickHouse/cas-pr1/.superpowers/sdd/PLAN-STOP-WL/integfix2-report.md` (concern 2); and `/home/mfilimonov/workspace/ClickHouse/cas-pr1/.superpowers/sdd/PLAN-STOP-WL/progress.md` (task 3, deferred M5).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Each item above is either corrected in the named file or shown false against the code, with the reason recorded here
- [ ] #2 No statement in `Backend/CasOwner.h`, `Backend/CasRetry.h` or the named docs promises an exit, bound or outcome that a gtest or a code path contradicts for the cases listed
<!-- AC:END -->

## Implementation Notes

<!-- SECTION:NOTES:BEGIN -->
2026-12-23: code is on the local branch `fix/antalya-26.8/cas-backlog-tails` (97b40482563a, c1eecb53981b). The comments are corrected; the documentation part is in the uncommitted changes for PR 3185. The `CAS*` unit gate is green on 88cdde0aa2f3, release and ASan. Set Done after the merge.

2026-12-26: the code is in `antalya-26.8` since 2026-12-24: PR 3188 (https://github.com/Altinity/ClickHouse/pull/3188), merge commit `a92b39a03c1f`.
<!-- SECTION:NOTES:END -->
