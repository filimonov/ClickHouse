---
id: CAS-564
title: 'Correct the CAS stop, retry and GC-outcome claims that the code does not hold'
status: To Do
assignee: []
created_date: '2026-11-27 00:35'
labels:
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
Docs and header comments shipped with PR 2970 promise more than the code does. Each item names where and what is wrong:
- Removal (`operations/troubleshooting.md`, the `a removal write may still land` row; `architecture/namespaces.md`, removal): after 100 refused catalog submissions the lane closes by design with all sends accounted for, so the diagnostic does not prove a write can still land; a restart does not reopen writes if the `Live -> Removing` write landed before it; the namespace page promises success whenever the fence holds, despite the submission cap, and a warning per attempt, although a retry that sends nothing inherits the latch without a new warning.
- Exits after a veto (`Backend/CasOwner.h`; `operations/troubleshooting.md#stopping-cas-work`): a vetoed resend still settles and can end `Committed` or as a rival's conflict; callers map results differently (a stopped recovery-stamp conflict can become 210; `stageManifest` turns a refusal into 210); a stopped background owner can replace a failed read with its verdict; a scan head can throw a stored cause with a code other than 394 or 159; a stopped native sentinel probe can return `Indeterminate`.
- Bounds (`Backend/CasRetry.h`; `configuration.md#contention-bound`): one catalog submission spends separate windows on the queue wait, the base read, the write and the settling read, and an admitted request can stream past its window, so "about 100 windows" is not a worst case; the completed-removal erase uses a growing pause, so the 20 s maximum for 100 flat pauses does not hold for it; `cappedAt` does not end a request already admitted; recovery that hits the structural-restart limit on walk 8 can report a hole or a vanished snapshot, not "did not converge".
- `CASBlobPublishGaveUp` (`operations/troubleshooting.md`): it also counts a kill during the pause after one counted failure.
- GC (`architecture/garbage-collection.md`; `docs/en/operations/system-tables/cas_gc_log.md`; `operations/troubleshooting.md`): a scheduler stop now can interrupt the pre-fold drain, and `STOP` can return while a manual round continues; a killed manual round in post-commit cleanup can finish `Error` on `READONLY`; a stopped first-page `LIST` keeps its cursor; the exact janitor deletes of `_ckpt` and `_files` run on the caller thread, so they are in the phase's `ProfileEvents`; `SYSTEM CAS GC STOP` also stops cleanup of the mount's own `Creating` rows; a `Stopped` row can have `round = 0` after `gc/state` was applied; `objects_deleted` can miss a delete whose outcome-log write failed or count an adopted earlier attempt's deletes.
- `SYSTEM CAS GC RUN` after a restart returns `acquired_lease = 0` until the background loop takes the dead process's lease (about two GC intervals); the troubleshooting text says only "a live leader holds it".
- A manual `SYSTEM CAS GC RUN`'s read-ahead and delete workers run in the round's thread group, so the query's memory limit and settings apply to them; not documented.

Reported in `tmp/intents/gaps/AB-FINAL-REVIEW-r6-astra.md` and `AB-FINAL-REVIEW-r6-sol.md` (prose minors), `/home/mfilimonov/workspace/ClickHouse/cas-pr1/.superpowers/sdd/PLAN-STOP-WL/integfix2-report.md` (concern 2) and `/home/mfilimonov/workspace/ClickHouse/cas-pr1/.superpowers/sdd/PLAN-STOP-WL/progress.md` (task 3, deferred M5).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Each item above is either corrected in the named file or shown false against the code, with the reason recorded here
- [ ] #2 No statement in `Backend/CasOwner.h`, `Backend/CasRetry.h` or the named docs promises an exit, bound or outcome that a gtest or a code path contradicts for the cases listed
<!-- AC:END -->
