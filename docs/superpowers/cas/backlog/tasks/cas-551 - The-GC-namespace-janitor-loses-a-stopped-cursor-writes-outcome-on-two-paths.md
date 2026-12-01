---
id: CAS-551
title: Report stopped GC janitor cursor writes accurately
status: To Do
assignee: []
created_date: '2026-11-27 00:33'
updated_date: '2026-12-01 04:07'
labels:
  - 'user-impact:low'
  - 'area:gc'
  - 'origin:review'
  - 'confidence:plausible'
  - 'complexity:small'
  - 'risk:low'
  - 'stab-20261201:skipped'
dependencies: []
references:
  - 'https://github.com/Altinity/ClickHouse/pull/2970'
  - tmp/intents/gaps/AB-FINAL-REVIEW-r6-astra.md
  - tmp/intents/gaps/AB-FINAL-REVIEW-r6-sol.md
priority: low
type: bug
ordinal: 656000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** The namespace janitor can report the wrong garbage collection (GC) round outcome.

**Example.** A stopped cursor write can conflict while the round still reports success.

**Goal.** Preserve stopped and unresolved write outcomes in the round result.

**Details.**
- Evidence and scope: `NamespaceJanitor` in `Gc/CasNamespaceJanitor.cpp` discards some results of its `gc/maintenance_state` cursor writes:
- First-page reset: a live query's first `LIST` fails, the reset starts, and the store refuses it (`READONLY`) as the query is killed.

The reset path checks only for a sent `Unresolved` and rethrows the earlier `LIST` error, so the round is classified `Stopped` where the refusal warrants `Error`.
- Publication and corrupt-cursor reset: a cursor `PUT` can get a genuine conflict whose settling read observes the stop (`Conflict.observed_stop`), for example during a GC lease handoff when a new leader advanced the cursor.

The janitor consumes it silently, and the round can report success. A lost reply whose settling read ran out of its window returns a sent `GaveUp`, which the cursor handler can turn into an anomaly or the reset path can drop in favor of the `LIST` error.
- Consequence: a wrong round outcome in `system.cas_gc_log`, including a success, and bounded extra cleanup.
- Exists before PR 2970 (these results were discarded at base); PR 2970 fixed the stopped first-page `LIST`, a stopped `Refused` and a sent `Unresolved` reset.
- Fix direction: one result handler for reset and publication that propagates a stopped refusal, a stopped conflict and a sent give-up with its diagnostics, and still accepts an ordinary competing cursor update. Update the first-page reset text in `docs/en/antalya/cas/architecture/garbage-collection.md`.
- Reported in `tmp/intents/gaps/AB-FINAL-REVIEW-r6-astra.md` (backlog, janitor cursor paths) and `AB-FINAL-REVIEW-r6-sol.md` (backlog, janitor).

Related: CAS-38 (the first-page reset on a transient `LIST` failure).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A refused first-page reset under a stopped query ends the round `Error` with the refusal, not the `LIST` error (gtest)
- [ ] #2 A cursor `PUT` conflict whose settling read observed the stop propagates; the round is not reported successful (gtest)
- [ ] #3 A sent cursor write that gave up propagates its give-up with diagnostics; an ordinary competing cursor update is still accepted
<!-- AC:END -->

## Implementation Notes

<!-- SECTION:NOTES:BEGIN -->
2026-12-01: looked at for the stabilization batch 6 and not taken: two spec review rounds kept widening the affected outcomes (GC Finish rows, the all-disks run, every exception of the first-page catch); needs per-site rules limited to NETWORK_ERROR and to conflicts with nothing observed, and the downstream Finish consumers listed. Details: tmp/stab/batch-06/SPEC.md (Dropped from the batch) and SPEC-REVIEW-r1-sol.md, SPEC-REVIEW-r2-sol.md.
<!-- SECTION:NOTES:END -->
