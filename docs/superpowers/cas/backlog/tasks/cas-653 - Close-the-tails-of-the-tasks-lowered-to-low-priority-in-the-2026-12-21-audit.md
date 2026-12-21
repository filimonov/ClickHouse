---
id: CAS-653
title: Close the tails of the tasks lowered to low priority in the 2026-12-21 audit
status: To Do
assignee: []
created_date: '2026-12-21 18:35'
labels:
  - umbrella
  - cleanup
dependencies:
  - CAS-146
  - CAS-284
  - CAS-284.5
  - CAS-285
  - CAS-286
  - CAS-287
  - CAS-29.13
  - CAS-29.8
  - CAS-290
  - CAS-321.5
  - CAS-321.8
  - CAS-405.3
  - CAS-405.6
  - CAS-447
  - CAS-487
  - CAS-72
  - CAS-79
  - CAS-95
  - CAS-256
  - CAS-475
  - CAS-253
  - CAS-176.1
  - CAS-29.11
  - CAS-134
  - CAS-150
  - CAS-168
  - CAS-169
  - CAS-175
  - CAS-321.2
  - CAS-141
  - CAS-29.14
  - CAS-405.1
  - CAS-2
  - CAS-4
  - CAS-283
  - CAS-436
  - CAS-482
priority: medium
ordinal: 756000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Umbrella for the tails of 37 tasks whose priority went from high to low in the audit of 2026-12-21 (code read at `87a4515908ab`, reports in `tmp/backlog-audit/`). In each of them the main change is merged or the task is not urgent; what is left is a measurement, a stand run, one test, a log line or a document.

Use: pick a group, close its tasks in one pass, tick it here. A task that turns out to need real design work leaves this umbrella and gets its priority back.

**Measurements and stand runs (one campaign on a real-store stand covers most)**

- CAS-146: A same-window per-cause split on a deployed 26.8 build against `cas_requests_total`. Rewrite AC1 to the new counter.
- CAS-284: AC4: requests per reclaimed blob across the intent lifecycle, and the owner's current target. PR 3076 measures bodies per second, not requests per blob. GCS...
- CAS-284.5: The AC asks for an `otel.demo` measurement and an owner-agreed target: neither exists in the repository or the notes
- CAS-285: Measure on a canary-sized part count, choose default or sizing rule, document it
- CAS-286: All three AC: measurement, threshold decision, before/after
- CAS-287: Re-measure against a one-PUT append, with at least two window sizes
- CAS-29.13: AC2: stand measurement of `S3ListObjects` per list page, and the 9.3 requests per page seen on `otel.demo`
- CAS-29.8: AC4 only: zero refusals with unchanged row and life on the `ca-s3` lane, read from `namespaces_skipped`. No such measurement recorded
- CAS-290: AC2: rows per part before and after on a soak. AC3: `docs/en/antalya/cas` does not say which events are logged by default, nor that `cas_log` on the CAS default disk...
- CAS-321.5: Both ACs are measurements (`exp_catalog` slope, unchanged-catalog vs mutation cost); none exists
- CAS-321.8: Neither tree has a GC interval or per-request latency parameter (AC2); the A/B of AC3 compares PR-3000 binaries, not 26.6 vs a known change; none of it is in...
- CAS-405.3: AC2: no single-node 120 s outage and no hard-kill restart on the final binary; no stalls at 120 s
- CAS-405.6: AC2: no 120/10 lease run of a 90 s outage, 503 storm, read stall
- CAS-447: AC1: no 3 h `cas-s3` lane run with `CASRefCleanupObjectsDeleted` > 0 and a final `_log` listing in repo or notes
- CAS-487: AC1 per-append timeline on S3 (queue vs service vs `DataPartsLock`); AC4 A/B against 26.6
- CAS-72: The measurement report (AC1, AC2)
- CAS-79: AC1 profile; the write-stage change if warranted
- CAS-95: AC2 (warm `detached_parts` catalog requests, tracked in CAS-95.3); AC3 closing #2439 with before/after numbers
- CAS-256: Repro on 26.8 count of `MergePartsStart` per queue entry, then fsck fixpoint.
- CAS-475: A mixed-binary stand run; note the 26.6 -> 26.8 path forbids mixed versions (`configuration.md:587`), so only pre-rule 26.8 builds are exposed
- CAS-253: Deterministic repro with local control; then close or fix.

**One missing test or assertion**

- CAS-176.1: AC3: `:4908` `SupersededLeaderMidFlushFailsClosedCreatesNoObject` asserts no `_log` object but does not count catalog GETs. One assertion.
- CAS-29.11: One test for AC2 (counters equal decisions beyond the old cap)

**Logs, diagnostics and inventories**

- CAS-134: AC2: no `unaccounted_ms`; `cas_gc_log.md:50` still says "untimed work". AC3: only ref intake logs progress, hard-coded 60 s (`CasGc.cpp:2988,4292`), no configurable...
- CAS-150: All three AC.
- CAS-168: Flag, 429/409/5xx to Debug, gtest, GCS smoke.
- CAS-169: Throttle outcome or event per class, gtest, monitoring row, one stand reading.
- CAS-175: Demote on conditional refusal, keep real aborts, test.
- CAS-321.2: Timed-out or cancelled shard still uploads nothing; no catalog-size timeline anywhere in `ci/`
- CAS-141: AC3 on the success path: the decode message is not logged and not in the report row (`state_decode_error` is only appended to a thrown exception).
- CAS-29.14: No line for `Deferred` / `NotALeader` (owner policy); fields `carried` and `deadline_hit` wait for CAS-29.10
- CAS-405.1: Port the `PART_IS_TEMPORARILY_LOCKED` throw plus test
- CAS-2: AC1 inventory table with readers not in repo; AC3 not checked for every removed name; AC4 needs CAS-2.2.
- CAS-4: AC1: no table that maps each of the four candidate signals (heartbeat lag, B170 event classes, retired-list age, invariant alert) to a surface or marks it uncovered;...

**Test configs, ports and parked work**

- CAS-283: Add the pair to 16 blocks in 12 files, or record why a block is out of scope (read-only disks). Files: `test_backup_restore_new/configs/cas_storage.xml`,...
- CAS-436: AC1 clause "ASan cas-s3 lane green" cannot be shown here (CAS-432, CI)
- CAS-482: Owner reopen decision; design needs TLA model extensions first

Not here: the 24 tasks lowered to medium keep real code work and stay on their own.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Every task listed in the description is Done, or has left the umbrella with a recorded reason
- [ ] #2 The measurements of the first group are recorded in the tasks with the build SHA and the store they ran on
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
