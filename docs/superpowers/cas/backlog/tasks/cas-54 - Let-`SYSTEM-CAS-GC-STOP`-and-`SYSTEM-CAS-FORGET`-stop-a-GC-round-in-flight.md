---
id: CAS-54
title: "Stop a running GC round when an operator requests it"
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-11-27 00:30'
labels:
  - 'user-impact:medium'
  - 'area:gc'
  - 'area:mounts'
  - 'complexity:medium'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'difficulty:high'
  - 'risk:high'
  - 'estimate:1w'
milestone: m-7
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Gc/CasGcScheduler.cpp
  - src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Gc/CasGc.cpp
documentation:
  - docs/superpowers/specs/2026-09-25-cas-gc-rounds-in-minutes-design.md
  - docs/superpowers/cas/history/2026-09-04-cas-gc-teardown-stop-design.md
priority: medium
type: enhancement
ordinal: 64000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Stopping GC can wait for a running round to finish.

**Example.** On a slow object store, `SYSTEM CAS GC STOP` can wait through later phases of the round.

**Goal.** Stop scheduled work promptly without disrupting unrelated pool operations.

**Details.**
- `CasGcScheduler::stop` sets `stopping`, notifies and then joins (`CA/Gc/CasGcScheduler.cpp:101-119`): later phases of a round in flight still run to completion,
and the verb waits for them.
  The pre-fold drain now observes the stop signal. Requests now have per-request windows and a cap of 100 conflict decisions; these do not bound the whole round.
  The round's destructive work is count-capped (`GcRoundWorkBudget`, `CA/Gc/CasBlobInDegree.h:267`) but has no time
budget, so against a slow bucket the wait is whatever the bucket makes it.
Server shutdown and the storage destructor are already bounded (teardown flag, `history/2026-09-04-cas-gc-teardown-stop-design.md` rev.5).
Neither verb may reuse that pool-wide flag: `GC STOP` must not refuse unrelated `cas_mounts` queries or a running FSCK, and FORGET cannot arm it
because a latched self-remount's identity probe is admitted on the same plane. Both need round-scoped cancellation throughout the round; the pre-fold drain already has a stop scope.
The proposed spec stage C1 (`cas_gc_round_deadline_sec`, `remaining()` checks before each window) would give natural cut points; the token could make `remaining()` zero.
Stopping mid-round is safe: every step is crash-safe, so a stopped round equals a crashed leader.

- Provenance: BACKLOG/operability-and-introspection.md#lifecycle-verbs-wait-out-uncancellable-scans, GC-round half (2031-triage CAS-049); verified 2026-09-26 against 59494ebf366 (cas-gc-rebuild) and 0dbbd797792 (altinity/antalya-26.6). Easiest after spec stage C1 lands.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `SYSTEM CAS GC STOP` returns within one S3 request of the current phase boundary while a round is in flight, proven by a test with a slowed backend
- [ ] #2 `SYSTEM CAS FORGET` does the same without arming the pool-wide teardown flag
- [ ] #3 A running FSCK and `system.cas_mounts` queries are unaffected by either verb
- [ ] #4 The next round after `GC START` completes normally and fsck reports no new findings
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->

## Implementation Notes

<!-- SECTION:NOTES:BEGIN -->
First recorded: 2026-09-26 (filed during the Backlog.md migration; no earlier trace in docs/superpowers history)

Identifier trace: the earliest docs mention of `CasGcScheduler` is 2026-06-14 (169f255b9a5); the finding itself has no record before this migration, so the creation date stays 2026-09-26.

2026-11-27: PR https://github.com/Altinity/ClickHouse/pull/2970 covers part of this task. `SYSTEM CAS GC STOP` now ends the pre-fold catalog drain of a scheduled round at its next background check: `Gc::runRegularRound` installs `OwnerScope::background` on the scheduler's stop signal, the drain throws `ABORTED`, and the round is recorded `Stopped` in `system.cas_gc_log`; the cleanup of this mount's own `Creating` rows stops the same way (`CasRefLedger::cancelIdleOwnCreatingRows`). The phases after the drain still run to the end of the round, and `SYSTEM CAS FORGET` stops nothing. Open: AC1 for the later phases, AC2, and AC4. The round-scoped stop token this task asks for exists for the drain only; extending the same background scope to later phases is the natural next step.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:24
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: Gc/CasGcScheduler.cpp:139-153 stop() sets state, notifies, then joins the thread; grep for stop_token/cancel in CasGcScheduler.{cpp,h}: no round-scoped stop token. Changes: none. Pointers stale: CasGcScheduler.cpp:101-119 moved to :139-153; depends in effect on the stage C1 deadline (CAS-29.10) for natural cut points.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: M (unchanged). Estimate: 3–4.5 days.
Assessment: size M, estimate 3–4.5 days (bucket 1w), complexity high, risk medium -> high, certainty high.
Recommendation: schedule: Add cooperative cancellation of scheduled rounds and define which waits the latency criterion covers.
Finding: STOP can start a queued tick after signaling. FSCK and manual GC locks can delay the signal itself.
Remaining work: Give each scheduled activation a fresh stop signal shared by the round and its workers. Close scheduled admission and check the signal after acquiring `gc_round_mutex`, before emitting Start. Check at exact request, retry-wait and streamed-read admission, and before enqueuing bounded fan-out. Join already-admitted work and preserve conditional-write settlement, authority/frontier checks and the original error on real I/O or decode failure.
Links: CAS-29.10 can supply optional-work cut points but is no prerequisite for request admission. Coordinate FSCK lifecycle waits with CAS-55, policy with CAS-1.2, and the remount join window with CAS-381. Preserve the CAS-46 cleanup-debt distinction.
Owner questions: 1. Should the bound apply to scheduled-GC quiescence, with existing waits for manual RUN, REBUILD and FSCK retained (recommended), or to whole-verb latency with those waits redesigned?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-54
---

author: Claude
created: 2026-11-24 20:18
---
Partly delivered in PR 2941, merged into antalya-26.8 on 2026-11-24 as 5d403850d26 (commit 0fcd9957ab8 'Give the GC ref intake 30 minutes, report progress, stop on request'). `SYSTEM CAS GC STOP` and `SYSTEM CAS FORGET` end a background round's ref intake at its next step or final poll; that round then deletes nothing. Not covered: a manual `SYSTEM CAS GC RUN` is not interrupted, so `GC STOP` still waits for it; the other phases of a round are not cut; AC 1 to 4 are not proven by a slowed-backend test for the whole round.
---
<!-- COMMENTS:END -->
