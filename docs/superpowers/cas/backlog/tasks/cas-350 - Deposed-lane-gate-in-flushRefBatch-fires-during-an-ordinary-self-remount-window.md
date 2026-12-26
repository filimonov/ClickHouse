---
id: CAS-350
title: Test the remount handover before the ref append gate
status: Done
assignee: []
created_date: '2026-10-08 16:33'
updated_date: '2026-12-26 13:28'
labels:
  - 'user-impact:none'
  - 'area:ref-ledger'
  - 'area:remount'
  - 'complexity:small'
  - 'risk:medium'
  - 'confidence:solid'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:done'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'estimate:1d'
  - '26.6:out-by-freeze'
dependencies: []
priority: medium
type: bug
ordinal: 444000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Add a regression test for an append already admitted when a remount starts.

**Why.** The current ordering reads the new epoch before checking the remount flags.

**Goal.** Prove the handover returns retry-later and does not increment the seal-rejection counter.

**Details.**
- Current code uses epoch-before-flags ordering. The scenario below describes the former race.
- The 26.6 port was excluded by the 2026-11-22 freeze decision. The exact regression remains.
- In the historical race, during `tryRemountOnce`, step 1 (`setLiveWriterEpoch(E')`) lands before step 3 marks the runtime superseded, and step 2 can block on recovery quiescence in between. A leader's `flushRefBatch` that passed `may_mutate()` and the `superseded_by_remount` check before the fence tripped then reads `live_epoch_fn()` = E', computes next id {E', 1}, `chainLinkFor` returns nullopt, and the deposed-lane gate answers a permanent `INVALID_STATE` ("resumes only under a later epoch") with a false cause text and a `CASRefAppendSealRejected` increment — on a routine remount, where the caller should get the retry-later supersession error. No data loss, nothing is sent. Found by the PR 10 v2 re-review (B-X1); pre-existing on antalya-26.6 @5b7c9f503df. Fix sketch: read `live_epoch_fn()` into a local first, then re-check `may_mutate()` and `superseded_by_remount`, then evaluate the gate — the remount runs with the fence latched lost from before step 1 until `armMountFence` and sets the superseded flag before re-arming, so an epoch read returning E' is always followed by a refused `may_mutate()` or a set flag. Test: a quiesce-hook seam running a flush between steps 1 and 3; expect the retry-later class. Check whether the window survives the reacquire path (closeOldEpoch → claimNewEpoch) that replaces remount in the lease series; if it does, fix there too.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A flush between remount steps 1 and 3 gets the retry-later supersession error, not INVALID_STATE
- [ ] #2 CASRefAppendSealRejected does not move on a routine remount
- [ ] #3 The same window is checked on the reacquire path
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
AC #3 checked against PR 15 (fix/antalya-26.6/cas-remove-remount-machine): the window survives, narrower. `flushRefBatch` re-checks `superseded_by_reacquire` and two statements later reads `live_epoch_fn()` with no lock held. The reacquire sets the flag in `CloseOldEpoch` and publishes E' in `StartRenewer`, several store round trips later, so the leader must be preempted between those two statements for the whole sequence. The fix sketch (read the epoch, then re-check the flag) closes it: the flag store happens-before the epoch store on the renewal thread. Not fixed in PR 15.

2026-12-23: code is on the local branch `fix/antalya-26.8/cas-backlog-tails` (4cbc68ece4ed). Criterion 1 is covered by a gtest. Criteria 2 and 3 no longer apply: the event and the reacquire path are gone. The `CAS*` unit gate is green on 88cdde0aa2f3, release and ASan. Set Done after the merge.

2026-12-26: the code is in `antalya-26.8` since 2026-12-24: PR 3188 (https://github.com/Altinity/ClickHouse/pull/3188), merge commit `a92b39a03c1f`.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:25
---
Grooming 2026-11-21. Verdict: done (medium). Evidence: Pool/CasRefLedger.cpp:3015-3038 flush now reads live_epoch_fn() first, then re-checks may_mutate and superseded_by_remount (comment 'The epoch first, then the flags'), the sketched fix; introduced by 4a06eabac6c (lazy epoch tombstone). Changes: none. Pointers stale: chainLinkFor no longer exists; the deposed-lane gate is now the chain_epoch > live_epoch branch at CasRefLedger.cpp:3046. Would settle it: a test running a flush between remount steps 1 and 3 (AC1), a check that CASRefAppendSealRejected stays flat (AC2), and the reacquire path (AC3); no such gtest found by name.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: done -> rewrite (high), CHANGED: 26.8 has the fix, 26.6 retains the race, and the existing test misses the already-admitted flush cut.
Size: S (unchanged). Estimate: 5–8 h + CI.
Assessment: size S, estimate 5–8 h (bucket 1d), complexity medium, risk medium, certainty high.
Recommendation: rewrite the task: Track the 26.6 ordering fix and a deterministic counter regression, and attach the reacquire check to the lease-series port.
Finding: 26.8 samples epoch before flags. 26.6 still misclassifies the race. The current test starts after fence loss.
Remaining work: AC1: 26.8's code addresses the cut, and `CASRefWriterTombstone.DetachedRuntimeInARemountWindowWritesNoTombstone` asserts retry-later, new epoch, old table cached and no new logs (`src/Disks/tests/gtest_cas_ref_recovery_cas_walk.cpp:3051–3108`). Its publisher starts after the fence is already lost, so it cannot establish the later gate was reached after initial admission.
Links: CAS-487 delivered the 26.8 change. CAS-488 can reuse the park/remount fixture, but its catalog/chunk gate is later and needs its own cut. No hard prerequisite for the 26.6 fix. Small release-stabilization candidate if that line is in scope.
Owner questions: 1. Should the small ordering fix ship on 26.6, or should the remaining work be limited to a 26.8 regression and a note for the paused lease series?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-350
---

author: freeze-26.6-20261122
created: 2026-11-22 10:07
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences).
Workaround: None needed.
Consequences: A retryable remount handover is reported as a permanent seal rejection (misleading signal).
Exposure: Self-remount with a queued ref mutation.
Fix: 5-8 h, not written for 26.6.
Effect on this task: The 26.6 ordering fix is dropped; the 26.8 regression continues.
---
<!-- COMMENTS:END -->
