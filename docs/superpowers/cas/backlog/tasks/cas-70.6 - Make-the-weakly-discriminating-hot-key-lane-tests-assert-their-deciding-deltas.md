---
id: CAS-70.6
title: "Strengthen the hot-key lane test assertions"
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-11-22 00:59'
labels:
  - 'user-impact:none'
  - 'area:testing'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:review'
  - 'impact:operability'
  - groomed-20261121
  - 'groom-20261121:rewrite'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'estimate:2-3d'
dependencies: []
references:
  - src/Disks/tests/gtest_cas_hot_keys.cpp
  - src/Disks/tests/gtest_cas_ref_catalog.cpp
parent_task_id: CAS-70
priority: low
type: chore
ordinal: 90000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Some tests cannot independently detect the behavior named in their titles.

**Why.** A retry test now checks its `Reissue` delta; other assertions still need review.

**Goal.** Make each remaining test distinguish the mechanism it covers.

**Details.**
- Current correction: `AConflictThatSettledAFault...` already asserts the `Reissue` delta at `gtest_cas_requests.cpp:2356`; retain it as historical context, not outstanding work.
- Each has a deterministic sibling, so none is a false-pass risk today; each alone cannot fail for the bug it names.
- `CleanConflictsBeforeAFault...`: probabilistic; assert the `ConflictPause`/`Reissue` deltas.
- `AConflictThatSettledAFault...`: the sleep bound does not discriminate; assert the `Reissue` delta.
- `ABaseReadThatFails...` (`gtest_cas_hot_keys.cpp:285`): pins only `sent_any` absolutely.
- The corruption test's "break again" arm; `AFailedEnqueue...` (`:185`) checks only the `inserted == true` arm.
- The GC-erase test says "exactly" in prose and asserts "at most" in code.
- The "nothing of ours landed" assertion: give the external writer a distinct `removal_started_round`.

- Provenance: BACKLOG/performance.md#hot-key-lane-phase-a-followups (deferred item 7). `ACachedStartPastTheDeadlineSendsNothing` was already closed by the final review. Verified 2026-09-26 against 59494ebf366.

- Update 2026-11-21: Bullet 2 (AConflictThatSettledAFault...) already asserts the Reissue delta (gtest_cas_requests.cpp:1936-1944); re-check the other bullets against current code before starting.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Each listed test fails when the mechanism it names is disabled (checked once by a local mutation)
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

Identifier trace: the earliest docs mention of `Reissue` is 2026-07-18 (4420b5a3498); the finding itself has no record before this migration, so the creation date stays 2026-09-26.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: rewrite (medium). Evidence: cas-pr1 src/Disks/tests/gtest_cas_requests.cpp:1927-1946: AConflictThatSettledAFaultKeepsTheGrowingSchedule already asserts the CASRequestReissue delta (and ConflictPause delta 0) next to the sleep bound; ABaseReadThatFailsGivesUpAsReadModifyWriteDoes still at gtest_cas_hot_keys.cpp:285.. Changes: impact:operability; description: Update paragraph appended. Pointers stale: AConflictThatSettledAFault... and CleanConflictsBeforeAFault... live in gtest_cas_requests.cpp (:1927, :1992), not the files listed; gtest_cas_hot_keys.cpp:285 unchanged.. Would settle it: Not checked which of the other bullets (CleanConflictsBeforeAFault delta asserts, AFailedEnqueue, corruption 'break again' arm, GC-erase 'exactly', distinct removal_started_round) remain open..
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: rewrite -> rewrite (high), unchanged.
Size: S -> M (label updated). Estimate: 7–10 h.
Assessment: size S -> M, estimate 7–10 h (bucket 2-3d), complexity medium, risk low, certainty high.
Recommendation: rewrite the task: Keep the remaining assertion work, distinguish retry classification from jitter growth, and measure the GC erase conflict on the holder that actually encounters it.
Finding: Reissue deltas partly shipped. The GC erase test measures after the holder has already resolved its conflict.
Remaining work: Assert +3 `CASRequestConflictPause) and +1 `CASRequestReissue` in the mixed test. For the two schedule-named tests, save and restore `thread_local_rng` and replay a fixed sequence known to distinguish flat, grown and wrongly advanced ordinals. Keep exact classifications alongside timing.
Links: Parent CAS-70. Coordinate schedule oracles with CAS-70.2 and redo or land the GC-erase fixture before CAS-321.3/CAS-71.4 changes the contract. The independent request and lane assertion fixes could form a stabilization commit.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-70.6
---
<!-- COMMENTS:END -->
