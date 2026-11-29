---
id: CAS-462
title: Decide whether namespace drop waits need deadlines
status: To Do
assignee: []
created_date: '2026-11-11 17:47'
updated_date: '2026-11-27 00:29'
labels:
  - 'user-impact:medium'
  - 'area:ref-ledger'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:owner-decision'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'risk:high'
  - 'estimate:1d'
dependencies:
  - CAS-69
priority: low
type: design
ordinal: 566000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A namespace drop can wait without a deadline for local work. A stuck owner or publisher can leave the drop waiting.

**Example.** `DROP` waits for an active removal, a write lane to drain, or snapshot publishers to settle. These waits have no individual deadline.

**Goal.** Decide the contract for each wait and preserve safe ownership of the closed lane.

**Details.**
- The historical CAS-69 frozen 90 s policy no longer applies. PR 2970 gives each request its own `request_window_ms`; local waits do not spend that window.
- A namespace drop has waits with no deadline. `dropNamespaceImpl` waits for the write lane to drain, for another removal attempt to end (`removal_attempt_active`, added by CAS-367) and, after the terminal append, for pending snapshot publishers to settle (`publish_settle_cv`, `CasRefLedger.cpp`). CAS-69 formerly froze one retry policy for the object-store requests that lead to the removal decision. It charged these waits against the window and did not cut them short; PR 2970 replaced that policy. Decide whether a wait needs its own deadline, and what a waiter that gives up may conclude about the lane.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Each of the three waits either has a deadline with a test, or a written reason why it needs none
- [ ] #2 A waiter that gives up never reopens a lane another attempt still owns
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
2026-11-12: input from the final review of the late-request bundle. The drop freezes one 90 s policy at entry, and `ensureRefTableRecovered` plus the lane-drain wait run inside that window. The first `DROP` of a cold table with a long unfolded ref log can therefore end with retry-later on elapsed time alone, with nothing sent; the lane reopens and the retry succeeds because recovery is then resident. `AWaitLongerThanTheWindowEndsTheDropAndLeavesTheLaneOpen` pins the wait case; no test pins the recovery case. The review proposed starting the window after recovery. Declined in the bundle: the behaviour self-heals and the choice belongs to this decision. Measure real recovery time on a long log before deciding.

2026-11-27: PR https://github.com/Altinity/ClickHouse/pull/2970 removes the CAS-69 freeze (`CasOperation::freeze`): each request of a drop binds its own window, and no wait spends a window. The 2026-11-12 case (a cold first `DROP` ending on elapsed time with nothing sent) is gone; `CASRefWriterNamespaceRemoval.AWaitLongerThanTheWindowEndsTheDropAndLeavesTheLaneOpen` now asserts the drop succeeds. In `CasRefLedger::dropNamespaceImpl` the wait for another removal attempt and the lane-drain wait use `Cas::waitStoppable`: only a background owner ends them (server shutdown for an `Atomic` table's removal by the catalog's drop worker); a killed query does not, by the rule in `CasOwner.h`. The `publish_settle_cv` wait is unchanged. AC2 still holds by code: after a sent `Live -> Removing` write the lane stays closed until the `DROP` is retried.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: publish_settle_cv wait still present (CasRefLedger.h:965, .cpp:1003); task note 2026-11-12 states no deadline decision yet. Changes: type feature -> design: decision on deadlines plus a test or written reason. Would settle it: direct read of the three wait sites for a deadline.
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 3–5 h decision / 14–21 h with code.
Assessment: size S -> M, estimate 3–5 h (bucket 1d), complexity medium, risk high, certainty high.
Recommendation: needs owner decision: Bound the two pre-decision waits if an operator-facing limit is needed, and retain publisher settlement until its completion contract is explicit.
Finding: All three waits are unbounded. The clock test runs after drain, and a terminal retry can bypass publisher settlement.
Remaining work: Record a separate contract for each wait. For a bounded pre-decision policy, cap the follower at the frozen entry deadline and exit before acquiring ownership or changing the active owner's state. Cap the owner's append drain at the same deadline. If it expires before a catalog write, use the proven-live reopen path while still holding the attempt claim, accounting for a close already carried into this call.
Links: Depends on the shipped CAS-69 window and CAS-367 serialization/closure behavior. CAS-454 overlaps the ambiguity/remount policy. No stabilization code commit until the return contract is chosen.
Owner questions: 1. Keep documented local joins or put the two pre-decision waits under the configured request window while retaining the post-terminal join? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-462
---
<!-- COMMENTS:END -->
