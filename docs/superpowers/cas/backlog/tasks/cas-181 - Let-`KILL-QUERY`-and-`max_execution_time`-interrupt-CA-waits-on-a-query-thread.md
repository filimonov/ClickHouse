---
id: CAS-181
title: Let `KILL QUERY` and `max_execution_time` interrupt CA waits on a query thread
status: To Do
assignee: []
created_date: '2026-08-21'
updated_date: '2026-11-22 00:58'
labels:
  - 'area:read-path'
  - 'area:ref-ledger'
  - 'complexity:medium'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - 'impact:availability'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'difficulty:high'
  - 'estimate:2-3d'
milestone: m-8
dependencies: []
references:
  - R/Parts/PartFolderAccess.cpp
  - R/Pool/CasRefLedger.cpp
priority: medium
type: enhancement
ordinal: 238000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Every CA wait (ref-lane single flight, leader election, namespace recovery, part-folder single flight) is bounded by the I/O under it: 16 attempts / 90 s per request, 120 s `recovery_retry_budget_ms`, or a fence loss.
None polls query cancellation: `grep isCancelled|QueryStatus|checkTimeLimit` over the CA tree is empty on both branches. A query parked behind a slow leader cannot be killed, and several bounded waits in a row add up to minutes.
Fix: thread the standard cancellation poll into waits that run on a query thread; read path and single flight first, ledger waits after.

Provenance: BACKLOG/ref-protocol.md#no-query-cancellation-checks (2031-triage CAS-015). Verified 2026-09-26 against b1c34d03479 and 0dbbd797792.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A query blocked in part-folder single flight or a ref-lane wait returns `QUERY_WAS_CANCELLED` within one poll interval of `KILL QUERY` (integration or gtest)
- [ ] #2 Background (non-query) waits keep their current bounds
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
First recorded: 2026-08-21 (7fd5127203d, by 'no-query-cancellation-checks')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:19
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: grep -rnE 'isCancelled|QueryStatus|checkTimeLimit|checkCancelled|isKilled' over ContentAddressed/ on the checked branch returns nothing. Changes: impact:availability.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: M (unchanged). Estimate: 2–3 d per phase.
Assessment: size M, estimate 2–3 d (bucket 2-3d), complexity high, risk low, certainty high.
Recommendation: schedule: Make read followers interruptible first, then implement cancellation for ref mutations at a boundary that can still guarantee no write was attempted.
Finding: Read followers can detach safely. A carved ref append retains caller captures and must settle before cancellation returns.
Remaining work: First add query-only polling at the view future and recovery CV wait. Reuse the existing cancellation mechanism on the waiting thread and keep a plain wait for non-query view followers. Recheck after wake before consuming the result and ensure the recovery waiter count unwinds correctly. Preserve `QUERY_WAS_CANCELLED` and `TIMEOUT_EXCEEDED` for throw mode.
Links: CAS-341 shares request retry and terminal query error handling; CAS-55 covers SQL FSCK separately. CAS-323 (duplicate CAS-182) shares the view single-flight fixture and owns its identity fix.
Owner questions: 1. Accept phase one for explicit cancellation and timeout `THROW`, or require SQL `BREAK` semantics in the same delivery? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-181
---
<!-- COMMENTS:END -->
