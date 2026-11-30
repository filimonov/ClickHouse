---
id: CAS-70.4
title: Reject a hot-key callback that submits to its own key
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-11-30 22:21'
labels:
  - 'user-impact:none'
  - 'area:ref-ledger'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'estimate:1d'
  - 'stab-20261201:skipped'
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Backend/CasHotKeys.cpp
parent_task_id: CAS-70
priority: low
type: enhancement
ordinal: 88000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A programming error can make a hot-key callback wait for itself.

**Example.** A nested `submit` waits for its queue window instead of failing immediately.

**Goal.** Detect same-thread reentry and report the key immediately.

**Details.**
- A `decide` or other callback that calls `submit` on the key its own thread holds waits on itself until its queue-wait window ends.
- The spec states the callback rule; `R/Backend/CasHotKeys.cpp` does not enforce it.
- A thread-local in-hold flag checked at `submit` entry makes the violation immediate.
- A `LOGICAL_ERROR` aborts debug and sanitizer builds, so its test must be a `*DeathTest` suite, never `EXPECT_THROW`.
- Provenance: BACKLOG/performance.md#hot-key-lane-phase-a-followups (deferred item 2).
- Verified 2026-09-26 against 59494ebf366 and 0dbbd797792.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A reentrant `submit` from inside a hold fails at once with a `LOGICAL_ERROR` naming the key
- [ ] #2 A `CASHotKeysDeathTest` case covers it and passes on an ASan build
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

Identifier trace: the earliest docs mention of `decide` is 2026-06-03 (87be5558142); the finding itself has no record before this migration, so the creation date stays 2026-09-26.

2026-11-27: PR https://github.com/Altinity/ClickHouse/pull/2970: "until the deadline" is now the queue-wait window: `CasHotKeys::submit` ends the wait at the window of `policy` taken at entry (`cas_request_window_ms`, 120 s by default). The wait checks background owners every 200 ms (`kOwnerStopSlice`); a killed query does not end it. The self-wait still lasts one window, so the immediate failure is still wanted.

2026-12-01, stabilization batch 2: dropped at the plan review. The same-thread guard stays active through writes and cleanup, and its exception must cross two catches that would otherwise convert or swallow it: the catalog's decision wrapper turns it into CatalogDecisionFailure, and CasHotKeys::hold can take the first failure as a stale-hint verdict and reread. That needs a typed bypass at both and tests for the write and cleanup paths, not only decide: exception routing in the hot-key lane and the catalog, too wide for a small fix. Evidence: tmp/stab/batch-02/PLAN-REVIEW-sol.md (Critical 1), CA/Backend/CasHotKeys.cpp:197, CA/Pool/CasRefCatalog.cpp:277.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: Backend/CasHotKeys.cpp has no thread_local flag or reentrancy check. Changes: none.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 4–7 h + gate.
Assessment: size S, estimate 4–7 h (bucket 1d), complexity medium, risk low, certainty high.
Recommendation: stabilization PR: Reject recursive entry into the same lane instance and verify both sanitizer abort and release exception propagation.
Finding: Same-lane recursion still queues behind itself. A release guard must escape cached revalidation and preserve rival lane hooks.
Remaining work: Add a scoped, allocation-free thread-local stack of active lane instances in `Backend/CasHotKeys.cpp`. Reject a matching instance at `submit` entry, before clocks, admission callbacks or queue mutation. Keep the scope around the entire call through ticket cleanup.
Links: Child of CAS-70. No hard dependency. CAS-70.5 edits the same files for independent hygiene. Preserve the rival fixture shared with CAS-70.2 and CAS-70.6. One stabilization commit is feasible.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-70.4
---
<!-- COMMENTS:END -->
