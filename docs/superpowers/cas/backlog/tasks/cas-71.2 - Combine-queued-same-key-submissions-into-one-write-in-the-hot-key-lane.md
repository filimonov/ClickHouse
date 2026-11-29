---
id: CAS-71.2
title: "Combine queued writes to the same hot key"
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-11-27 00:28'
labels:
  - 'user-impact:medium'
  - 'area:ref-ledger'
  - 'complexity:large'
  - 'risk:high'
  - 'touches:protocol'
  - 'confidence:plausible'
  - 'needs:measurement'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:defer'
  - 'deep-20261122:certainty-high'
  - 'difficulty:high'
  - 'estimate:more'
dependencies:
  - CAS-70.3
  - CAS-71.1
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Backend/CasHotKeys.cpp
documentation:
  - docs/superpowers/specs/2026-09-04-cas-hot-key-write-lane-design.md
parent_task_id: CAS-71
priority: low
type: feature
ordinal: 93000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Concurrent catalog writes can spend time waiting for the same key.

**Example.** Several table operations can queue separate writes to `ref_catalog`.

**Goal.** If measurement justifies it, combine compatible queued writes while preserving each caller’s result.

**Details.**
- Gate: the acceptance run shows queue wait, not the write, dominating a submission at p90.
- Eligible members: same `CasRequests`, not `single_attempt`, no `Liveness` closure, the former rule required a bound deadline not earlier than the leader's.
- Per-request windows replaced that shared-deadline premise; compare policy fields and lease bounds instead. `taken` is set in the same critical section as allocation; "a leader takes this item" and "its caller leaves" are decided under one mutex (a use-after-free was found here in review round 17).
- Chain: each member's `gate(reservedFor(0, 2))`, then `decide` on the candidate; a decline stops the chain; held exceptions are delivered only from a landed batch (as-if-serial).
- Settle mapping per outcome is in spec rev.26 (invariants HK4, HK7, HK8; tests 1-4, 12, 16).
- A `decide`'s other reads must not observe a key a batch member may write.
- Provenance: BACKLOG/performance.md#hot-key-lane-phase-b item 1.
- Verified 2026-09-26 against 59494ebf366.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Spec rev.26 tests 1-4, 12 and 16 pass as gtests
- [ ] #2 On the acceptance workload, `PUT` rate on `ref_catalog` and p90 submission latency drop versus phase A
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
First recorded: 2026-09-26 (b1c34d03479, by 'hot-key-lane-phase-b item 1')

2026-11-27: PR https://github.com/Altinity/ClickHouse/pull/2970 changes the premises. CAS-71.1 is closed as obsolete: no member needs a clamp, because every request binds its own `cas_request_window_ms` window and `CasOperation::freeze` is gone. The eligibility rule "bound deadline not earlier than the leader's" has no shared deadline to compare; compare the policy fields instead (`single_attempt`, `resend_unresolved`, `attempt_spacing_ms`, lease bound). A combined write serves several callers, so it must run under `OwnerScope::shared` like the ref-log flush leader (`CasRefLedger::runRefQueueLeader`): one member's kill must not fail the others. A member whose write was sent and stays unresolved keeps its `NETWORK_ERROR` (210) exit (`CasOwner.h`).
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: Backend/CasHotKeys.cpp has no combining/batch/taken logic; gate CAS-70.3 and CAS-71.1 still To Do. Changes: none.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged: Combining is absent and its measurement gate remains open. The old compatibility rules need a retry-policy update.
Size: L (unchanged). Estimate: 8–11 working days after gate.
Assessment: size L, estimate 8–11 working days (bucket more), complexity high, risk high, certainty high.
Recommendation: defer: Run CAS-70.3 first and refresh the batching contract if catalog queue time dominates the submission tail.
Finding: Create step 1 forbids ambiguous resend, so same-plane batching requires stricter policy compatibility than rev. 26.
Remaining work: After a go, start with an explicitly eligible catalog subset. Keep absent bases, single attempts, liveness closures, separate request planes and earlier member deadlines out of the batch. Stop at the first incompatible FIFO member. Initially keep create step 1 and any divergent resend/spacing or continued-attempt policies solo. Expand eligibility only after documenting and testing send/retry ownership and callback safety.
Links: CAS-70.3 and CAS-71.1 must precede this; CAS-70.4 covers reentry and CAS-343 covers transport that can pin taken members. CAS-71.3 can share measurements with an independent GCS gate.
Owner questions: 1. If CAS-70.3 finds queue wait dominant, approve an initial subset with compatible retry policy, or keep phase B deferred until step-1 creation can be included safely?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-71.2
---
<!-- COMMENTS:END -->
