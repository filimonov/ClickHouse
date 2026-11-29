---
id: CAS-458
title: Share the GC lease check used by cleanup
status: To Do
assignee: []
created_date: '2026-11-11 17:18'
updated_date: '2026-11-22 01:01'
labels:
  - 'user-impact:none'
  - 'area:gc'
  - 'origin:review'
  - 'complexity:small'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'risk:medium'
  - 'estimate:1d'
dependencies:
  - CAS-29.8
priority: low
type: feature
ordinal: 562000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** GC cleanup uses a separate check for the same lease as other GC work.

**Example.** A future lease-field change could make the two checks disagree.

**Goal.** Share the check and decide whether cleanup requests need a fence.

**Details.**
- Current behavior is fail-closed; this is preventive internal work.
- Original evidence and design context follow.

`Gc::refreshAuthority` reads `gc/state`, compares owner and seq, and publishes `authority_held`, which the janitor and fold jobs pass as the fence of their `admit`/`resume` ops. Ref cleanup (`licenceForChunk` in `CA/Gc/CasGc.cpp`, added by CAS-29.8) opens `admit` with no fence and repeats the read-and-compare inline against `adopted_lease` before each chunk. Two definitions of "this GC still leads" can drift when the lease tuple gains a field. The unfenced op also means the engine cannot refuse the delete request itself after the lease is lost; only the per-chunk check does. Behaviour is fail-closed today; this is a structure follow-up.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Ref cleanup's lease check and `Gc::refreshAuthority` share one comparison of the lease tuple
- [ ] #2 A written decision on whether ref cleanup deletes run under a fenced op, with the reason
- [ ] #3 The `CASRefCleanup*` stop reasons and their tests keep their meaning
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 Gc/CasGc.cpp:~4287-4289 cleanupRefObjects compares current_state.lease.owner/seq against adopted_lease inline, while refreshAuthority (:5394) holds the other copy of the comparison. Changes: none.
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 5–7 h + CI.
Assessment: size S, estimate 5–7 h (bucket 1d), complexity low, risk low -> medium, certainty high.
Recommendation: stabilization PR: Share the exact lease observation and comparison while keeping the existing licence boundary and stop reasons.
Finding: Share lease observation and preserve stop reasons. A licensed cohort can span several physical delete requests.
Remaining work: Give `GcLease` a canonical comparison and add one shared private probe in `CasGc.cpp` taking the expected lease and the caller's `Retry`. Return held, moved or absent for a successful observation; let transport/decode exceptions reach each caller's existing handling. Have `refreshAuthority` publish true only on held and have `licenceForChunk` preserve both stop counters, logging and catalog-before-state read order.
Links: CAS-29.8 supplied the per-life guard on 26.8 and its remaining measurements do not block this extraction. Keep acquisition and stealing changes with CAS-71 and long-round deposition with CAS-476.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-458
---
<!-- COMMENTS:END -->
