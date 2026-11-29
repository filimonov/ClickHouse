---
id: CAS-326
title: Investigate GC round regression after loss of state
status: To Do
assignee: []
created_date: '2026-09-30 14:20'
updated_date: '2026-11-22 10:07'
labels:
  - 'user-impact:low'
  - 'area:gc'
  - 'confidence:solid'
  - 'origin:review'
  - 'touches:protocol'
  - 'impact:data-loss'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:large'
  - 'difficulty:high'
  - 'risk:high'
  - 'estimate:2-3d'
  - '26.6:out-by-freeze'
dependencies:
  - CAS-30
references:
  - >-
    docs/superpowers/specs/2026-09-30-cas-gc-meta-delete-names-its-condemnation-design.md
priority: low
type: enhancement
ordinal: 413000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A legacy marker-based pool may reuse lower garbage collection (GC) round numbers after losing `gc/state`. A delayed marker delete might then target a newer marker.

**Example.** A frozen GC process could resume with a high `condemn_round` after a recovery has written a lower one. Reachability remains unproven.

**Goal.** Prove whether the legacy race is reachable and decide whether supported marker releases need a fix. Use durable authority for any proposed bound.

The current intent protocol checks a per-incarnation deletion intent instead of the legacy marker (`CA/Pool/CasPartWriteTxn.cpp:433-460`). A wall-clock value or a LIST maximum alone does not prove an upper bound. For current recovery see `CAS-44`, `CAS-141`, and `CAS-506`. The historical details below describe `antalya-26.6`, not current intent GC.

**Details.**

Round numbers can go backwards after `gc/state` is lost. Line numbers at antalya-26.6 @e2dd0f5d343, `Gc/CasGc.cpp`: a normal round takes `state.round + 1` (`:643`) and commits by CAS on the `gc/state` etag (`:1124`); the lease acquire copies the round (`:4899-4977`); `rebuildBaseline` takes `max(max_fence_round, state.round, max_gen) + 1` (`:4681`); bootstrap on an absent `gc/state` starts at 0 (`:4909-4916`). So a rebuild from an undecodable state is bounded below only by surviving fence and generation numbers, and new rounds can be lower than rounds already stamped into blob `.meta` objects.
Why it matters: the fix of CAS-30 (spec `docs/superpowers/specs/2026-09-30-cas-gc-meta-delete-names-its-condemnation-design.md`, section 3, limit of P1/P2) compares `condemn_round` values. After such a rebuild a `.meta` delete job of a GC process that stayed frozen through the recovery carries a high round and could delete a marker written after the rebuild with a lower round. CAS-30 accepts this corner (owner decision 2026-09-30) together with an operator rule: restart every node of the pool before a rebuild that follows a lost `gc/state`.
Direction, not verified: start the round after a bootstrap or rebuild from a value that is above any round the pool could have stamped (for example derived from wall-clock time). To check first: everything that depends on the magnitude or density of round numbers (generation and fence key names and their ordering, `condemn_round < current_round` in the graduation rule, pruning of superseded generations), and the dependence on the node clock.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Every use of the round number's magnitude is listed with file:line and judged for a jump in the numbering
- [ ] #2 After a bootstrap or a rebuild that followed a lost `gc/state`, the first committed round is greater than every `condemn_round` stored in the pool's blob `.meta` objects, shown by a test
- [ ] #3 No on-S3 format change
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
Correction after the external review of the CAS-30 spec, checked against `Gc/CasGc.cpp` at e2dd0f5d343 on 2026-09-30: `max_fence_round` is declared as 0 (`:4515`) and never updated, so it contributes nothing to the rebuild round (`:4681`). `acquireOrRenewLease` decodes an existing `gc/state` unconditionally (`:4919`), so a rebuild does not get past an undecodable state through this path. A regression therefore needs `gc/state` to be ABSENT (bootstrap from 0) and the surviving generation numbers (`max_gen`) to be lower than rounds already stamped into `.meta`; what `max_gen` preserves after a state loss is not established. First step of this task: establish whether a regression is reachable at all.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 Gc/CasGc.cpp:805 round = state.round + 1; :5229 rebuild round = max({max_fence_round, state.round, max_gen}) + 1; no wall-clock or pool-wide floor above stored condemn_round. Changes: impact:data-loss. Pointers stale: CasGc.cpp:643/:1124/:4899-4977/:4681/:4909-4916 (now :805/:5229 ...).
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: the marker-deletion premise is release-only, and a clock or LIST-derived floor cannot prove the requested bound.
Size: S -> L (label updated). Estimate: 1–2 d scoping, 7–10 d for authority.
Assessment: size S -> L, estimate 1–2 d (bucket 2-3d), complexity high, risk medium -> high, certainty high.
Recommendation: rewrite the task: Decide whether to pursue a marker-era backport and track generation-4 lost-state authority through CAS-44, CAS-141 and CAS-506.
Finding: Round reset remains. CAS-30 marker deletion only applies on the release refs, and LIST cannot prove a floor.
Remaining work: For a release backport, first reproduce absent-state recovery with a real marker stamp above the surviving observed generation floor and distinguish a queued marker job from an already-issued delete. Extend the release `gtest_cas_gc_rebuild.cpp` and `CASGcMetaWriter` newer-round and changed-after-read cases with a parked old request, an omitted generation and an independently injected clock jump.
Links: CAS-30 shipped on the release lines. CAS-141 owns corrupt-state entry, CAS-44 owns adoption evidence, CAS-506 owns exclusive repair, and CAS-145 can exercise the resulting operator contract. Dedicated protocol or release work if approved.
Owner questions: 1. Should the guarantee be pursued on the marker-era 26.6 and 26.8 release refs, or should those releases retain the operational rule and the remaining work move to exclusive generation-4 recovery? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-326
---

author: freeze-26.6-20261122
created: 2026-11-22 10:07
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: broad exposure, understood and safe fix).
Workaround: Follow the operational rule after state loss.
Consequences: A recovered GC may issue round numbers below earlier marker stamps.
Exposure: Needs loss or corruption of `gc/state` on a marker-era pool.
Fix: Unscoped; a durable-authority backport is 7-10 days.
Effect on this task: The 26.6 half is dropped; the question remains for the 26.8 marker line and generation 4.
---
<!-- COMMENTS:END -->
