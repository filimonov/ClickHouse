---
id: CAS-71
title: "Decide the remaining hot-key lane improvements"
status: To Do
assignee: []
created_date: '2026-09-04'
updated_date: '2026-11-22 10:08'
labels:
  - 'user-impact:medium'
  - 'area:ref-ledger'
  - 'complexity:epic'
  - 'risk:high'
  - 'touches:protocol'
  - 'confidence:plausible'
  - 'needs:measurement'
  - 'needs:decision'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'difficulty:high'
  - 'estimate:more'
  - '26.6:out-by-freeze'
dependencies:
  - CAS-70.3
references:
  - 'https://github.com/Altinity/ClickHouse/issues/2343'
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Backend/CasHotKeys.cpp
documentation:
  - docs/superpowers/specs/2026-09-04-cas-hot-key-write-lane-design.md
priority: medium
type: design
ordinal: 91000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** The shared reference catalog can become a write hotspot during table creation and removal.

**Example.** Issue #2343 recorded a catalog update giving up while queued.

**Goal.** Complete each gated phase B improvement or record why it is unnecessary.

**Details.**
- `ref_catalog` is one pool-global object mutated on every CREATE/DROP; phase B is the roadmap's answer to the remaining write hotspot (issue #2343).
- Designed to spec revision 26 (`26bde9f9604`), deferred by owner on 2026-09-04, not started.
- Phase A fixed the seams so no sub-item reopens callers: `submit`'s signature, `Decide = DecideOnObject`, the engine `WriteResult`, the caller's `Conflict` loop, the queue with the guard as sole remover.
- Each subtask has its own gate; none starts on the documentation's say-so.
- Rules for the next design round (26 revisions in one day, findings never below eight per round): a review revision only removes or tightens; a new feature costs its own revision; prose slips are MINOR; after three rounds the remaining questions are answered by code and tests.
- Provenance: BACKLOG/performance.md#hot-key-lane-phase-b; roadmap §2 'Catalog write hotspot'.
- Verified 2026-09-26 against 59494ebf366 and 0dbbd797792.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Each subtask is either Done or closed with its gate's measured no-go recorded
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
First recorded: 2026-09-04 (879aadde73a, by 'hot-key-lane-phase-b')

Issue #2343 evidence: `CAS ref catalog 'data/cas/ref_catalog' update: gave up at the policy deadline after zero attempt(s)` — the lane then started the caller's 90 s deadline before queueing (`Backend/CasHotKeys.cpp:62-142`, per the issue), so a waiter behind a stuck holder could expire without sending a request. Since PR #2970, queue wait and requests bind separate `cas_request_window_ms` windows instead of a frozen 90 s policy deadline. The replication-queue `num_tries` amplifier (charged before `trySchedule`, `ReplicatedMergeTreeQueue.cpp:2019`, unchanged on antalya-26.6) is tracked upstream as https://github.com/ClickHouse/ClickHouse/issues/122106.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: epic: children CAS-71.1 to 71.5 all To Do; CasHotKeys.h has no combining or clamp-deadline support; gate dependency CAS-70.3 still To Do. Changes: label needs:decision. Links: children CAS-71.1 .. CAS-71.5; gated on CAS-70.3. Owner question: Phase B was deferred by the owner on 2026-09-04: does it stay deferred, or is a measurement (CAS-70.3) to decide it now?
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: one legacy checkpoint premise is gone on 26.8, and the umbrella conflates independent gates.
Size: XL (unchanged). Estimate: 14–22 days if all gates go.
Assessment: size XL, estimate 14–22 days (bucket more), complexity high, risk high, certainty high.
Recommendation: rewrite the task: Track independent decisions for combining, GCS spacing and GC lease writes, and deliver the catalog erase through CAS-321.3 under its own evidence.
Finding: Split combining, GCS pacing and GC erase gates. A cached gc/state decline can arm a lease steal inside one tick.
Remaining work: - CAS-71.1/.2: Gate combining on CAS-70.3's paired tail timings. If approved, bind a scoped operation deadline across nested verbs while preserving lease/fence precedence and the owner's CAS-343 transport deferral. Use the same mutex for taking a member and its departure. Preserve per-member admission and landed-batch settlement. Port revision 26 tests 1–4, 12, 16 into `gtest_cas_hot_keys.cpp`, adding nested read expiry and a budget restore case.
Links: CAS-70.3 gates combining, CAS-69 is shipped, and CAS-343 covers in-flight transport. CAS-321.3 and CAS-71.4 are one change, with CAS-463 covering the drain symptom and CAS-463.1 the independent fold-with-debt policy. Use CAS-172 for the GCS gate.
Owner questions: 1. Should CAS-70.3 now be scheduled to decide combining, or should combining and its general clamp stay deferred? 2. May CAS-321.3 / CAS-71.4 proceed with a frozen policy passed explicitly through the authority path, or must it wait for CAS-71.1? 3.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-71
---

author: freeze-26.6-20261122
created: 2026-11-22 10:08
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences).
Workaround: No defect that users hit.
Consequences: Catalog and checkpoint write contention (performance).
Exposure: Busy pools.
Fix: 14-22 working days.
Effect on this task: The legacy 26.6 checkpoint scope is dropped; the umbrella continues for 26.8.
---
<!-- COMMENTS:END -->
