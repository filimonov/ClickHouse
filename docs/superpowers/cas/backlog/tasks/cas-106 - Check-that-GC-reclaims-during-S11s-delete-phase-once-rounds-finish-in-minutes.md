---
id: CAS-106
title: "Measure GC reclamation during the S11 delete phase"
status: To Do
assignee: []
created_date: '2026-07-13'
updated_date: '2026-11-22 01:00'
labels:
  - 'user-impact:none'
  - 'area:gc'
  - 'area:soak'
  - 'risk:low'
  - 'confidence:plausible'
  - 'needs:measurement'
  - 'origin:soak'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:defer'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'estimate:2-3d'
milestone: m-1
dependencies:
  - CAS-29
references:
  - utils/ca-soak/scenarios/cards/s09_s11_mutations.py
documentation:
  - docs/superpowers/specs/2026-09-25-cas-gc-rounds-in-minutes-design.md
priority: low
type: task
ordinal: 144000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Measure reclaimed bytes during the full-scale S11 delete phase.

**Why.** A previous run accumulated pool bytes until the delete phase ended.

**Goal.** Confirm that reclamation keeps up after the planned GC changes, or identify the blocking phase.

**Details.**
- In S11 at scale, GC did not reclaim while the delete phase ran; pool bytes grew until after it ended.
  Same O(N) GC-lag family as the rounds-in-minutes spec, but not shown to be fixed by it.

- Provenance: BACKLOG/performance.md#scale-findings [S11 capacity]. Verified 2026-09-26 against dd0ed2f263a.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 S11 at full scale on a build with spec stages B and C shows reclaimed bytes growing during the delete phase
- [ ] #2 If it does not, the stage that blocks reclaim is named and a GC task is filed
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
First recorded: 2026-07-13 (45a6c8ee2b6, by 'S11 capacity')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:25
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: Blocked by its own precondition: spec stages B and C are not shipped (global ref LIST in place, CasGc.h:1010; no cas_gc_round_deadline_sec in src), so the measurement cannot run yet. Changes: none. Links: depends on CAS-29 (already stated). Would settle it: an S11 full-scale run on a build with stages B and C.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 8–12 h + stand time.
Assessment: size S -> M, estimate 8–12 h (bucket 2-3d), complexity medium, risk low, certainty high.
Recommendation: defer: Instrument the delete window and take a current baseline when stand time is available, then run the acceptance measurement once the stage B/C successors land.
Finding: Archived CI-scale S11 deleted bodies in scheduled GC. It lacks an explicit delete window and byte accounting.
Remaining work: Mark the interval from the first DELETE submission to the last workload round's mutation barrier. Capture per-node part removal/ref-drop progress, scheduler trigger and authority, complete phase telemetry and exact blob-body DELETE outcomes during that window. Count stored sizes only for confirmed `Removed` incarnations from a matched exact HEAD observation or equivalent native endpoint trace.
Links: Depends on CAS-29, especially CAS-29.1/29.6 and CAS-29.10/29.11 or their successors. CAS-83 changed the removal workload cost. CAS-491 can affect first-fold latency. CAS-105 shares S11's insert shape. No downstream implementation is blocked.
Owner questions: 1. If stage C is replaced, should the gate accept a full-scale measured throughput and round-latency target on its successor, or wait for the original deadline semantics?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-106
---
<!-- COMMENTS:END -->
