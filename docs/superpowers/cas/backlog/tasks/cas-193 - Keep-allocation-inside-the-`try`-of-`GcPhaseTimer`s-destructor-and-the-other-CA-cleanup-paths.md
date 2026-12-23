---
id: CAS-193
title: Keep cleanup allocations inside exception handlers
status: Done
assignee: []
created_date: '2026-08-21'
updated_date: '2026-12-23 00:10'
labels:
  - 'user-impact:medium'
  - 'area:gc'
  - 'area:ref-ledger'
  - 'complexity:small'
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
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'estimate:1d'
dependencies: []
references:
  - R/Gc/CasGcPhaseTimer.h
  - R/Backend/CasProbe.cpp
  - R/Pool/CasMountRuntime.cpp
priority: low
type: chore
ordinal: 250000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** An allocation failure during GC instrumentation can terminate the server.

**Example.** `GcPhaseTimer` allocates event names in its destructor before entering `try`.

**Goal.** Make cleanup paths handle allocation failures without changing their intended behavior.

**Details.**
- Current review: Gc/CasGcPhaseTimer.h:54-75 builds the record before the sink try block.
- Correction: The precise other cleanup paths still need individual verification.
- Historical account and provenance (the earlier line numbers and claims reflect the recorded review):
  - `~GcPhaseTimer` (`R/Gc/CasGcPhaseTimer.h:54-75`) builds a `GcPhaseRecord`, moves a `std::map` and emplaces per-counter `String`s outside its one `try`, which wraps only the sink call.
  - The same class exists in `CasProbe.cpp`'s cleanup lambdas, `CasMountRuntime.cpp`, and a fail-closed branch of `CasRefLedger.cpp`.
  - Wrap or pre-size; no behaviour change.
  - The sibling with a real terminate path is `noexcept-ref-drop-erase-view-inside-try`.
  - Provenance: BACKLOG/ref-protocol.md#noexcept-allocation-hardening residual (2031-triage CAS-018).
  - Verified 2026-09-26 against b1c34d03479 and 0dbbd797792.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [x] #1 `~GcPhaseTimer` builds its record and calls the sink inside one `try`.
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
- First recorded: 2026-08-21 (d8c5e8de79a, by 'noexcept-allocation-hardening')

2026-12-01: the guard audit of five sibling cleanup sites moved to CAS-599; this task now covers `~GcPhaseTimer`.

2026-12-01: done in the stabilization branch work/antalya-26.8/cas-stabilization-small-clean, commit 3a203fe9d2ab; not pushed yet. Spec and reviews: tmp/stab/batch-03/.

Reopened 2026-12-18. The fix was committed only on the local branch `work/antalya-26.8/cas-stabilization-small-2` (never pushed, no pull request) and is not in `antalya-26.8` at `8d82ccf86e4c`. Owner decision 2026-12-18: a narrow corner case; it stays in the backlog and is not carried over with the cleanups, tests and docs of that branch. Source commit `ef4da03e2e4f`; it needs rework: the base already builds the record inside `try` (`Gc/CasGcPhaseTimer.h:94-104`), 4 of 10 old lines remain.

2026-12-23, checked at 65159a3eefb0. Met. The destructor of `GcPhaseTimer` builds the record and calls the sink inside one `try`; only a `noexcept` call is outside.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:18
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 Gc/CasGcPhaseTimer.h:54-75: ~GcPhaseTimer still builds GcPhaseRecord, moves the map and emplaces Strings outside the try, which wraps only sink(rec). Changes: impact:availability.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 6–8 h + CI.
Assessment: size S, estimate 6–8 h (bucket 1d), complexity medium, risk low, certainty high.
Recommendation: stabilization PR: Guard phase-row construction and the confirmed failure-path diagnostics while keeping cleanup decisions intact.
Finding: Phase-row assembly still allocates in a destructor. Probe cleanup is guarded, but failed-create logging can still throw.
Remaining work: Put all destructor record assembly and emission in one catch-all region after the empty-sink check. Guard logging at its call site in the identified mount catch handlers and the failed-creation cancellation catch, including logger lookup and argument construction. Keep the existing fence, worker exit/assertion and remount-retry behavior.
Links: No prerequisite. CAS-180 owns the part-folder rollback gap and its diagnostics, and CAS-113 owns post-publish cache work. CAS-134 and CAS-135 also touch phase instrumentation.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-193
---
<!-- COMMENTS:END -->
