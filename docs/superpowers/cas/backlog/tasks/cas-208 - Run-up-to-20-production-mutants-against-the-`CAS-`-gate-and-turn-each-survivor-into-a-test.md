---
id: CAS-208
title: Check whether CAS tests detect production mutations
status: To Do
assignee: []
created_date: '2026-09-03'
updated_date: '2026-11-22 01:00'
labels:
  - 'user-impact:none'
  - 'area:testing'
  - 'complexity:medium'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:review'
  - 'impact:operability'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'estimate:2-3d'
milestone: m-8
dependencies: []
references:
  - utils/cas-gate/run_cas_gate_per_suite.sh
documentation:
  - docs/superpowers/cas/2026-09-03-test-vacuity-audit.md
  - docs/superpowers/specs/2026-09-02-cas-backend-token-contract-design.md
priority: low
type: task
ordinal: 265000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Run the deferred mutation battery against the CAS test gate.

**Why.** A test can pass without detecting the behavior it claims to cover.

**Goal.** Record each result and add tests for surviving mutations.

**Details.**
- The request-contract migration rewrote most CAS unit tests.
  The static vacuity audit (`docs/superpowers/cas/2026-09-03-test-vacuity-audit.md`) ranked tests DISCRIMINATING / WEAK / TAUTOLOGICAL with a killing mutant each;
  the dynamic half was never run (deferred by the user 2026-09-03).
  A mutant no test kills is a hole in the suite.
  Procedure: one-line production mutants only, one incremental `build_debug` build and one `CAS*` run each, revert and check `git status --porcelain -- src` is empty before the next.
  Cost: ~3-4 hours of a cheap agent, sequential.
  An abort in the debug build counts as killed by an assertion.

- Provenance: BACKLOG/testing-and-ci.md#cas-unit-test-mutation-battery;
  verified 2026-09-26 (no battery report exists).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A table records each mutant, the tests expected to go red, the actual reds, and KILLED / KILLED-BY-OTHERS / SURVIVED
- [ ] #2 Each SURVIVED mutant has a new test that kills it
- [ ] #3 The report confirms or refutes each TAUTOLOGICAL or WEAK verdict of the static audit, and a final clean `CAS*` gate proves the tree is restored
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
First recorded: 2026-09-03 (9add32a2e9f, by 'cas-unit-test-mutation-battery')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:24
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: No mutation-battery report found under master docs/superpowers/cas or docs/superpowers/reports (name search 'mutat' returns nothing); the task records the dynamic half as never run.. Changes: impact:operability. Would settle it: A search by content rather than by file name for a mutant table..
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged: The battery has no located result, and the September candidate list needs rebasing onto current behavior.
Size: M (unchanged). Estimate: 6–10 h + survivors and gates.
Assessment: size M, estimate 6–10 h (bucket 2-3d), complexity medium, risk low, certainty high.
Recommendation: schedule: Rebaseline the mutation inventory on intent HEAD and time a representative incremental build before committing to the full matrix.
Finding: No battery result found. One weak test retired, one fixed at the accessor, and record-stream sorting still happens in the fixture.
Remaining work: Use an isolated disposable checkout and a configured debug build with a gate sourced from that same checkout. Record the clean baseline, reclassify the 24 suggestions as applicable, superseded or too broad, and select up to 20 minimal compilable changes. Keep each temporary patch, binary provenance and per-suite output separate.
Links: No implementation prerequisite. CAS-200 overlaps runner temp isolation. CAS-211 overlaps baseline failure attribution. CAS-204 concerns maintaining the resulting tests.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-208
---
<!-- COMMENTS:END -->
