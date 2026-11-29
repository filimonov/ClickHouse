---
id: CAS-192
title: "Measure ref-state copy costs at different precommit counts"
status: To Do
assignee: []
created_date: '2026-07-21'
updated_date: '2026-11-22 01:00'
labels:
  - 'user-impact:none'
  - 'area:ref-ledger'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:solid'
  - 'needs:measurement'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:1d'
dependencies: []
references:
  - R/Pool/CasRefProtocol.h
  - R/benchmarks/benchmark_cas_ref_protocol.cpp
priority: low
type: research
ordinal: 249000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Measure how copying a ref table changes as pending precommits accumulate.

**Why.** The existing one-precommit fixture cannot show the cost of copying many precommits.

**Goal.** Record a precommit-count sweep before selecting a copy-on-write design.

**Details.**
- `RefTableState::precommits` is a plain `std::set` (`R/Pool/CasRefProtocol.h:254`), deep-copied per scratch copy; it is bounded only by the ~64 MiB admission byte budget, not the 1,000-op cap.
- Every "O(1) ~58 ns copy" benchmark used a one-precommit fixture (`benchmark_cas_ref_protocol.cpp:151-178`); only row-count sweeps exist.
- Run a precommit-count sweep (1, 100, 10,000) first. CAS-78 (`CAS-78`) lists copy-on-write as an option and needs this number.
- Provenance: BACKLOG/ref-protocol.md#ref-ledger-consult-followups-2026-07-21 (precommits std::set). Verified 2026-09-26 against b1c34d03479 and 0dbbd797792.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `benchmark_cas_ref_protocol.cpp` has a precommit-count sweep and its results are recorded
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
First recorded: 2026-07-21 (cf79e86b970, by 'ref-ledger-consult-followups-2026-07-21')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:24
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: Pool/CasRefProtocol.h:321 precommits is still a plain std::set; benchmarks/benchmark_cas_ref_protocol.cpp:151-178 builds a synthetic snapshot with one precommit, no precommit-count sweep seen in grep. Changes: none. Links: feeds CAS-78 (copy-on-write option needs this number). Pointers stale: CasRefProtocol.h:254 now :321; benchmark moved to ContentAddressed/benchmarks/. Would settle it: whether the benchmark has a precommit-count sweep under a name not matching 'precommit' (grep was case-insensitive on that word only).
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 4–7 h + gates.
Assessment: size S, estimate 4–7 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: schedule: Measure copy and preview costs at fixed committed cardinality before choosing the CAS-78 implementation.
Finding: All copy cases begin with one precommit. Sweep resident binds independently of committed refs and sanitizer scan cost.
Remaining work: Extend the synthetic fixture with an explicit count while preserving the one-precommit default for the historical series. Hold committed population fixed initially (10k) and measure 1, 100 and 10k precommits, with distinct canonical realistic names and manifest IDs, sorted rows and materialized bases. Keep fixture construction outside timing, validate actual counts and budgets, and retain the same promotion target at every point.
Links: No prerequisite. Unblocks the representation choice in CAS-78. CAS-195 owns the full-state debug/sanitizer scan and CAS-191 shares fixtures. One independent benchmark commit is practical, with low stabilization urgency.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-192
---
<!-- COMMENTS:END -->
