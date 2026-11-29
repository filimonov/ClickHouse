---
id: CAS-18
title: Measure the cost of the mandatory blob HEAD
status: To Do
assignee: []
created_date: '2026-08-23'
updated_date: '2026-11-22 00:59'
labels:
  - 'user-impact:none'
  - 'area:write-path'
  - 'risk:low'
  - 'confidence:solid'
  - 'needs:measurement'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'estimate:2-3d'
dependencies:
  - CAS-17
references:
  - >-
    docs/superpowers/cas/2026-08-22-unconditional-blob-publication-performance.md
documentation:
  - >-
    docs/superpowers/cas/2026-08-22-unconditional-blob-publication-performance.md
priority: low
type: research
ordinal: 24000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Measure the fixed blob-publication policy with a matched before-and-after benchmark.

**Why.** The otel.demo audit reports 7.8k HEAD misses per hour but does not attribute their latency.

**Goal.** Record and obtain owner acceptance of comparable timings and request counts.

**Details.**
- The blob-publication protocol is fixed (2026-08-23, decision-1): one HEAD before every publish decision, no conditional creation, no metadata GET on a fresh miss.
  Its performance acceptance is still open: the only measurement is target-only, not a matched pair.
  The otel.demo audit counts HEAD misses (F10: 7.8k/h, equal to `CASBlobHeadMiss`) but does not attribute blob HEAD/PUT latency (F30: fan-out threads unattributed).
  This is an acceptance record only;
  the result cannot reopen the protocol.
- Provenance: BACKLOG/performance.md#mandatory-blob-head-cost.
  Verified 2026-09-26 against aefe80eba98 and 0dbbd797792. Must not contradict decision-1. Dependency on the wide-insert remeasurement is a shared-harness judgment call (same CA-default stateless harness and baseline binary), not stated in the source.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 One benchmark run on the pre-`940b1685bf96` binary and one on HEAD, same workload and backend, with wall time and request counts
- [ ] #2 The result is accepted by the owner and linked from the report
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
First recorded: 2026-08-23 (f8b6e8a3870, by 'mandatory-blob-head-cost')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:26
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: docs/superpowers/cas/2026-08-22-unconditional-blob-publication-performance.md frontmatter: 'Target-only S41 measurements and the blocked matched performance acceptance'; section 'Baseline provenance audit' rejects the available baseline binaries. Changes: none.
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 1.5–3 days + build time.
Assessment: size S -> M, estimate 1.5–3 days (bucket 2-3d), complexity medium, risk low, certainty high.
Recommendation: schedule: Pair the historical pre-change binary with current HEAD for acceptance and add its immediate successor if the owner needs a protocol-change estimate.
Finding: Task and report name different pre-change commits. HEAD drops markers, so a historical-to-HEAD run measures more than HEAD.
Remaining work: Agree on the historical source boundary up front. Use fresh independent prefixes and exact binary IDs, matching compiler and build mode, endpoint/dialect, host limits, workload, sweep/merge quiet windows and profiling overhead. Capture at least three pairs with alternating binary order per the report. Include small pure-fresh and Wide cold-mixed/duplicate legs. Validate row counts, parts and checksums on both binaries.
Links: CAS-17 shares the current local-staging arm and S41 resets. It is a declared dependency and can share a measurement session without waiting for the remote-staging variant. CAS-176 and CAS-487 explain other write-path deltas.
Owner questions: 1. Which historical line defines acceptance: the task's `2649bce42db` or the August report's `5147dc4e963`? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-18
---
<!-- COMMENTS:END -->
