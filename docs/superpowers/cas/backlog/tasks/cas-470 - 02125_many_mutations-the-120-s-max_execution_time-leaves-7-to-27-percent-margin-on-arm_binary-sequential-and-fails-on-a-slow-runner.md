---
id: CAS-470
title: Investigate the many-mutations test timeout on ARM
status: To Do
assignee: []
created_date: '2026-11-12 21:36'
updated_date: '2026-11-22 01:01'
labels:
  - 'user-impact:none'
  - 'area:ci'
  - 'origin:ci'
  - 'theme:ci-stabilization'
  - 'upstream:not-found'
  - groomed-20261121
  - grooming-20261121-changed
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - 'risk:low'
  - 'confidence:solid'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:defer'
  - 'deep-20261122:certainty-medium'
  - 'complexity:small'
  - 'difficulty:low'
  - 'estimate:half-day'
dependencies: []
priority: low
type: chore
ordinal: 575000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Investigate a timeout in the `02125_many_mutations` test on ARM.

**Why.** One run exceeded a query timeout on a lane without a CAS disk.

**Goal.** Measure the failing query's duration and choose a justified test limit if needed.

**Details.**
- The old title inferred 7 to 27 percent margin from 111 s and 87 s test wall times. That inference is invalid: the 120 s limit applies per query, and a later test passed in 127.27 s.
- The lane mounts no CAS disk. Job 131345853046: optimize table many_mutations final hit TIMEOUT_EXCEEDED at 120000 ms, test FAIL after 267 s. Base: lane green, the test took 111 s (run 43246617309 job 131295790510) and 87 s (run 43091569224 job 130921282554). The PR job ran 1.65 times longer overall. One occurrence. PR https://github.com/Altinity/ClickHouse/pull/2831 @d8cbdfae3ec, run 43248330323; triage tmp/prbundle/wave1/ci/triage.md.
<!-- SECTION:DESCRIPTION:END -->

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
created: 2026-11-21 08:09
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: tests/queries/0_stateless/02125_many_mutations.sh:21 and :48 still pass --max_execution_time 120; one recorded failure. Changes: size unset -> trivial (XS): one setting in one test; type unset -> chore: test-only timeout margin, no behaviour change. Size: XS. Links: Upstream PR 78123 disabled 02125_many_mutations* for Replicated database (too slow): different case, same slowness class.. Would settle it: failure frequency of 02125_many_mutations on arm_binary sequential in master history. Upstream: not-found.
---

author: grooming-20261121
created: 2026-11-21 08:24
---
Grooming 2026-11-21 (addendum): added risk:low, confidence:solid.
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> valid (medium), unchanged.
Size: XS -> S (label updated). Estimate: 1.5–3 h + CI.
Assessment: size XS -> S, estimate 1.5–3 h (bucket half-day), complexity low, risk low, certainty medium.
Recommendation: defer: Correct the timing claim and collect per-query runtimes from comparable release runs before raising the timeout for the failing statement.
Finding: The 120 s limit is per query. A later 127.27 s passing test wall time disproves the reported margin calculation.
Remaining work: From the matching plain release lanes, extract `OPTIMIZE FINAL` duration and outcome from server query logs using the test log comment and query ID. Measure the recurrence and use passing slow samples to choose a bounded limit. If the tail justifies relief, add a query-local `max_execution_time` beside `optimize_throw_if_noop` at test `:51`, keeping the 20,000-operation workload and exact reference.
Links: No prerequisites or same fix identified. CAS-450 tracks this failure, with no evidence that CAS work is blocked by it.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-470
---
<!-- COMMENTS:END -->
