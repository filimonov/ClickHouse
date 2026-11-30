---
id: CAS-441
title: Measure CAS lightweight delete latency in regression tests
status: To Do
assignee: []
created_date: '2026-11-06 22:01'
updated_date: '2026-11-30 01:25'
labels:
  - 'user-impact:none'
  - cas
  - ci
  - regression
  - 'theme:ci-stabilization'
  - 'area:testing'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:plausible'
  - 'impact:operability'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:1d'
dependencies: []
priority: low
type: task
ordinal: 544000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Measure the lightweight delete latency distribution in the regression environment.

**Why.** A 2026-11-06 regression run exceeded the 2 s test limit.

**Goal.** Choose a measured test budget for CAS and retain a visibility check.

**Details.**

- Correction: 5 s 873 ms was the scenario total, not the DELETE latency. The asserted metric was 2.2106 s, and the client command took 2.072 s. Seven of 30 archived timings exceeded 2 s.

Historical task details follow. Later evidence above corrects any stale claims.

PR 2577 @74562b9f124, job `RegressionTestsRelease / CASLightweightDelete (3)`, scenario `/lightweight delete/acceptance/delete_query_0/acceptance delete execution time` (RQ.SRS-023 ... DeleteQueryExecutionTime): the first reference DELETE exceeded the limit of 2 s. The original task misidentified the scenario total of 5 s 873 ms as the query time. Green on the previous run of the PR (02a2511744c) and on PR 2805 / PR 2812 the same day. Report: https://altinity-build-artifacts.s3.amazonaws.com/REFs/2577/merge/74562b9f1244f2b7b585c255106316f4ddabb2d6/regression/x86_64/with_analyzer/zookeeper/without_thread_fuzzer/lightweight_delete3/cas/nice-new-fails.log.txt
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Measure the DELETE latency distribution on a cas disk in the regression environment and decide whether the 2 s acceptance limit holds for CAS or the scenario needs a CAS-specific budget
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
2026-11-10: PR 2801 @3963b4f40ec: both lanes red on all three `delete_query_N/acceptance delete execution time` scenarios together with the `immediate removal` bar (CAS-340); the two earlier runs of the same PR (@945b634, @083b575, same server code) were green on both. Slow-runner correlation; the per-part S3 cost model is recorded in CAS-340.

2026-11-30, PR 2974 head b5edc12cfc0: regression cas_s3_cache_lightweight_delete_3 failed on '/lightweight delete/acceptance/delete_query_1/acceptance delete execution time' with 2.0996 s against the assert execution_time < 2; the job finished normally (4267 s), no hang. Earlier heads passed; their margin to 2 s is not known. Open: read the execution_time of three passing heads to tell noise from a slowdown. Evidence: tmp/ci-2974/r4/TRIAGE.md.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: Task text only: 5.9 s against the 2 s limit on PR 2577; the 2026-11-10 note shows the scenarios failing together with the immediate removal bar on slow runners. Changes: area set to testing; size unset -> small (S): measure, then decide on a CAS-specific budget; risk set to low; confidence set to plausible; impact:operability; type bug -> task: a measurement that decides a budget. Size: S. Links: Related to CAS-340 (per-part S3 cost model). Would settle it: DELETE latency distribution on a CAS disk in the regression environment (acceptance criterion 1).
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 6–8 h + CI.
Assessment: size S, estimate 6–8 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: schedule: Use the archived distribution to retire 2 s as a shared-runner CAS gate and qualify a controlled budget with CAS-340.
Finding: PR 2577 measured 2.21 s; 5.873 s was scenario total. Seven of 30 archived CAS timings missed the 2 s bar.
Remaining work: Pin the ClickHouse binary and TestFlows commit. Run the three prespecified predicates on fresh identical fixtures in plain, CAS and CAS-cache modes, alternating order on matched x86 and ARM runners. Fix the delete mode and synchronous setting, record active and mutated parts, and keep the visibility check. Use a monotonic timer.
Links: Share the measurement and suite patch with CAS-340 while retaining both workload oracles. CAS-431 covers cancellations and artifact capture. CAS-450 tracks CI disposition. No prerequisite for a scoped external-suite stabilization commit.
Owner questions: 1. Is 2 s an operator-facing target that CAS must meet in a controlled benchmark, or a TestFlows threshold that may be scoped to plain storage with a measured CAS-specific target?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-441
---
<!-- COMMENTS:END -->
