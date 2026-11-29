---
id: CAS-464
title: Investigate a native-protocol test timeout under TSan
status: To Do
assignee: []
created_date: '2026-11-11 21:18'
updated_date: '2026-11-22 01:01'
labels:
  - 'user-impact:none'
  - cas
  - ci
  - 'area:ci'
  - 'origin:ci'
  - 'theme:ci-stabilization'
  - 'confidence:speculative'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-medium'
  - 'complexity:small'
  - 'difficulty:medium'
  - 'risk:low'
  - 'estimate:half-day'
dependencies: []
references:
  - 'https://github.com/Altinity/ClickHouse/pull/2805'
  - 'https://github.com/Altinity/ClickHouse/actions/runs/42999688750'
priority: low
type: research
ordinal: 568000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Investigate a native-protocol validation test timeout under TSan.

**Why.** The recorded failure does not show whether the server responded late or failed to respond.

**Goal.** Read the failed run's server log and classify the cause.

**Details.**
- The test uses a five-second response timeout in `tests/queries/0_stateless/04078_native_protocol_input_validation.py:180`.
- PR 2805 head `2f89c5db182`, CI run 42999688750, job `Stateless tests (amd_tsan, cas s3 storage, parallel, 1/2)`: `04078_native_protocol_input_validation` failed with `AssertionError: stage=5: timeout, result:` at `tests/queries/0_stateless/04078_native_protocol_input_validation.py:243`. Praktika reran it 94 times with the same randomized settings and all passed. Not seen in run 42921139681 on `3fa3a01203b`. Not determined: whether the server answered the invalid-stage packet late under TSan load or not at all. No server log was read.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The server log of the failed run says whether the stage-5 packet was answered and when
- [ ] #2 The cause is named: slow lane, test timeout too short for TSan, or a server defect; a fix or a follow-up task exists for it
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
Evidence: tmp/pr2805/run_42999688750/triage.md (NEW item 1); job log tmp/pr2805/run_42999688750/logs/stateless_tests_amd_tsan_cas_s3_storage_parallel_1_2.log. Listed under the umbrella CAS-450.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:25
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: tmp/prbundle/wave1/ci/triage.md (PR 2831 run 43248330323): 04078 shows only [ OK ] lines in seven logs; the only failure is the single occurrence in run 42999688750; no server log read, cause not established. Changes: confidence set to speculative; type bug -> research: task asks to find a cause; no defect is shown yet; priority medium -> low: one occurrence in run 42999688750, 94 praktika reruns pass, not seen in two later runs. Would settle it: the server log of run 42999688750 job amd_tsan cas s3 1/2 for the stage-5 packet (AC1); a second occurrence would raise confidence.
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> valid (medium), unchanged.
Size: unset -> S (label updated). Estimate: 1.5–2.5 h archive, +2–4 h if needed.
Assessment: size S, estimate 1.5–2.5 h (bucket half-day), complexity medium, risk low, certainty medium.
Recommendation: schedule: Retrieve the exact failed lane's archived server logs and classify the timeout before changing the regression or the server.
Finding: The failed shard published server-log links. The five-second timeout can cover either packet start or exception payload.
Remaining work: The gzip-compressed Praktika result in the run's `res/` directory links the exact shard's `clickhouse-server.log.zst` and `clickhouse-server.err.log.zst`. Compare both around the five seconds ending at the reported timestamp and shortly after. Separate rejection, send and socket close evidence and account for timezone and log rotation. Correlate worker stalls and host metrics from the same interval if present.
Links: Child of CAS-450. CAS-223, CAS-127 and CAS-446 provide shard/load context, and CAS-85/CAS-321.2 overlap artifact preservation. No prerequisite or stabilization code commit established.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-464
---
<!-- COMMENTS:END -->
