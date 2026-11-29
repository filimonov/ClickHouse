---
id: CAS-471
title: Investigate a connection reset in the dictionary kill test
status: To Do
assignee: []
created_date: '2026-11-12 21:36'
updated_date: '2026-11-22 00:59'
labels:
  - 'user-impact:none'
  - 'area:ci'
  - 'origin:ci'
  - 'theme:ci-stabilization'
  - 'confidence:speculative'
  - groomed-20261121
  - 'groom-20261121:unclear'
  - 'groom-20261121:certainty-low'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:unclear'
  - 'deep-20261122:defer'
  - 'deep-20261122:certainty-medium'
  - 'complexity:small'
  - 'difficulty:medium'
  - 'risk:low'
  - 'estimate:1d'
dependencies: []
priority: low
ordinal: 576000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Investigate a connection reset in the dictionary query cancellation test.

**Why.** One MSan CI run failed, but the failing HTTP request and its cause are unknown.

**Goal.** Collect request-level and server evidence if it recurs, then classify the failure.

**Details.**
- The earlier attribution to `KILL QUERY` is unverified. The shell trace also includes `DROP DICTIONARY`; either request could have emitted the error.
- Job 131345479210 (MSan cas s3 storage 2/3): FAIL after 128 s, stderr `curl: (56) Recv failure: Connection reset by peer` during the HTTP test while clickhouse-test shed workers at 82 to 88 percent server memory. The test uses no table. Not seen on base runs 43246617309 and 43091569224. Cause unknown; CAS relation unknown. One occurrence: root-cause when it repeats or when the lane uploads server logs on timeout. PR https://github.com/Altinity/ClickHouse/pull/2831 @d8cbdfae3ec, run 43248330323; triage tmp/prbundle/wave1/ci/triage.md.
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
created: 2026-11-21 08:25
---
Grooming 2026-11-21. Verdict: unclear (low). Evidence: tmp/prbundle/wave1/ci/triage.md: one occurrence (job 131345479210), test touches no table, failed while workers shed at 82-88% server memory, not on either base run; ci2 triage shows no repeat. Changes: confidence set to speculative. Links: related: CAS-223 (MSan cas s3 shards time out, shedding). Would settle it: a second occurrence or the server log of job 131345479210 (timed-out jobs upload none).
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: unclear -> unclear (medium), unchanged: shell trace narrows the failing request to KILL or DROP, but does not identify which wrote stderr or why.
Size: unset -> S (label updated). Estimate: 4–8 h after repeat + CI.
Assessment: size S, estimate 4–8 h (bucket 1d), complexity medium, risk low, certainty medium.
Recommendation: defer: Correct the attribution in the ticket and reopen diagnosis on a repeat with request-level evidence.
Finding: Trace shows KILL returns promptly and reload takes 120 s. The visible reset is unattributed between KILL and DROP.
Remaining work: On recurrence, retain timestamp, status and response for each HTTP phase, the exact dictionary and query IDs, the target native client's completion reason, server error and query logs, and cgroup memory/OOM evidence. Prefer an inner budget with time left for artifact collection under CAS-223. Run the existing `03985_kill_query_dict_load` alone and in matched CAS-S3 and ordinary MSan shards under comparable load.
Links: Related to CAS-223 for shard capacity and artifact retention and CAS-450 for CI tracking. Neither performance tuning nor another slow cancellation test establishes this leaf's cause. No hard dependency or unblock.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-471
---
<!-- COMMENTS:END -->
