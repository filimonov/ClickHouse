---
id: CAS-467
title: "Remove the soak proxy throughput bottleneck"
status: To Do
assignee: []
created_date: '2026-11-11 23:41'
updated_date: '2026-11-22 01:01'
labels:
  - 'user-impact:none'
  - 'area:soak'
  - 'area:testing'
  - 'area:tooling'
  - 'impact:operability'
  - 'needs:decision'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:2-3d'
dependencies: []
priority: low
type: task
ordinal: 571000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** The soak proxy can dominate performance measurements.

**Why.** One run reached 17 inserts per second through the proxy, versus 173 per second on average directly.

**Goal.** Make performance measurements representative of the object store.

**Details.**
- Current correction: the direct run averaged 173 INSERT/s; 201 INSERT/s was its best minute. The 502 count is approximate, as explained in the notes.
- `utils/ca-soak` fault proxy `s3_fault_proxy.py` is a threaded Python server that opens a new upstream connection per request. Measured 2026-11-11 (master/tmp/cas297/runs/mt100_proxy_saturated against a direct rerun): 16 writers reach 17 INSERT/s through it with p50 0.18 s, synchronized 10-45 s stalls and 10702 `502 Bad Gateway` answers (10485 CAS reissues); with the disk pointed at RustFS directly the same load gives 201 INSERT/s, p50 0.03 s, no reissue. Every soak card that uses `docker-compose-s3faultproxy.yml` measures the proxy when it reports latency, GC round time or request counts; fault-injection outcomes (error counts, lease events) are not affected. Options: keep-alive upstream connections and a process pool, or replace it with toxiproxy for hang/latency faults and keep the Python proxy for the semantic faults only.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A soak scenario through the proxy reaches at least half the direct INSERT rate, or scenarios that report latency bypass it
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
2026-11-12 correction after an independent check of the report against run data (docs/superpowers/reports/2026-11-11-cas-defaults-review.check.md.txt, a49f8a8e45f): figures in the description: 201 INSERT/s is the best minute of the direct run, the run average is 173 INSERT/s; the count of 502 answers is about 11000 lines in one server error log, not an exact proxy counter. The inflation of latency and per-log GC cost through the proxy is 10-15 times.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: utils/ca-soak/proxy/s3_fault_proxy.py:251 still opens a fresh http.client.HTTPConnection(UPSTREAM) per request inside a ThreadingMixIn server (:446); no connection reuse or pool.. Changes: impact:operability; label needs:decision. Owner question: Keep-alive plus process pool in the Python proxy, toxiproxy for hang/latency faults, or have latency-reporting scenarios bypass the proxy?
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: unset -> M (label updated). Estimate: 11–16 h bypass and attribution.
Assessment: size M, estimate 11–16 h (bucket 2-3d), complexity medium, risk medium, certainty high.
Recommendation: schedule: Require direct or explicitly shaped store routes for performance measurements and keep the HTTP proxy for S3-specific correctness arms.
Finding: Archived 16.93 vs 173.26 INSERT/s. Even disarmed, the proxy arm accumulated 23,796 CAS reissues versus 31 direct.
Remaining work: Take the bypass branch of the acceptance criterion first. Audit timing and request-budget outputs from S41, GC A/B and any proxied or mixed-route card. Verify the live disk endpoint per node at startup including `--no-reset`, record explicit direct/shaped/HTTP-fault routing and pin the effective configs. Reject timing comparisons when route proof is missing and keep fault/recovery latencies labeled with their topology.
Links: CAS-297 and CAS-107 consume valid timing evidence. CAS-321.8 already documents S11 saturation. CAS-405 and the lease children consume fault evidence. Bypass and route metadata are a harness change candidate, independent of CAS stabilization code.
Owner questions: 1. Is direct/shaped performance plus explicitly proxy-scoped correctness sufficient, or do you also need a high-load semantic fault lane qualified against the 50% threshold?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-467
---
<!-- COMMENTS:END -->
