---
id: CAS-121
title: Add HTTP health checks to soak servers
status: Done
assignee: []
created_date: '2026-09-26'
updated_date: '2026-12-23 04:26'
labels:
  - 'user-impact:none'
  - 'area:soak'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:issue'
  - quick-win
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'complexity:small'
  - 'difficulty:low'
  - 'estimate:half-day'
dependencies: []
references:
  - utils/ca-soak/docker-compose.yml
  - 'https://github.com/Altinity/ClickHouse/issues/2233'
priority: low
type: chore
ordinal: 159000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Give every soak ClickHouse service an HTTP health check.

**Why.** A service without a probe has no HTTP health status to diagnose a failure.

**Goal.** Make health status reflect failed HTTP probes using a consistent policy.

**Details.**
- Only `ch1` has the `/ping` healthcheck (`utils/ca-soak/docker-compose.yml:91-96`, added to serialize capability probes); `docker-compose-asan.yml` and `-tsan.yml` are overlays that inherit the base check; their own definitions have none.
- So "container healthy while HTTP dead" on `ch2` is vacuous, which is how issue #2233's report read.
- The existing probe uses 45 retries.
- Provenance: BACKLOG/operability-and-introspection.md#issue-2233-followups item (1); verified 2026-09-26 against dd0ed2f263a.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [x] #1 Every ca-soak compose file defines the same HTTP healthcheck on every ClickHouse service
- [x] #2 `docker compose ps` reports `ch2` unhealthy after the configured consecutive probe failures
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
First recorded: 2026-09-26 (filed during the Backlog.md migration; no earlier trace in docs/superpowers history)

Identifier trace: the earliest docs mention of `docker-compose-asan.yml` is 2026-08-04 (6cbeec21537); the finding itself has no record before this migration, so the creation date stays 2026-09-26.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: grep -c healthcheck: docker-compose-asan.yml 0, docker-compose-tsan.yml 0; other compose files have one. Changes: label quick-win.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: XS -> S (label updated). Estimate: 1–1.7 h.
Assessment: size XS -> S, estimate 1–1.7 h (bucket half-day), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Give every ClickHouse server in the effective soak configurations the same HTTP probe and make the detection bound match that policy.
Finding: Sanitizer overlays inherit the base probe. Ten leaf servers lack it, and 45 retries defeat the one-interval criterion.
Remaining work: Add the existing probe to the ten missing leaf services in the standalone configurations. Keep the startup dependencies and host-side recovery checks. Prefer keeping the existing retry tolerance and defining AC2 as an unhealthy transition after the configured consecutive failures, including probe timeout and scheduling.
Links: No prerequisite or downstream blocker found. CAS-122 shares the incident and covers driver diagnostics. CAS-123 covers receiver-side confirmation diagnostics.
Owner questions: 1. Should AC2 preserve the existing consecutive-failure tolerance, or should all probes report unhealthy after their first post-startup failure?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-121
---
<!-- COMMENTS:END -->

## Final Summary

<!-- SECTION:FINAL_SUMMARY:BEGIN -->
2026-12-23, `utils/ca-soak` in the `cas-gc-rebuild` worktree, not committed yet. All soak compose files have the `/ping` healthcheck; the ASan and TSan files are overrides and inherit it. After `SYSTEM STOP LISTEN HTTP` `ch2` became unhealthy.
<!-- SECTION:FINAL_SUMMARY:END -->
