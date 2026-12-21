---
id: CAS-299
title: Count S3 requests that fail after retries
status: To Do
assignee: []
created_date: '2026-09-26 12:37'
updated_date: '2026-12-21 18:34'
labels:
  - 'user-impact:medium'
  - 'area:observability'
  - 'area:upstream'
  - 'complexity:medium'
  - 'touches:upstream-code'
  - 'confidence:solid'
  - 'origin:issue'
  - 'origin:canary'
  - 'impact:operability'
  - 'upstream:not-found'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:1w'
milestone: m-7
dependencies: []
references:
  - 'https://github.com/Altinity/ClickHouse/issues/2397'
  - src/IO/ReadBufferFromS3.cpp
  - src/Common/ProfileEvents.cpp
priority: medium
type: upstream
ordinal: 378000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** S3 error counts mix recovered attempts with requests that ultimately fail.

**Example.** A production replica reported 118,692 `S3_ERROR` occurrences during 24.6 hours.

**Goal.** Count final request failures separately and document what `system.errors` counts.

**Details.**
- On a healthy 2-replica production cluster (AWS us-east-1, 24.6 h) `system.errors` showed 118,692 / 31,494 `S3_ERROR` (code 499). A review read them as lost compare-and-swap races; the report counted 784 / 1,390 lost races (0.04-0.09%).
  The original review described this as 23x fewer; that factor is approximate and depends on the comparison. `S3_ERROR` tracks `ReadBufferFromS3RequestsErrors` (118,389 / 28,610); `S3SingleAttemptRetryConsultations` equals the read errors, so they were retried and recovered. `system.errors` keeps only `last_error_message` (`PreconditionFailed` on one replica, `Timeout` on the other) and `text_log` has no matching lines, so nothing an operator can read separates "hiccup" from "failed".
  Ask (core, not CAS): a counter for S3 requests that ultimately failed after retries, per verb, and a documented meaning for `S3_ERROR` in `system.errors`. `S3ReadRequestsThrottling` (1,637 on one replica) was a real throttling signal buried in the same mass.
  Explicitly not requested: lowering log levels.
  The CAS half (which counter shows contention) is an AC on CAS-2.
- Provenance: GitHub issue #2397 requests 1-2 (open), reconciled by u17-github-cas 2026-09-26.
  Request 3 (CAS contention signal) → add_ac on CAS-2; 412/409 log noise → CAS-168, CAS-175.
  Reporter's cluster is a real deployment (Boris), so origin:canary and the High floor apply.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A ProfileEvent counts S3 requests that failed after the retry strategy gave up, separately from per-attempt errors, for reads and writes
- [ ] #2 A test with transient 503s that recover leaves the new counter at zero while the per-attempt error counters move
- [ ] #3 The `system.errors` documentation states that `S3_ERROR` counts occurrences including recovered attempts
- [ ] #4 The change is shaped as an upstream pull request with a motivation outside CAS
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
Blocks CAS-289.3 (CAS Grafana dashboard v2): see docs/superpowers/specs/2026-09-30-cas-grafana-dashboards-design.md §8.

2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): partly done. Evidence: AC3 met: `docs/reference/system-tables/errors.mdx:39` "`value` counts occurrences ... caught and retried successfully ... still counted" (PR 3143). AC1, AC2 not: `src/Common/ProfileEvents.cpp:788-799` has per-attempt `S3*RequestsErrors/Throttling` only; the give-up counters `CASRequestGaveUp` (`:898`) and `CASBlobPublishGaveUp` (`:825`) are CAS-only. Left: Core counter for terminal S3 failure, test with recovered 503s, upstream-shaped PR (AC4). Priority high -> medium: the main defect is fixed or has a workaround.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:25
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: cas-pr1 src/Common/ProfileEvents.cpp has no counter for S3 requests failed after retries (only S3SingleAttemptRetryConsultations at :1041 among the relevant names); upstream search for ReadBufferFromS3RequestsErrors found two unrelated open PRs (125329, 116257). Changes: impact:operability. Links: blocks CAS-289.3; related CAS-168, CAS-175; GitHub issue 2397. Would settle it: Not checked whether an existing upstream or fork event already counts exhausted-retry failures under a name that does not contain 'Fail'; a grep for the retry strategy's give-up path in src/IO/S3 wou…. Upstream: not-found.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: M (unchanged). Estimate: 3–4 d.
Assessment: size M, estimate 3–4 d (bucket 1w), complexity medium, risk low -> medium, certainty high.
Recommendation: schedule: Define and instrument a terminal client-request outcome upstream, with explicit limits on what the CAS dashboard can infer from it.
Finding: No terminal counter found. SDK consultation, client completion and buffer/CAS failure are different boundaries.
Remaining work: Define one failed outcome at the public `S3::Client` operation boundary after its internal SDK and client retries/settlement. Prefer read/write events using the existing direction convention, with matching disk variants if needed for the intended reader. Instrument common wrapper exits once, capture the separate HEAD routes including early returns, and count multipart completion only after its existing settlement.
Links: Unblocks the S3 terminal-failure panel in CAS-289.3 once the scope is agreed. CAS-2 owns contention, CAS-168 and CAS-175 own severity, and CAS-169 owns attempt-level throttles by key class. No blocking dependency.
Owner questions: 1. Should #2397 count failed client operations (recommended upstream first scope) or failed higher-level storage operations including streamed-body retries and CAS reissues? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-299
---
<!-- COMMENTS:END -->
