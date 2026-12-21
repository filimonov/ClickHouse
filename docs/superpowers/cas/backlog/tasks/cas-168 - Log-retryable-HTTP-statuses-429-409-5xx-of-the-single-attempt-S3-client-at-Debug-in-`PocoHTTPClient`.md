---
id: CAS-168
title: Reduce retryable S3 status log noise
status: To Do
assignee: []
created_date: '2026-09-05'
updated_date: '2026-12-21 18:34'
labels:
  - 'user-impact:medium'
  - 'area:observability'
  - 'area:backend'
  - 'area:upstream'
  - 'complexity:small'
  - 'risk:low'
  - 'touches:upstream-code'
  - 'confidence:solid'
  - 'origin:soak'
  - 'origin:otel-demo-audit'
  - 'origin:canary'
  - 'impact:operability'
  - 'upstream:unverified'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:1d'
milestone: m-7
dependencies: []
references:
  - src/IO/S3/PocoHTTPClient.cpp
  - src/IO/S3/Client.h
  - docs/superpowers/cas/2026-09-04-single-attempt-client-log-level-proposal.md
documentation:
  - docs/superpowers/reports/2026-09-25-otel-demo-cas-s3-budget-audit.md#f28
  - docs/superpowers/cas/umbrella-roadmap.md
priority: low
type: upstream
ordinal: 214000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Successful CAS retries can leave misleading errors in the server log.

**Example.** A GCS smoke produced 174 and 161 error lines per node in 8 minutes.

**Goal.** Log retryable statuses at Debug for the single-attempt client.

**Details.**

Historical evidence and implementation context:

Every 429 / 409 that the CAS engine resolves and reissues still prints `<Error> AWSClient: Response status: 429, Too Many Requests` from `PocoHTTPClient::makeRequestInternalImpl`'s status branch (`src/IO/S3/PocoHTTPClient.cpp:740`, the `HTTP_NOT_FOUND != status_code || !is404Expected()` arm), same on both branches.
GCS smoke 2026-09-05: 174 / 161 such Error lines per node in 8 minutes. otel.demo: ~110 `409 Conflict` Error lines per day (audit F28), part of the ~3k lines/day of conditional-write noise in roadmap §3.
The two thrown-exception sites were demoted already (`08c2a2ec25e`, `7ec4d8b0c39`); this is the third site of the 2026-09-04 log-level proposal.
Fix, about ten lines: a `bool single_attempt` in `PocoHTTPClient`, set in the `PocoHTTPClientConfiguration` constructor (`:222`, next to `s3_use_adaptive_timeouts`) by `dynamic_cast<const SingleAttemptRetryStrategy *>(retryStrategy.get())` (`src/IO/S3/Client.h:374`); the bare-config constructor (`:240`) leaves it false.
In the log branch: single-attempt and status 429 / 409 / 5xx go to Debug; other 4xx stay Error. Retries and outcomes are untouched.

Provenance: BACKLOG/gcs.md#single-attempt-client-status-error-log-site (incl. its 409 log bullet). Roadmap §3 'Log noise on conditional writes' also names the `WriteBufferFromS3: Nothing to abort` / `was canceled` pair, which no backlog item carries; not added here. Verified 2026-09-26 against 8b87aa15d21 and 8d62c314ec1.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A `PocoHTTPClient` gtest on `TestPocoHTTPServer` shows a 429 at Debug for a single-attempt client and at Error for an ordinary one; the same for 409
- [ ] #2 A GCS smoke shows zero `Response status: 429` at Error and the same 429 count at Debug
- [ ] #3 Non-retryable 4xx on a single-attempt client still log at Error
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
First recorded: 2026-09-05 (6b752525a36, by 'single-attempt-client-status-error-log-site')

2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): open. Evidence: `PocoHTTPClient.cpp:783-787` still `LOG_ERROR "Response status"` for 429/5xx; no `single_attempt` flag. 412 and declared 409 log at Info (lines 767, 771), declared 404 silent; not Debug and not the requested rule. Left: Flag, 429/409/5xx to Debug, gtest, GCS smoke. Priority high -> low: what is left is a measurement, a stand run, a test or diagnostics.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 src/IO/S3/PocoHTTPClient.cpp:741 still LOG_ERROR(log, "Response status: ...") and grep single_attempt in that file finds nothing. Changes: impact:operability. Pointers stale: PocoHTTPClient.cpp:740 is now :741; :222, :240 and Client.h:374 not rechecked. Would settle it: Upstream search for SingleAttemptRetryStrategy returned no PRs, but that class may exist only in this fork, so the search says nothing about upstream.. Upstream: unverified.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 5–8 h + CI.
Assessment: size S, estimate 5–8 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Demote the specified attempt-status messages on the semantic single-attempt profile and pin the severity and outcome in a transport test.
Finding: The HTTP status branch still emits Error on both lines, after the upload and network exception sites were demoted.
Remaining work: Cache the strategy-type predicate in the typed `PocoHTTPClient` constructor, default false for the bare config. At the generic status site select Debug for 409, 429 and 500–599 on that profile. Keep the hunk in the transport logger and leave exception, response, retry, metrics, format, and request ordering intact. In `src/IO/S3/tests/gtest_aws_s3_client.cpp` use a real response fixture.
Links: No prerequisite. CAS-175 lists this as a dependency for the full noise reduction and owns two separate Info lines. CAS-354 is the expected-404 sibling. CAS-299 owns terminal retry accounting and CAS-402 owns harness classification.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-168
---
<!-- COMMENTS:END -->
