---
id: CAS-175
title: Quiet expected S3 cancellation messages
status: To Do
assignee: []
created_date: '2026-09-26 07:42'
updated_date: '2026-12-21 18:34'
labels:
  - 'user-impact:high'
  - 'area:observability'
  - 'area:backend'
  - 'risk:low'
  - 'touches:upstream-code'
  - 'confidence:solid'
  - 'origin:canary'
  - 'origin:otel-demo-audit'
  - 'impact:operability'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'complexity:small'
  - 'difficulty:medium'
  - 'estimate:1d'
milestone: m-7
dependencies:
  - CAS-168
references:
  - src/IO/WriteBufferFromS3.cpp
documentation:
  - docs/superpowers/reports/2026-09-25-otel-demo-cas-s3-budget-audit.md
  - docs/superpowers/cas/umbrella-roadmap.md
priority: low
type: bug
ordinal: 228000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Expected conditional writes add cancellation messages to the server log.

**Example.** A deduplication response of `412` can produce `Nothing to abort` and `WriteBufferFromS3 was canceled`.

**Goal.** Log expected cancellations at Debug while preserving real failure diagnostics.

**Details.**
- On the canary every expected conditional-write outcome (412 dedup, 409 two replicas on one `_ckpt`) prints three lines: the `AWSClient: Response status` line (CAS site, task `single-attempt-status-log-level`) plus `WriteBufferFromS3: Nothing to abort` (`src/IO/WriteBufferFromS3.cpp:475`) and `WriteBufferFromS3 was canceled`; ~3k lines per day, more than half of the server log (audit F28, roadmap section 3).
  The cancel pair is a deliberate CAS cancel, not an error: log both at Debug when the write was cancelled by a conditional-write outcome.
  Upstream-touching change: keep the hunk minimal and portable (fork patch rules).
- Provenance: umbrella-roadmap.md section 3 (log noise on conditional writes) + audit F28; no topic file carried it (u12 review, 2026-09-26).
- Current code logs both cancellation messages at Information, not Warning or Error (`WriteBufferFromS3.cpp:306-310,492`).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 An expected 412/409 conditional write logs both `WriteBufferFromS3` cancellation messages at Debug, not Information
- [ ] #2 A real upload failure still logs the abort at its current level
- [ ] #3 The otel.demo server log drops the WriteBufferFromS3 pair from its top lines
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

2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): open. Evidence: `WriteBufferFromS3.cpp:322` ("was canceled") and `:506` ("Nothing to abort") are `LOG_INFO`; no conditional-write distinction. Left: Demote on conditional refusal, keep real aborts, test. Priority high -> low: what is left is a measurement, a stand run, a test or diagnostics.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: cas-pr1 src/IO/WriteBufferFromS3.cpp:306-309 ("was canceled") and :491 ("Nothing to abort") both log at LOG_INFO, not Debug, with no distinction for a deliberate conditional-write cancel. Changes: impact:operability. Pointers stale: WriteBufferFromS3.cpp:475 is now :491. Would settle it: The task says Warning/Error lines; on this branch both are Info, so AC#1 (no Warning/Error) may already hold. Needs the otel.demo log level setting to know whether Info lines are the noise being repo….
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: XS -> S (label updated). Estimate: 6–8 h + CI and observation.
Assessment: size XS -> S, estimate 6–8 h (bucket 1d), complexity medium, risk low, certainty high.
Recommendation: stabilization PR: Demote the two cancellation messages on confirmed conditional refusals and preserve actual abort and failure diagnostics.
Finding: The pair is already below Warning but still at Information, including on November GCS and AWS probe refusals.
Remaining work: Require both messages below Information and present at Debug when applicable. In `WriteBufferFromS3`, carry the classification from the failed object-creation result into cleanup so it is visible after the upload-task barrier. Require an actual request precondition and a typed 412 or canonical conditional 409. Preserve actual abort requests and severities, exception propagation, counters, retry budgets and settlement.
Links: CAS-168 is listed as a dependency but owns a different logger, so it can land independently. CAS-76 overlaps the failed PUT and owns stack capture and exception accounting. CAS-119 concerns actual multipart cleanup.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-175
---
<!-- COMMENTS:END -->
