---
id: CAS-76
title: "Measure and reduce stack traces for expected S3 conflicts"
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-11-22 01:00'
labels:
  - 'user-impact:medium'
  - 'area:backend'
  - 'area:upstream'
  - 'touches:upstream-code'
  - 'confidence:plausible'
  - 'needs:measurement'
  - 'impact:cost'
  - 'impact:operability'
  - 'upstream:not-found'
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
  - 'estimate:1d'
dependencies: []
references:
  - src/IO/WriteBufferFromS3.cpp
priority: low
type: upstream
ordinal: 101000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Expected S3 conflicts may waste CPU capturing stack traces.

**Example.** A 2026-09-04 test lane attributed 21% of about 280 CPU samples to stack work for expected errors.

**Goal.** Measure a busier workload and avoid stack capture for expected conflicts if warranted.

**Details.**
- `WriteBufferFromS3` logs an expected `PreconditionFailed` at Debug but still throws a full `S3Exception` (`src/IO/WriteBufferFromS3.cpp:819-831`); every `DB::Exception` captures and later symbolizes a `StackTrace`.
- On the 2026-09-04 CA-s3 stateless lane, 21% of the server's ~280 CPU samples were stack unwinding and symbolization for expected 412/404/timeout exceptions.
- Low priority: audit F18/F19 show the production-like stand latency-bound, not CPU-bound.
- Measure the share on a CPU-busier workload before shaping an upstream patch.
- Provenance: BACKLOG/performance.md#stateless-lane-wall-time-is-drop-table (target 3). Verified 2026-09-26 against 59494ebf366.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A measurement shows the stack-capture share of CPU for expected 412s on a named workload
- [ ] #2 If worth it: expected conditional-write failures carry no captured stack trace, and error logs for real failures still do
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

Identifier trace: the earliest docs mention of `DB::Exception` is 2026-06-05 (2c762c70d33); the finding itself has no record before this migration, so the creation date stays 2026-09-26.

Merged from u19c-soak (Skip stack-trace capture when a conditional S3 write gets an expected 412): Second cost of the same throw: every expected 412 increments `ErrorCodes::S3_ERROR` in `system.errors` / `system.error_log`
(the exception is constructed in `WriteBufferFromS3`, `src/IO/WriteBufferFromS3.cpp:815-831`, before CAS reclassifies it as
`PutOutcome::PreconditionFailed` in `CA/Backend/CasObjectStorageBackend.cpp:242-263`). On the 2026-07-19 5 h soak the
`S3_ERROR` last message was a blob-key `PreconditionFailed`, so the counter reads as real S3 errors on a CAS disk.
Returning the 412 as an outcome without constructing an exception fixes both the stack capture and the counter.
Provenance: utils/ca-soak/scenarios/BACKLOG.md#OPTIMIZATION OPPORTUNITY (conditional-PUT collisions inflate S3_ERROR).
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:19
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 src/IO/WriteBufferFromS3.cpp:846-860 still throws S3Exception for an expected 412 (only the log level is lowered). Changes: impact:cost; impact:operability. Pointers stale: throw site is now at WriteBufferFromS3.cpp:~856 (task says :819-831). Upstream: not-found.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged: Expected 412 still constructs an exception, and the raw HTTP status is lost along the way.
Size: S -> M (label updated). Estimate: 4–7 h gate + 12–18 h if go.
Assessment: size S -> M, estimate 4–7 h (bucket 1d), complexity medium, risk low -> medium, certainty high.
Recommendation: schedule: Measure a current 412-heavy workload first and use the resulting CPU and error-counter evidence to decide whether to change the writer contract.
Finding: Expected 412 still constructs S3_ERROR. A raw status-only 412 can also lose its conflict classification on the way to CAS.
Remaining work: Profile a named, current-build workload with real catalog contention and count exact-key wire 412s, `S3_ERROR` deltas, CPU samples in capture versus formatting, and completed mutations. Hold provider, concurrency and log level fixed. Include a control with comparable successful writes.
Links: CAS-175 shares the cancellation seam but owns log levels, including 409. CAS-232.1 overlaps upstream 412 plumbing. CAS-70.3 can share a contention workload, with separate CPU and error measurements.
Owner questions: 1. If the CPU saving is negligible but the fresh run confirms meaningful `S3_ERROR` inflation, should the typed outcome proceed as an observability fix or should the task stay deferred?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-76
---
<!-- COMMENTS:END -->
