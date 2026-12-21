---
id: CAS-76
title: 'Stop counting expected S3 answers (412, 404) as S3_ERROR'
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-12-21 17:21'
labels:
  - 'user-impact:medium'
  - 'area:backend'
  - 'area:upstream'
  - 'touches:upstream-code'
  - 'confidence:plausible'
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
  - 'area:observability'
dependencies: []
references:
  - src/IO/WriteBufferFromS3.cpp
  - tmp/intents/ux/report/REPORT.md
priority: medium
type: upstream
ordinal: 101000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Expected S3 answers are counted as errors. An operator cannot tell a healthy pool from a failing one by `system.errors`.

**Example.** On a healthy two-server stand the GC leader showed 16,400 `S3_ERROR` in 10 minutes; the other server showed 52. The last message was "The specified key does not exist. This error is expected for S3 disk." (a 404). On a production cluster one replica showed 118,692 `S3_ERROR` in 24.6 hours with 784 lost races.

**Goal.** An expected answer of the store (a 412 on a conditional write, a 404 on a probe for a key that may be absent) does not increment `S3_ERROR` in `system.errors` and does not capture a stack trace. A real failure still does both.

**Details.**
- Why it matters to the user: an alert on `S3_ERROR` fires constantly on the GC leader; the operator either gets false alarms or learns to ignore the counter. Source: usability study of 2026-11-23, finding 8 (`tmp/intents/ux/report/REPORT.md`, log line "00:33 | `system.errors`" in `tmp/intents/ux/report/LOG.md`).
- 412: `WriteBufferFromS3` logs an expected `PreconditionFailed` at Debug but still throws a full `S3Exception` (`src/IO/WriteBufferFromS3.cpp`, about line 856 on 2026-11-21); CAS turns it into `PutOutcome::PreconditionFailed` later (`CA/Backend/CasObjectStorageBackend.cpp`). The exception constructor increments `ErrorCodes::S3_ERROR`, and every `DB::Exception` captures a `StackTrace`. Returning the 412 as an outcome without constructing an exception fixes both.
- 404: the study's 16,400 were "key does not exist" answers on the GC leader, not 412. Where they are raised is NOT verified: likely reads of keys that GC and recovery expect to be absent (CAS-299 found that `S3_ERROR` tracks `ReadBufferFromS3RequestsErrors` on the production cluster). Find the throw sites first; if the 404 share is as large as the stand suggests, fixing the 412 alone will not quiet the counter.
- Second cost of the same throws, CPU: on the 2026-09-04 CA-s3 stateless lane 21% of about 280 server CPU samples were stack unwinding and symbolization for expected 412 / 404 / timeout exceptions. The production-like stand was latency-bound, not CPU-bound, so this is a secondary reason.
- Not in this task: log levels (CAS-168, CAS-175); a separate counter for requests that failed after all retries and the documented meaning of `S3_ERROR` (CAS-299).
- Provenance: BACKLOG/performance.md#stateless-lane-wall-time-is-drop-table (target 3), verified 2026-09-26; merged soak note on `S3_ERROR` inflation (2026-07-19 soak); usability study 2026-11-23.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A count on a named workload shows which expected answers raise `S3_ERROR` on a CAS disk, by HTTP status and throw site (412 on conditional writes, 404 on reads and probes), and their share of the total
- [x] #2 An expected 412 on a conditional write does not increment `S3_ERROR` in `system.errors` and captures no stack trace; a test shows the counter unchanged across a lost race
- [x] #3 An expected 404 on a CAS probe for a key that may be absent does not increment `S3_ERROR`; a 404 where the key must exist still does
- [x] #4 A real failure (a 5xx after retries, access denied) still increments `S3_ERROR` and is logged with its stack trace
- [ ] #5 On an idle healthy stand with GC running, `S3_ERROR` in `system.errors` on the GC leader stays near zero over 10 minutes (before: 16,400)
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

2026-12-16: PR 3120 (https://github.com/Altinity/ClickHouse/pull/3120, "S3 client: declared expected answers are not errors") merged into `antalya-26.8` as merge commit `da4e91815f45`. The owner of an S3 request declares the answers it handles (`S3::ExpectedAnswers`: 404 `NoSuchKey`, 412 `PreconditionFailed`); a declared answer does not increment `S3_ERROR` or the request error events. Not covered by the merge: acceptance criteria 1 and 5 have no recorded measurement on a stand after the merge. Left for a follow-up: a declared 404 outside `Expect404ResponseScope` still writes `Response status: 404` at error level and counts in `DiskS3NoSuchKeyErrors`; a 409 on a conditional `PUT` is not a declared answer; no test captures the log. Three review commits (tests and comments, head `912a496a55a9`) were not in the merge and arrive with PR 3122. Related: https://github.com/Altinity/ClickHouse/pull/3143.

PR 3143 merged 2026-12-21 (`df7ecf40e8e9`): a declared 404 no longer writes `Response status: 404` at error level and no longer counts in `DiskS3NoSuchKeyErrors`; a 409 `ConditionalRequestConflict` on a conditional write is a declared answer (`S3::ExpectedAnswers::conflict`); tests capture the log line. Still open: acceptance criteria 1 and 5 have no measurement on a stand.

PR 3165 merged 2026-12-21 (2c43ad241c9e): a declared HEAD answered 404 is not counted and writes no error line. Still open: acceptance criteria 1 and 5 have no measurement on a stand.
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

created: 2026-12-01 07:04
---
2026-12-01 (owner's decision): the task is now about observability first. Before: 'measure the CPU share of stack capture, then decide'. Now: expected answers must not count as errors; the CPU saving is a side effect. This answers the open question of the 2026-11-22 deep study (proceed as an observability fix). Scope widened from 412 to 404, because the usability study's 16,400 errors on the GC leader were 'key does not exist'. Priority low -> medium. Still a change in shared code (WriteBufferFromS3 and the read path), estimate 12-18 h plus the 404 part, risk medium: not a stabilization-batch item.
---
<!-- COMMENTS:END -->
