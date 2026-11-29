---
id: CAS-181
title: Make query cancellation interrupt CAS waits
status: To Do
assignee: []
created_date: '2026-08-21'
updated_date: '2026-11-29 21:58'
labels:
  - 'user-impact:medium'
  - 'area:read-path'
  - 'area:ref-ledger'
  - 'complexity:medium'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - 'impact:availability'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'difficulty:high'
  - 'estimate:2-3d'
milestone: m-8
dependencies: []
references:
  - R/Parts/PartFolderAccess.cpp
  - R/Pool/CasRefLedger.cpp
priority: medium
type: enhancement
ordinal: 238000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A query waiting for another CAS operation can ignore cancellation.

**Example.** `KILL QUERY` can leave a query blocked behind a part-folder build.

**Goal.** Let query-owned waits respond promptly to cancellation and time limits.

**Details.**
- The 16-attempt / 90 s and 120 s recovery bounds below are historical. Current requests use `request_window_ms`, and recovery is capped at eight walks. Blob uploads now respond to stops promptly.

- Every CA wait (ref-lane single flight, leader election, namespace recovery, part-folder single flight) is bounded by the I/O under it: 16 attempts / 90 s per request, 120 s `recovery_retry_budget_ms`, or a fence loss.
None polls query cancellation: `grep isCancelled|QueryStatus|checkTimeLimit` over the CA tree is empty on both branches. A query parked behind a slow leader cannot be killed, and several bounded waits in a row add up to minutes.
Fix: thread the standard cancellation poll into waits that run on a query thread; read path and single flight first, ledger waits after.

- Provenance: BACKLOG/ref-protocol.md#no-query-cancellation-checks (2031-triage CAS-015). Verified 2026-09-26 against b1c34d03479 and 0dbbd797792.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A query blocked in part-folder single flight or a ref-lane wait returns `QUERY_WAS_CANCELLED` within one poll interval of `KILL QUERY` (integration or gtest)
- [ ] #2 Background (non-query) waits keep their current bounds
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
First recorded: 2026-08-21 (7fd5127203d, by 'no-query-cancellation-checks')

2026-11-27: PR https://github.com/Altinity/ClickHouse/pull/2970 does NOT meet AC1, by design. A query's stop is consulted only after a failed attempt and at the heads of CAS-owned scans; it never ends a wait (`Backend/CasOwner.h`). `Cas::waitStoppable` checks background owners only, so a query blocked in part-folder single flight (`CachedPartFolderAccess`, `future.get`) or a ref-lane follower wait stays blocked after `KILL QUERY`. What changed under those waits: a killed leader's failed request is not retried, and a cold-build leader that stopped publishes `LeaderStopped`, so its followers build again. `recovery_retry_budget_ms` is gone; recovery is capped at 8 walks. AC1 now needs an owner decision: it contradicts the rule that a query stop never ends a wait. AC2 holds.

2026-11-27 measurement on the PR 2970 build (tmp/soak-2970/phase1/REPORT.md, Q3; out/S3_kill/, out/S3_met/): a stop does not interrupt an in-flight blob body. KILL QUERY at 119 s into a 740 MB INSERT through a 2 MB/s link ended the query 265 s later; max_execution_time=120 ended it at 385 s. Almost the whole part was uploaded and then abandoned; the client got the stop error and cleanup was clean (precommit removed, multipart upload aborted). Stop latency equals the remaining time of the requests in flight (up to 64 streams started before the stop). This is the stated behavior of PR 2970 (a stop is consulted after a failed attempt and before a blob's publication, never inside a request). Open: whether a body upload should be cut by the query's stop, which needs the S3 client's cancellation and a decision on the unknown outcome of the cut PUT.

2026-11-27 study of the upload stop (tmp/intents/gaps/STUDY-UPLOAD-STOP.md): the whole part is uploaded at commit, where the only query check is before a blob's publication. Proposed CAS-only fix (A1): check the query's stop and IsServerShuttingDown between chunks of the blob body copy (copyBlobPayloadVerified) and cancel the write buffer. Server stop today: an uploading INSERT makes the server exit forcefully after shutdown_wait_unfinished (no CAS unmount); an uploading merge or move blocks Context shutdown for the rest of its upload.

2026-11-29: the body-upload part is done (https://github.com/Altinity/ClickHouse/pull/2974 (head b5edc12cfc0, 2026-11-29)): KILL QUERY ends an INSERT 0.4 to 1.0 s after the stop. What remains is the waits outside a body (single flight, ref-lane follower).
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:19
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: grep -rnE 'isCancelled|QueryStatus|checkTimeLimit|checkCancelled|isKilled' over ContentAddressed/ on the checked branch returns nothing. Changes: impact:availability.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: M (unchanged). Estimate: 2–3 d per phase.
Assessment: size M, estimate 2–3 d (bucket 2-3d), complexity high, risk low, certainty high.
Recommendation: schedule: Make read followers interruptible first, then implement cancellation for ref mutations at a boundary that can still guarantee no write was attempted.
Finding: Read followers can detach safely. A carved ref append retains caller captures and must settle before cancellation returns.
Remaining work: First add query-only polling at the view future and recovery CV wait. Reuse the existing cancellation mechanism on the waiting thread and keep a plain wait for non-query view followers. Recheck after wake before consuming the result and ensure the recovery waiter count unwinds correctly. Preserve `QUERY_WAS_CANCELLED` and `TIMEOUT_EXCEEDED` for throw mode.
Links: CAS-341 shares request retry and terminal query error handling; CAS-55 covers SQL FSCK separately. CAS-323 (duplicate CAS-182) shares the view single-flight fixture and owns its identity fix.
Owner questions: 1. Accept phase one for explicit cancellation and timeout `THROW`, or require SQL `BREAK` semantics in the same delivery? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-181
---
<!-- COMMENTS:END -->
