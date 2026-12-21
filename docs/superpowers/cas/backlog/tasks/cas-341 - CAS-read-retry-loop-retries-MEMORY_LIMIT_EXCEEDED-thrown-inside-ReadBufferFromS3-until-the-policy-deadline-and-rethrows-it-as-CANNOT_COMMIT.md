---
id: CAS-341
title: Preserve the original error when CAS reads give up
status: To Do
assignee: []
created_date: '2026-10-01 17:57'
updated_date: '2026-12-21 18:34'
labels:
  - 'user-impact:medium'
  - gc
  - bug
  - ci
  - 'theme:ci-stabilization'
  - 'area:read-path'
  - 'complexity:medium'
  - 'confidence:solid'
  - 'impact:availability'
  - 'impact:operability'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:do-now'
  - 'deep-20261122:certainty-high'
  - 'difficulty:high'
  - 'risk:high'
  - 'estimate:1w'
  - 'ga-20261122:major'
dependencies: []
priority: high
ordinal: 434000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** CAS retries some query errors and can replace the real error with a network error.

**Example.** A memory-limited query returned code 210 after repeated attempts instead of code 241.

**Goal.** Stop retrying terminal query errors and preserve the underlying failure.

**Details.**
- The observations below are historical. The fixed 90 s deadline became a per-request window, and cold manifest reads now propagate their own memory-limit error.

- Observed 2026-10-01 on PR #2463, job "Stateless tests (arm_binary, cas s3 storage, parallel)", test 04023_rollup_totals_memory_limit under randomized MergeTree settings (prewarm_*, use_primary_key_cache): the manifest GET allocates ~1.1 MB under max_memory_usage = 1 MB and throws 241 "Query memory limit exceeded" inside ReadBufferFromS3 (which itself does not retry 241: "Attempt: 1/1"). CasOperation::readLoop (Backend/CasRequests.h) classifies it as transient: refreshAndClassifyReadFault passes only LOGICAL_ERROR / NOT_IMPLEMENTED / BAD_ARGUMENTS / CORRUPTED_DATA through, every DB::Exception is a Poco::Exception, so 241 is reissued 38 times to the policy deadline, then giveUpReadDeadline throws 210 "CAS write could not be committed (read of ...: gave up at the policy deadline after 38 attempt(s)); retrying later (NETWORK_ERROR)". Evidence: tmp/ci-2463/rca.md section 7, tmp/ci-2463/cas_s3.log query b42da83c. Not caused by #2463.

- Three parts, decided with the owner 2026-10-01:
(a) Unconditional: when a read or write loop gives up at its deadline, rethrow the LAST underlying exception with its own code and text instead of the 210/NETWORK_ERROR wrapper. "write could not be committed", "network", "retrying later" were all false here; in production they send the operator to the network.
(b) Do not reissue a verdict on the query itself: 241 at the query level ("Query memory limit exceeded", max_memory_usage) and the overcommit decision ("OvercommitTracker decision: Query was selected to stop"), QUERY_WAS_CANCELLED, TIMEOUT_EXCEEDED raised by max_execution_time (the query budget, not a socket timeout). Nothing a reissue does can change these. Between attempts check the query status so KILL QUERY and max_execution_time interrupt the loop (overlaps CAS-181 / CAS-55).
(c) Keep retrying genuine environment faults: socket/transport timeouts (Poco::TimeoutException, SOCKET_TIMEOUT) as today; 241 at the total or user level ("Memory limit (total) exceeded", "(for user)") may clear when neighbours finish, so a short bounded reissue (a few attempts, seconds) is acceptable there — not the full policy deadline.
The memory-tracker level is only in the exception text today; if no structured field exists, add one to MemoryTracker rather than matching strings, and keep the fork patch minimal.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The CAS read/write retry loops rethrow MEMORY_LIMIT_EXCEEDED, QUERY_WAS_CANCELLED and the other caller-side errors immediately with the original code
- [ ] #2 A gtest injects MEMORY_LIMIT_EXCEEDED from the backend read and asserts one attempt and code 241
- [ ] #3 04023_rollup_totals_memory_limit passes on the cas s3 storage lane under the randomized settings that failed
- [ ] #4 A read/write loop that gives up rethrows the last underlying exception (code and text preserved); the 210 wrapper is used only when no underlying exception exists
- [ ] #5 gtest: backend read throws query-level 241 -> exactly one attempt, code 241; cancelled query / max_execution_time -> loop exits at the next attempt boundary with the query error
- [ ] #6 gtest: total-level 241 -> bounded reissue (N attempts) then the original 241
- [ ] #7 Socket timeouts keep today behaviour (existing tests unchanged)
- [ ] #8 04023_rollup_totals_memory_limit passes on the cas s3 storage lane under the randomized settings that failed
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
2026-11-13: PR https://github.com/Altinity/ClickHouse/pull/2831 @a3967637843, run 43379266824, job 131765755569 (Stateless tests arm_binary, cas s3 storage, parallel): 04023_rollup_totals_memory_limit FAIL after 113 s: expected server error 241 but got 210, 'CAS write could not be committed (read of cas/manifests/.../000001.zst ... at the policy deadline after 51 attempt(s))'. The only failure of the job (13643 passed). With the request window at 120 s (was a fixed 90 s) the masked retry now runs longer before it gives up.

2026-11-27: PR https://github.com/Altinity/ClickHouse/pull/2970 covers the cancel half of part (b) and nothing else. A killed or timed-out query (`QUERY_WAS_CANCELLED`, `TIMEOUT_EXCEEDED` of `max_execution_time`) is consulted after each failed attempt: the retry is not sent and the call ends with the failed attempt's own exception (`Backend/CasOwner.h`; on S3 the client already substitutes the query's exception). A query-level `MEMORY_LIMIT_EXCEEDED` is not a stop, so reads other than the cold manifest read still retry it to the end of the request window. Part (a) is unchanged: a give-up at the window still throws `NETWORK_ERROR` (210) without the last attempt's error. Part (c) is unchanged.

2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): partly done. Evidence: AC4-AC6 and AC1 for the cold manifest read: `Backend/CasRequests.h:readLoop` throws on `OnMemoryLimit::Propagate`, used only by `Parts/PartFolderAccess.cpp:300`; gtest `gtest_cas_requests.cpp:2737,2780`. A stopped query (`QUERY_WAS_CANCELLED`, `max_execution_time`) ends the loop: `readLoop` `queryStopRequested()` branch. Give-up still throws via `throwCasRequestRetryLater` (`CasRequests.cpp:759`): code 210, last error only in the text. Left: Other read sites still retry 241 for the whole window; give-up does not rethrow the last exception with its code (AC4); no total-level 241 bounded reissue (AC6); 04023 on the CAS lane not checked (CI).
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 Backend/CasRequests.cpp: refreshAndClassifyReadFault (514) and giveUpReadDeadline (553) exist; no MEMORY_LIMIT_EXCEEDED or QUERY_WAS_CANCELLED handling in CasRequests.h/.cpp; the 2026-11-13 note shows 04023_rollup_totals_memory_limit still failing with 210 on PR 2831. Changes: area set to read-path; size unset -> medium (M): classify errors in two loops, MemoryTracker level field, gtests; risk set to medium; confidence set to solid; impact:availability; impact:operability. Size: M. Pointers stale: AC #1-#3 and #4-#8 overlap (duplicate gtest and 04023 criteria); not repaired.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: M (unchanged). Estimate: 4–5 d.
Assessment: size M, estimate 4–5 d (bucket 1w), complexity high, risk medium -> high, certainty high.
Recommendation: do now: Restore the query error on read first and keep write error propagation in a follow-up commit that preserves conditional-write settlement.
Finding: Read retries mask 241. Write propagation must preserve sent state and settlement to avoid wedging pre-send cancellations.
Remaining work: Classify local caller verdicts before credential/fuse/retry logic and apply the classification to observation reads and the separate probe loop. Keep the original exception pointer at policy exhaustion, with the existing structured fence/lease state preserved. Poll safe query status at attempt boundaries, handling break mode, and leave unbound background callers on their existing budgets.
Links: Overlaps CAS-181 on query polling and CAS-55 on SQL FSCK cancellation semantics. CAS-405.6 lengthens exposure. CAS-440 shares misleading error text, with a separate transport cause. This unblocks the tracked failure in CAS-450.
Owner questions: 1. For a sent, unresolved append, should SQL preserve the original code with duplicate-risk context, or preserve the entire original message and put that context in a separate diagnostic? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-341
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: MAJOR for moving CAS from Experimental to GA (item М10, gate G4: pool is operable and verifiable).
What a user meets: Errors are masked: `MEMORY_LIMIT_EXCEEDED` is retried until the end of the window and turned into code 210; `GC RUN` on a non-leader silently does nothing.
Trigger and evidence: Issue #2211 for the `GC RUN` case; the rest from the task study.
Workaround today: None recorded.
This task's part: The CAS read retry loop retries `MEMORY_LIMIT_EXCEEDED` until the deadline and rethrows it as code 210; 4-5 d. Other tasks of the item: CAS-132, CAS-133.
Needs: Just the work.
---

author: Claude
created: 2026-11-24 20:18
---
Partly delivered in PR 2941, merged into antalya-26.8 on 2026-11-24 as 5d403850d26. Commit 7ce535b2bc3 'Load a cold part view under each query's own memory limit' makes the first read of a cold manifest fail at once with its own code instead of 53 retries ending in 210 (part b, memory limit, for that one read site only). Commit c442bb925ae 'Say request, not write, when a CAS read or probe gives up' changes the give-up wording of reads to `CAS request did not complete (...)`; code 210 stays. Remains: rethrowing the last underlying exception (part a, AC 4), cancel and `max_execution_time` between attempts (AC 5), the bounded reissue of total-level 241 (AC 6), and the other read sites.
---
<!-- COMMENTS:END -->
