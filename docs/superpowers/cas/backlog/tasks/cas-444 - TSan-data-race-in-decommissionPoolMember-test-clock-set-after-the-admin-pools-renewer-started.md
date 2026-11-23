---
id: CAS-444
title: >-
  TSan data race in decommissionPoolMember: test clock set after the admin
  pool's renewer started
status: Done
assignee: []
created_date: '2026-11-10 22:23'
updated_date: '2026-11-22 22:27'
labels:
  - 'area:ci'
  - 'origin:ci'
  - 'touches:engine'
  - 'theme:ci-stabilization'
  - 'area:testing'
  - groomed-20261121
  - grooming-20261121-changed
  - 'groom-20261121:done'
  - 'groom-20261121:certainty-medium'
  - 'risk:low'
  - 'confidence:solid'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:small'
  - 'difficulty:low'
  - 'estimate:half-day'
  - '26.6:out-by-freeze'
dependencies: []
priority: high
type: bug
ordinal: 547000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Unit tests (tsan) on PR 2805 @41d4a78eeb9 (run 42864462634, job unit_tests_tsan, log tmp/lanes/ci/pr2805_logs/unit_tests_tsan_41d4a78.log line 20655): ThreadSanitizer data race in CASDecommission.TombstoneRetryAfterTheLeaseDeadlineIsNotSent and the unit test binary aborted. Write: main thread, decommissionPoolMember -> Pool::setCasRequestNowFnForTest -> CasRequests::setNowFnForTest assigns lease_requests.now_ms (CasRequests.cpp:318) AFTER Pool::openForDecommission returned. Read: thread CasLeaseRenewer, started by openForDecommission via CasMountRuntime::startBackgroundWorkers (CasPool.cpp:974), calls now_ms in CasOperation::replace from MountLeaseRenewer::renewOn (CasServerRoot.cpp:1984). The post-open setters in Tools/CasDecommission.cpp (the block 'admin->setCasRequestNowFnForTest(drain_now_fn); admin->setCasRetrySleepForTest(drain_sleep_fn);' right after openForDecommission) are redundant: the same function already set config.boot_ms_fn and config.retry_sleep_fn before the open, and the Pool constructor builds mount_requests, lease_requests and gc_requests from them (CasPool.cpp:189-217). Only callers that pass drain fns are the gtests; InterpreterSystemQuery.cpp:1200 passes none. Same code on antalya-26.6 (origin PR 2574); TSan unit tests are skipped on most PRs of both branches, PR 2801 (26.6) passed once, so the race is interleaving-dependent. Fix: drop the two post-open setter calls (and the matching control_requests setters are fine: control_requests is constructed on the main thread before use). Land on antalya-26.6 first, port to 26.8.
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->

## Implementation Notes

<!-- SECTION:NOTES:BEGIN -->
2026-11-10: the fix already exists: https://github.com/Altinity/ClickHouse/pull/2801 (k-morozov, antalya-26.6, head 3963b4f40ec, open since 2026-11-05, no review yet, 28 commits behind the base). Its final diff is the same removal of the two post-open setters in Tools/CasDecommission.cpp, plus wiring config.retry_sleep_fn into ref_ledger in openForDecommission (the dropped setCasRetrySleepForTest also covered the ledger) and EXPECT->ASSERT in gtest_cas_gc_teardown_stop. Unit tests (tsan) green there (35 min). Its reds are unrelated: 01171_mv_select_insert_isolation_long and 00974_query_profiler on the tsan cas-s3 shards (rerun passed, flakes), Integration tsan 4/6 (docker pre-pull), tsan 5/6 test_cas_gcs token count (CAS-430), Stress tsan 'Table default.local_cold does not exist' on metadata load (Hybrid table 03646_hybrid_segment_pruning, same on PR 2812, base), CASAlter attach 3 (CAS-440), CASLightweightDelete 3 / CASS3CacheLightweightDelete 3 (CAS-340). Plan: merge 2801 into antalya-26.6, then cherry-pick onto the 26.8 port branch (PR 2805).

2026-11-10: PR 2801 merged into antalya-26.6 as 943249ecbb04daff64e556ef6403b639de7275b5 (22:41 UTC). Remaining: cherry-pick onto the 26.8 port branch (PR 2805); antalya-26.8 still has the post-open setters at Tools/CasDecommission.cpp:168-175 and the code there has diverged (standalone `requests` engine), so it is a hand port, not a plain pick. Review notes for the port: keep the one-line rule in Backend/CasRequests.h ('test setters belong to setup, before any operation runs'), fix the 'replace' wording in Tools/CasDecommission.h:67-70 and the 'never in unit tests' comment at Pool/CasPool.cpp:950-957.

2026-11-11: the antalya-26.8 port is on PR https://github.com/Altinity/ClickHouse/pull/2805 as c840f70b133 (pick of 943249ecbb0) plus the review follow-up 2f89c5db182; ASan `CAS*` gate 2909 passed. Close after PR 2805 merges. Umbrella: CAS-450.

2026-11-12: PR https://github.com/Altinity/ClickHouse/pull/2805 merged into antalya-26.8 as db0431e95cd (head 2f89c5db182, approved by mkmkme). The fix is on the base branch. Close after the first antalya-26.8 run that shows the lane green.

2026-11-12: review of PR 2805 (mkmkme, https://github.com/Altinity/ClickHouse/pull/2805#pullrequestreview-5872933325, 2026-11-12T10:36Z, non-blocking): 2f89c5db182 exists only on antalya-26.8. antalya-26.6 (943249ecbb0) still has the adapter lambda in `openForDecommission` and the stale comments in CasRequests.h, CasPool.cpp, CasPool.h, Tools/CasDecommission.h. Open: pick 2f89c5db182 onto antalya-26.6 as its own PR (4 files, +23 -19, comments plus one setter reuse, no behaviour change). Do not close this task before that PR merges or is rejected with a reason.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:09
---
Grooming 2026-11-21. Verdict: done (medium). Evidence: Tools/CasDecommission.cpp in the 26.8 worktree has no setCasRequestNowFnForTest call (PR 2805, db0431e95cd); 26.6 fix merged as 943249ecbb0. Changes: label area:tests -> area:testing. Would settle it: the antalya-26.6 follow-up PR (pick of 2f89c5db182: stale comments and one setter reuse) merged or rejected with a reason, and a green antalya-26.8 unit_tests_tsan run; the task says not to close bef….
---

author: grooming-20261121
created: 2026-11-21 08:25
---
Grooming 2026-11-21 (addendum): added risk:low, confidence:solid.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: done -> rewrite (high), CHANGED: the race is fixed on both lines and a 26.8 base TSan job passed; the explicit 26.6 follow-up still needs disposition.
Size: unset -> S (label updated). Estimate: 1–2 h + CI.
Assessment: size S, estimate 1–2 h (bucket half-day), complexity low, risk low, certainty high.
Recommendation: rewrite the task: Record the race fix as delivered and reduce the open scope to the 26.6 setup-contract cleanup and its disposition.
Finding: Both lines fixed the race and 26.8 base TSan passed. The 26.6 setup cleanup still needs a decision.
Remaining work: If the 26.6 cleanup goes ahead, port the four-file setup documentation in `2f89c5db182` and reuse the existing ledger helper before `mountWritable`. Run the two decommission cases and `CASGCTeardownStop.OpenPlaneSleepReturnsAtOnceOnceTeardownBegan` in TSan and ASan.
Links: CAS-450 AC6 can cite the archived green 26.8 base TSan job. CAS-430, CAS-440 and CAS-340 are independent reds mentioned in PR 2801 triage. The remaining 26.6 cleanup fits one commit.
Owner questions: 1. Should 26.6 take the documented setup contract and helper reuse, or should the already-safe adapter be retained with a recorded reason to close the task?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-444
---

author: freeze-26.6-20261122
created: 2026-11-22 10:08
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences).
Workaround: No defect that users hit.
Consequences: A test setup contract is undocumented (the race is already fixed).
Exposure: CI only.
Fix: 1-2 h.
Effect on this task: The 26.6 cleanup is dropped; with no other scope the task is a candidate to close.
---

author: owner-decision-20261122
created: 2026-11-22 22:27
---
Closed 2026-11-22 by the owner's decision: the whole remaining scope was a port to antalya-26.6, which is feature-frozen (only critical fixes: no workaround, severe, broad, safe).
---
<!-- COMMENTS:END -->
