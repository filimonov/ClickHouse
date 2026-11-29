---
id: CAS-430
title: "Verify the GCS token-count test after a restart"
status: To Do
assignee: []
created_date: '2026-11-04 16:13'
updated_date: '2026-11-22 10:08'
labels:
  - 'user-impact:none'
  - 'area:gcs'
  - 'origin:ci'
  - 'theme:ci-stabilization'
  - 'area:testing'
  - groomed-20261121
  - 'groom-20261121:done'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:small'
  - 'difficulty:low'
  - 'risk:low'
  - 'estimate:half-day'
  - '26.6:out-by-freeze'
dependencies: []
ordinal: 533000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Verify the token-count test after a server restart.

**Why.** The first blob write can lazily construct a client and fetch a token after the counter is reset.

**Goal.** Confirm the existing warm-up prevents the reported failure with and without a restart.

**Details.**
- `test_cas_gcs::test_interleaved_ordinary_and_cas_operations_do_not_leak_mode_or_build_a_client` failed on https://github.com/Altinity/ClickHouse/pull/2574 (head 57c7944383b, Integration tests 7/8) with `assert 1 == 0`: one metadata-server token fetch inside the measured slice.

- Root cause (logs in master/tmp/pr2574/it7/): the preceding test `test_a_permissive_service_does_not_change_what_cas_puts_on_the_wire` restarts the node (03:31:47, Ready 03:31:57); the failing test resets the token counter at 03:32:01 and its first `INSERT INTO t_cas_gcs_oauth` at 03:32:08 is the first blob write on the OAuth disk since the restart. `S3ObjectStorage::getSingleAttemptClient` caches single-attempt clones per timeout profile (attempt timeout, connect cap, adaptive flag); the mount builds only the control-plane clone, the write-profile clone is built at the first blob publication (`S3Client: S3 client for disk 'cas_gcs_oauth' initialized with s3_retry_attempts: 0` at 03:32:08.684, first PUT 4 ms later).
  Each clone owns a `gcp_oauth_client` with its own token cache, so the fetch counts.
  The docstring's premise ("the base and single-attempt clients already exist by this point, having been built during the mount and the first conditional write") is false right after a restart.
  The same code passed on #2567's final run and on the previous #2574 head: timing, not PR C.

- The following fix is already in the test (`test_cas_gcs/test.py:1238-1251`); the restart verification remains open.
  Original fix direction, not in the product (lazy per-profile clones are bounded and intended; the key set comes from request budgets, so eager construction at disk start has nothing to enumerate): run one warm-up round of the same INSERT / DROP CACHES / SELECT workload on both disks BEFORE `_next_seq()` and `_reset_token_fetches()`, then measure the three rounds.
  Anything built lazily by these operations appears in the warm-up; a fetch inside the measured rounds then means the request mode built a client, which is what the test guards.
  Update the docstring paragraph accordingly.
  Removing the neighbour's restart does not fix it (any order with a restart reproduces); a restart at the start of this test adds ~10 s under ASan and still needs the warm-up.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A warm-up round identical to a measured round runs before `_next_seq()` / `_reset_token_fetches()`; the three measured rounds are unchanged
- [ ] #2 The docstring no longer claims the clients were built by the mount and the first conditional write; it names the warm-up round
- [ ] #3 Reproduction before the fix: with `node.restart_clickhouse()` inserted at the start of the test it fails with `1 == 0`; after the fix it passes with and without the restart (`python -m ci.praktika run integration --test test_cas_gcs`, ASan build)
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
2026-11-13: PR https://github.com/Altinity/ClickHouse/pull/2831 @a3967637843, run 43379266824 (triage tmp/prbundle/wave1/ci2/triage.md): job 131829639714 test_interleaved_ordinary_and_cas_operations_do_not_leak_mode_or_build_a_client: first attempt assert 1 == 0, rerun passes; base job 131295791024 identical.

2026-11-17: Merged 2026-11-17 as 0aa837e942e into antalya-26.8 (https://github.com/Altinity/ClickHouse/pull/2831). Partly delivered; the task stays open. Delivered in PR 2831 by `97123265e03`. Open: confirm the restart variant of AC3.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: done (medium). Evidence: tests/integration/test_cas_gcs/test.py:1207 docstring names the warm-up round before the counter reset; PR 2831 merged as 0aa837e942e (task note); AC #1, #2 delivered. Changes: label area:tests -> area:testing. Would settle it: AC #3: a recorded run of the restart variant (node.restart_clickhouse() at test start) passing after the fix.
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: done -> rewrite (high), CHANGED: the 26.8 fix has an archived ASan pass in suite order, but explicit restart qualification is open and 26.6 still has the old test.
Size: unset -> S (label updated). Estimate: 1.5–2.5 h + CI.
Assessment: size S, estimate 1.5–2.5 h (bucket half-day), complexity low, risk low, certainty high.
Recommendation: rewrite the task: Keep only the explicit ASan restart check for 26.8 and track the test-only 26.6 port if that line is in scope.
Finding: 26.8 warm-up ships and suite-order ASan passed. Explicit restart A/B is open, and the 26.6 test still resets before its first write.
Remaining work: On 26.8, record an ASan run of the named integration case with a temporary `node.restart_clickhouse` before the warm-up, and the same cold-start setup without the warm-up as the red control. Keep the standard suite-order pass alongside those results. If 26.6 is in scope, port only the `test.py` hunk of `97123265e03` and use the same matrix on that release. Preserve lazy clone construction, the wire-mode assertions, and the zero-fetch assertion.
Links: No prerequisites. CAS-450 tracks this CI red and should reference the green ASan shard plus the restart result. A 26.6 test-only port fits one stabilization commit if requested.
Owner questions: 1. Should 26.6 receive the test-only port, or is qualification limited to 26.8?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-430
---

author: freeze-26.6-20261122
created: 2026-11-22 10:08
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences).
Workaround: No defect that users hit.
Consequences: An integration test miscounts OAuth clients after restart (test-only).
Exposure: CI only.
Fix: About 1-2 h.
Effect on this task: The 26.6 test-only port is dropped; the task continues for 26.8.
---
<!-- COMMENTS:END -->
