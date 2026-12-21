---
id: CAS-252
title: Land the concurrent mutation ordering fix on target branches
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-12-21 18:34'
labels:
  - 'user-impact:high'
  - 'area:upstream'
  - 'risk:medium'
  - 'touches:upstream-code'
  - 'confidence:solid'
  - 'theme:ci-stabilization'
  - 'impact:wrong-result'
  - 'upstream:open-pr'
  - groomed-20261121
  - grooming-20261121-changed
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:do-now'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'estimate:2-3d'
  - '26.6:owner-call'
  - 'ga-20261122:blocker'
  - 'ga-gate:G1'
milestone: m-5
dependencies: []
references:
  - src/Storages/StorageMergeTree.cpp
  - >-
    https://github.com/Altinity/ClickHouse/tree/feature/antalya-26.6/fix-mutation-registration-race
  - 'https://github.com/Altinity/ClickHouse/pull/2300'
  - 'https://github.com/ClickHouse/ClickHouse/pull/122934'
priority: high
type: bug
ordinal: 317000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Concurrent mutations once could silently skip an earlier mutation.

**Example.** Two concurrent lightweight `DELETE` commands left rows after reporting success.

**Goal.** Ensure the fix and regression test reach the target release and upstream.

**Details.**
- The current CAS fork now holds a committing block during registration and postpones later mutations: `src/Storages/StorageMergeTree.cpp:1014,2004,2184-2211`.
  This corrects the historical claim below that both branches are unfixed.
  The 26.6 and upstream landing requirements still need verification.

- Historical report: `StorageMergeTree::prepareMutationEntry` allocates the block number and writes `mutation_N.txt` outside `currently_processing_in_background_mutex`; registration happens later in `addPreparedMutationEntry` (`src/Storages/StorageMergeTree.cpp:889`, `:927`). `selectPartsToMutate` (`:1775`) bounds the range only by the map's end, so a task running between two registrations applies the later mutation alone and the part never gets the earlier one, while `is_done = 1`.
  Two concurrent lightweight `DELETE`s are enough.
  Not CAS-specific; CAS only widens the window (198 us vs 21 us).
  Upstream master has the same bound. Unfixed on both cas-gc-rebuild and antalya-26.6.
  A fix exists on `feature/antalya-26.6/fix-mutation-registration-race` (`c4b2ef2c1e6` + `27758e5de46`): bound by the lowest in-flight mutation block, postpone reason `EARLIER_MUTATION_NOT_REGISTERED`, failpoint `mt_pause_before_mutation_registration`, test `05027_mutations_register_out_of_order.sh`.
  It was reverted on the CAS branches by user decision (2026-09-09): it ships as its own pull request, not inside CAS.

- Historical report: Provenance: BACKLOG/replication.md#mutation-registration-race; observed in CI as the `cas_lightweight_delete` survivors of PR #2300 and reproduced by 05027 (not a review-only hypothesis); revert reason = user decision 2026-09-09 to keep generic fixes off the CAS branches (reverts c8d14a95d3a, a04846cfdeb carry no reason).
  Verified 2026-09-26 against 8b87aa15d21 (cas-gc-rebuild) and 8d62c314ec1 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 An equivalent fix and regression test land on `antalya-26.6` and pass CI
- [ ] #2 An upstream ClickHouse pull request or issue with the same fix and test is open
- [ ] #3 The test fails without the fix and passes with it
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
2026-10-01: occurrence on PR #2463 cas_lightweight_delete_4 (release x86): 'without overlap' scenarios 251 vs 250, 3 vs 0; tmp/ci-2463/rca.md

2026-11-11 PR https://github.com/Altinity/ClickHouse/pull/2805 @3fa3a01203b (run 42921139681): `RegressionTestsAarch64 / CASS3CacheLightweightDelete (4)` failed `/lightweight delete/concurrent delete/MergeTree/random delete entire table`: `concurrent_delete.py:285` read 1 row where it expects 0. Same surplus-row signature as CAS-333; the server log of this run was not read.

2026-11-11: PR 2805 head `2f89c5db182`, CI run 42999688750 (triage: tmp/pr2805/run_42999688750/triage.md). Release `cas_s3_cache_lightweight_delete_4`: 2 leaf scenarios failed, `/lightweight delete/concurrent alter and delete/AggregatingMergeTree/concurrent clear update and delete` and `/lightweight delete/concurrent delete/MergeTree/random delete half of the table`; `concurrent_alter_and_delete.py:341`: `count(*)` returned 1, expected 0 after acknowledged deletes. The first scenario was not seen before; same symptom as CAS-333.

2026-11-12: PR https://github.com/Altinity/ClickHouse/pull/2831 @d8cbdfae3ec, run 43248330323 (triage: tmp/prbundle/wave1/ci/triage.md). job 131386699125 (release CASS3CacheLightweightDelete (4)): /lightweight delete/concurrent alter and delete/MergeTree/concurrent clear update and delete, concurrent_alter_and_delete.py:341, count(*) = 550, expected 500 after the 60 s retry. First MergeTree variant of this scenario; same shard fails on base 43246617309 (job 131294967158) in concurrent delete/ReplacingMergeTree/concurrent delete without overlap. No server log in the console log.

2026-11-17: CI run 44084349150 on 44fc40023c1: `RegressionTestsAarch64 / CASS3CacheLightweightDelete (4)` failed on one leaf, `/lightweight delete/concurrent delete/VersionedCollapsingMergeTree/concurrent delete without overlap`; Release and non-cache twins green. Looks like this class; the mutation order was not read from the logs.

2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): partly done. Evidence: 26.8 head has the fix: `StorageMergeTree.cpp:2184-2212` (`UNREGISTERED_MUTATION` postpone), `MergeTreeMutationStatus.h:24`, test `05331_mutation_not_skipped_before_registration.sh`; backport `8a54f4be9cee` (2026-10-10) of upstream #124167 (merged 2026-10-10). Left: 26.6 (`altinity/antalya-26.6`, 2026-11-30) lacks it: owner call under the freeze. Red-without-fix not re-proven here.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:09
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: EARLIER_MUTATION_NOT_REGISTERED and mt_pause_before_mutation_registration are absent from src/ of the 26.8 worktree; fix commits were reverted (c8d14a95d3a, a04846cfdeb); StorageMergeTree::prepareMutationEntry still at StorageMergeTree.cpp:997. Changes: impact:wrong-result; upstream reference added. Pointers stale: StorageMergeTree.cpp:889, :927, :1775 moved (prepareMutationEntry now :997); 05027_mutations_register_out_of_order.sh does not exist in this tree and the 05027 prefix is taken by other tests.. Upstream: open-pr (https://github.com/ClickHouse/ClickHouse/pull/122934).
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged: The fix is already on intent HEAD. The remaining work is release delivery.
Size: S -> M (label updated). Estimate: 6–10 h + CI.
Assessment: size S -> M, estimate 6–10 h (bucket 2-3d), complexity medium, risk medium, certainty high.
Recommendation: do now: Deliver the upstream fix separately to the maintained release refs that still lack it and verify the lightweight-delete regression.
Finding: Upstream #124167 is on intent HEAD only. Both local release refs still lack the mutation-order fix.
Remaining work: Use #124167 and its existing test as the release baseline. On 26.6, adapt the final candidate-version guard and use the existing committing-holder lifetime, adding a pause hook after preparation if the test needs it. Do not import unrelated transaction, update or merge-version changes. On 26.8, deliver the existing adaptation separately if the intent series has yet to land it.
Links: CAS-333 is the owner-confirmed duplicate. CAS-450 tracks the 26.8 CI lane. #124167 supersedes the original implementation as the delivery source. Candidate for a separate stabilization PR on each needed release line.
Owner questions: 1. Should the 26.8 fix ship through the already prepared intent series or through its own release PR before that series?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-252
---

author: freeze-26.6-20261122
created: 2026-11-22 10:07
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: owner call (open: understood and safe fix).
Workaround: None: the skipped mutation reports done, so the user cannot see it.
Consequences: A concurrent `ALTER UPDATE/DELETE` is skipped permanently while reported done, so rows that should change survive.
Exposure: Plain `MergeTree` with concurrent mutations, default configuration; CAS metadata I/O widens the window.
Fix: Upstream #124167 is merged and backported to upstream release branches, but 26.6 needs an adapted guard and test, 6-10 h, risk medium.
Effect on this task: Owner decides whether the adapted port of #124167 is safe enough for 26.6; the 26.8 delivery continues either way.
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: BLOCKER for moving CAS from Experimental to GA (item Б1, gate G1: no silent wrong result or data loss).
What a user meets: Two parallel mutations or lightweight `DELETE`s: one is silently skipped, rows stay, and both are reported as done. The two mutations get versions 15 and 16, register in reverse order, and part of the data is cloned from 14 to 16.
Trigger and evidence: Trigger is ordinary: parallel `ALTER ... UPDATE` or lightweight `DELETE`. Observed: CI 2026-11-20 (`tmp/intents/ci-20261120/job3/TRIAGE.md`); issue #2331 shows 5 failures in 322 runs, also without CAS. It is an upstream bug that CAS makes more likely.
Workaround today: Serialize the mutations.
This task's part: The fix (port of upstream #124167) exists only on the intent branch, not on `antalya-26.8`; the item lifts when it reaches the GA line. Related: issue #2331. Sized medium, 2-3 d.
Needs: Owner decision: the delivery path into 26.8.
---
<!-- COMMENTS:END -->
