---
id: CAS-450
title: Track and resolve CAS pull-request CI failures
status: To Do
assignee: []
created_date: '2026-11-11 10:15'
updated_date: '2026-11-24 20:18'
labels:
  - 'user-impact:none'
  - 'area:ci'
  - 'area:testing'
  - 'origin:ci'
  - 'complexity:epic'
  - 'theme:ci-stabilization'
  - 'impact:operability'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:do-now'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:2-3d'
dependencies:
  - CAS-432
  - CAS-223
  - CAS-127
  - CAS-447
  - CAS-47
  - CAS-446
  - CAS-434
  - CAS-439
  - CAS-354
  - CAS-341
  - CAS-353
  - CAS-426
  - CAS-445
  - CAS-440
  - CAS-252
  - CAS-431
  - CAS-340
  - CAS-441
  - CAS-165
  - CAS-443
  - CAS-430
  - CAS-335
  - CAS-322
  - CAS-355
  - CAS-332
  - CAS-85
  - CAS-321.2
  - CAS-437
  - CAS-438
  - CAS-442
  - CAS-444
  - CAS-464
  - CAS-465
  - CAS-466
  - CAS-468
  - CAS-469
  - CAS-470
  - CAS-471
references:
  - 'https://github.com/Altinity/ClickHouse/pull/2805'
priority: high
type: task
ordinal: 553000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Track failures in CAS pull-request CI against `antalya-26.8`.

**Why.** Unexplained failures make it harder to tell whether a change is safe to merge.

**Goal.** Obtain a run where every failing job is fixed or has a public issue for a non-CAS failure.

**Details.**
- This is an umbrella for the tasks and historical results below. The old `gave up at the policy deadline` row describes the baseline run; CAS requests now use per-request windows and attempt limits.

Baseline: PR https://github.com/Altinity/ClickHouse/pull/2805 @3fa3a01203b, run 42921139681: 22 failed jobs, 121 passed.

| group | failed jobs | cause | task |
|---|---|---|---|
| Stateless cas-s3, ASan 2/2 | 1 | 12600 s job timeout at 5921/6933 tests, no worker shedding | CAS-432 |
| Stateless cas-s3, TSan 1/2 and 2/2 | 2 | job timeout at 6847/6890 and 6932/6933; `Too many active sessions in group Disk` | CAS-432, CAS-127 |
| Stateless cas-s3, MSan 1/3 to 3/3 | 3 | `clickhouse-test` shed workers 6 to 1, timeout at 37-43% of the tests | CAS-223 |
| Stateless cas-s3, arm_binary | 1 | two `TOO_SLOW` on `test.hits`; pace fell from 5254 to 393 tests per interval | CAS-432 |
| Integration `test_database_glue` | 2 | red on the base branch since PR 2792 | not CAS, no task |
| Integration db disk 2/8 and 8/8 | 2 | docker pull over 900 s | infrastructure, no task |
| Regression Aarch64, aggregate functions | 6 | `p_value` snapshots differ in the last digit | CAS-445 |
| Regression Aarch64, Alter attach 3 | 1 | `gave up at the policy deadline` | CAS-440 |
| Regression Aarch64, LightweightDelete 4 | 1 | 1 row left after a delete of the whole table | CAS-252 |
| Regression Swarms, both architectures | 2 | the same 3 scenarios fail on the base branch | not CAS, no task |
| Grype | 1 | result parsing hung 60 min, 0 vulnerabilities reported | infrastructure, no task |

Scope: the tasks in the dependency list, grouped in the notes. Out of scope: new CI gates (CAS-77), ports to `cas-gc-rebuild` (CAS-222, CAS-302), the GCS live gate (CAS-172, CAS-348), untagging `no-cas-storage` tests (CAS-210), the floating `clickhouse-regression` ref on antalya-26.6 (CAS-339).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Every stateless `cas s3 storage` shard (binary, arm, ASan, TSan, MSan) finishes inside its job timeout in three consecutive runs on antalya-26.8
- [ ] #2 `03572_export_merge_tree_part_limits_and_table_functions` reports no FAIL on any sanitizer lane (CAS-434)
- [ ] #3 The CAS regression suites are green on both architectures, or each red scenario has an open task with a root cause
- [ ] #4 The backward-compat integration tests that boot an upstream image pass on the fork (CAS-443)
- [ ] #5 The runner change for the ASan cas-s3 shards and the integration-test fix dropped from PR 2805 are merged into antalya-26.8 as their own PRs, or rejected with a reason recorded here
- [ ] #6 CAS-437, CAS-438, CAS-442 and CAS-444 are closed after PR 2805 merges, with the first green antalya-26.8 run linked
- [ ] #7 Each non-CAS red of the baseline has a public issue link recorded here
- [ ] #8 Every task in the dependency list is Done or removed from the list with a reason
<!-- AC:END -->

## Implementation Notes

<!-- SECTION:NOTES:BEGIN -->
2026-11-11, state after the history rewrite of PR 2805 (head 2f89c5db182).

Task groups
- Stateless cas-s3 lanes do not fit the job timeout: CAS-432 (ASan), CAS-223 (MSan and TSan thread-pool profile), CAS-127 (over 10,000 Disk-group HTTP sessions), CAS-447 (ref cleanup deletes nothing, `_log` objects pile up for the whole run), CAS-47 (GC round duration growth), CAS-446 (18 s process stall drains the mount lease on TSan).
- Single stateless tests: CAS-434 (EXPORT PART limits test), CAS-439 and CAS-354 (Error-level `AWSClient` 404 line fails the stderr check), CAS-341 (read retry under a 1 MB query memory limit), CAS-353 (one slow renewal PUT refuses conditional writes), CAS-426 (style check for tests that land in no lane).
- Regression suites: CAS-445 (Aarch64 aggregate functions), CAS-440 (attach partition, policy deadline), CAS-252 (surplus row after concurrent delete; upstream PR ClickHouse/ClickHouse#122934), CAS-431 (`LightweightDelete (3)` hangs until the 5 h cancel), CAS-340 and CAS-441 (`lightweight_delete3` wall-clock bars), CAS-165 (`tiered_storage` background moves).
- Integration and unit tests: CAS-443 (backward-compat tests that boot an upstream 26.8 image), CAS-430 (`test_cas_gcs` token-fetch count), CAS-335 (loopback connect timeout in a `CASIOTestAwsS3Client` gtest under host load).
- Stress lanes: CAS-322 (pre-stress restart budget), CAS-355 (sequential 40 s lease reclaim per disk after a forceful shutdown), CAS-332 (hung check on an unbounded fuzzer INSERT).
- Diagnosability: CAS-85 and CAS-321.2 (dump `cas_gc_log`, `cas_log`, `metric_log` from the CAS lanes). Timed-out jobs upload no server logs today; the limits-test RCA below stops at `OPTIMIZE FINAL` for that reason.
- Fix already on the PR 2805 branch, close after the merge and the first green run: CAS-437 (086efc95363, `IDisk::checkAccess`), CAS-438 (8c26e8792eb, `no-random-settings` on 03800 and 03927), CAS-442 (4810e687c92, merged part name in 05387), CAS-444 (c840f70b133 and 2f89c5db182, port of PR 2801).
- Older tasks (CAS-47, 85, 165, 322, 332, 335, 341, 353, 354, 355) were opened on antalya-26.6 runs and are not re-verified on antalya-26.8.

Stateless cas-s3 time budget
- ASan 1/2 passed in 2 h 27 min on the `AMD_LARGE` runner; ASan 2/2 timed out on the same runner type without shedding. The lane does not fit two shards even on the large runner.
- RCA draft `tmp/lanes/ci/cas432_rca_draft.md`: runner variance up to 1.6x between two `AMD_LARGE` runners on one commit, plus a progressive in-run slowdown (test wall time against the binary cas-s3 lane grows from 3.8x to 6.6-7x after 2.5 h; the plain ASan lane grows 4.1x to 5.0x). Workers stay busy, no shedding; server-measured S3 latency grows (HEAD 2.5 to 14.5 ms, LIST 14 to 58 ms).
- RustFS LIST load in CI is about 10% of the load that slows HEAD/GET 2.4x in the local benchmark, so LIST starvation does not explain the slowdown. Open hypothesis: page and dentry cache pressure on the runner under the 20-23 GiB ASan server. Discriminator not built yet: a sidecar HEAD/LIST probe plus cached-memory sampling in the lane.

EXPORT PART limits test (CAS-434)
`03572_export_merge_tree_part_limits_and_table_functions`: two INSERTs of 4194304 rows, `OPTIMIZE TABLE ... FINAL`, four `EXPORT PART`, `wait_for_exports 60`; client receive timeout 300 s, per-test timeout 600 s.

| build | no CAS | cas-s3 |
|---|---|---|
| amd_binary | n/a | 16.1 s OK |
| arm_binary | 16.4 s OK | 19.7 s OK |
| amd_debug | 10.8 s OK | n/a |
| ASan, CI | 79.5 s OK | 600.09 s BROKEN (position 5587/6933) |
| MSan, CI | 240.5 s OK | 481.59 s FAIL (position 1609/4640) |
| TSan, CI | 359.7 s BROKEN; s3 storage 904.8 s BROKEN | 613.64 s BROKEN (position 4761/6933) |
| ASan, local, test alone | 45.58 s OK | 36.61 s OK |

cas-s3 and non-sanitizer rows: PR 2805 run 42921139681. Sanitizer no-CAS rows: MasterCI run 39839856866 (ab9c4003d72).
- CAS does not slow the test: alone under local ASan it takes 36.6 s on cas-s3 against 45.6 s on a plain disk.
- On loaded sanitizer lanes it exceeds the 60 s export wait and the 300 s receive timeout of `OPTIMIZE FINAL`. It is already `BROKEN` on TSan without CAS.
- Only MSan reports `FAIL`, because the `tests/broken_tests.yaml` rule (5aaf212c0d8) has `check_types: [tsan]`.
- The `no-cas-storage` tags were not lost in the port: antalya-26.8 removed them on purpose in 5a1ffb222a5.
- Options: extend the `broken_tests.yaml` rule to msan and asan (recommended); raise the `wait_for_exports` budget; shrink the input. No decision yet.

Commits dropped from PR 2805 (the PR is a forward port; these need their own PRs against antalya-26.8)
Kept on the local branch `backup/pr2805-before-history-rewrite-20261111` (725253ebb60) in the worktree `antalya-26.8-pr-2159`:
- 2a4b5e72aa2 `ci/defs/altinity_jobs.py`: ASan cas-s3 shards on `AMD_LARGE`; 41d4a78eeb9 regenerated `.github/workflows/master.yml`, `pull_request.yml`, `pull_request_community.yml`. Task: CAS-432.
- ad04f95e441 `skip_check_for_incorrect_settings.xml` plus two lines in `tests/integration/test_backward_compatibility/test_custom_s3_disk_remote_url_allow_hosts.py`. Task: CAS-443.
Expected on the next run of PR 2805 @2f89c5db182: the ASan cas-s3 1/2 timeout returns and `test_custom_s3_disk_remote_url_allow_hosts` is red.

Not CAS, no task yet (recorded so the next triage does not re-derive them)
- `test_database_glue`: red on antalya-26.8 since PR 2792.
- Integration db disk 2/8 and 8/8: docker pull over 900 s.
- Regression Swarms on both architectures: the same 3 scenarios fail on the base branch.
- Grype: result parsing hung for 60 min with 0 vulnerabilities reported.

Open decisions
- Separate PRs against antalya-26.8 for the runner change and for the integration-test fix.
- Three shards for the ASan cas-s3 lane.
- Fix option for CAS-434.
- Restore the PR template's default exclusions (Aarch64, TSan, MSan, Coverage) on CAS PRs; PR 2805 runs with none ticked.

2026-11-11 21:25Z: PR 2805 head `2f89c5db182`, CI run 42999688750 (triage: tmp/pr2805/run_42999688750/triage.md). 15 failed jobs (22 in run 42921139681). No longer failed: six Aarch64 aggregate-functions jobs, Grype scan, ASan cas-s3 1/2, Aarch64 lightweight_delete_4. By cause: CAS-127 session warning fails 16 stateless tests (ASan 2/2, TSan 1/2, TSan 2/2, arm_binary); job timeout on MSan 1/3, 2/3, 3/3 and TSan 2/2 (CAS-447, CAS-223); CAS-443 allow_hosts tests (integration 7/8 and targeted; the fix is not on the branch); CAS-440 alter_attach_3 (19 leaf scenarios); CAS-431 release lightweight_delete_3 cancelled after 5 h 05 min; CAS-252 release lightweight_delete_4 (2 scenarios); glue test and 3 swarms scenarios also fail on the base branch. New: CAS-464 (04078 on TSan), CAS-465 (fourth swarms scenario on release). ASan 2/2 and TSan 1/2 finished all tests this time (10651 s for ASan 2/2).

2026-11-11: CAS-466 added (hang of gtest `CASRefWriterSnapshotPublish.C4InFlightGateAdmitsAtMostOne`, test-only race, seen once locally; it can hang the unit-test job in CI the same way).

2026-11-12: PR https://github.com/Altinity/ClickHouse/pull/2805 merged into antalya-26.8 as db0431e95cd (head 2f89c5db182, approved by mkmkme). Reds of CI run 42999688750 (15 failed jobs, triage tmp/pr2805/run_42999688750/triage.md) are now reds of the base branch; each has a task in the groups above. Next steps on antalya-26.8: own PRs for CAS-443 (ad04f95e441) and CAS-432 (2a4b5e72aa2, 41d4a78eeb9), then close CAS-437, CAS-438, CAS-442, CAS-444 after the first run that shows their lanes green.

2026-11-12: PR https://github.com/Altinity/ClickHouse/pull/2831 @d8cbdfae3ec, run 43248330323 (triage: tmp/prbundle/wave1/ci/triage.md). Base run 43246617309 finished red with 37 failed jobs and 1 cancelled. All 18 reds of PR 2831 are on the base run or map to a task, except 03985_kill_query_dict_load (MSan 2/3) and 02125_many_mutations (arm_binary sequential), which are one-off. CAS-465 did not occur on either architecture. Update the Swarms and test_database_glue rows once public issues exist.

2026-11-12: new tasks from the PR 2831 triage (run 43248330323): CAS-468 (three Swarms scenarios, not CAS), CAS-469 (test_database_glue message, not CAS), CAS-470 (02125_many_mutations margin on arm_binary sequential, not CAS), CAS-471 (03985_kill_query_dict_load curl reset on MSan cas-s3, one occurrence). They are not yet in the dependency list.

2026-11-13: PR https://github.com/Altinity/ClickHouse/pull/2831 @a3967637843, run 43379266824 (triage tmp/prbundle/wave1/ci2/triage.md): run 43379266824 on the head with the wave 1 commits: 32 failed jobs at the last refresh. 11 fail only because of the 120 s lease default and 3 more integration jobs hide a lease-caused failure behind a rerun (CAS-480); 17 are base reds or known tasks; Stress arm_debug is not established (no CAS disk, one occurrence). ASan cas-s3 1/2 passed for the first time on the larger runner. Did not recur: CAS-252, CAS-470, CAS-471, CAS-431, CAS-340, CAS-440, CAS-468. Not CAS and not tracked: test_storage_iceberg_with_spark under MSan (16 failures here, 28 on base, ATTEMPT_TO_READ_AFTER_EOF). The fork's pull-request workflow runs no Style check job.

2026-11-17: PR 2831 (https://github.com/Altinity/ClickHouse/pull/2831, merged as 0aa837e942e) closes CAS-434, CAS-443, CAS-354, CAS-466, CAS-480, CAS-481. CI run 44084349150 on 44fc40023c1: hard-restart regression jobs green on both architectures with the 40 s lease; both ASan `cas s3 storage` shards green (one run; CAS-432 needs a second); five MSan/TSan `cas s3 storage` shards ended at the job time limit (CAS-223); `03770_min_columns_to_activate_adaptive_write_buffer` red on `cas s3 storage` until the upload-buffer follow-up merges (CAS-79).
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:25
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: umbrella still open per notes of 2026-11-17: five MSan/TSan cas s3 shards end at the job time limit (CAS-223), ASan cas s3 green once (CAS-432 needs a second run); task text only for the rest. Changes: impact:operability; type unset -> task: umbrella with no type set; it tracks a CI-green goal, not a single change; depends on CAS-468, CAS-469, CAS-470, CAS-471. Size: XL. Links: notes of 2026-11-12 say CAS-468..471 are not yet in the dependency list; 2026-11-17 note says PR 2831 closed CAS-434, 443, 354, 466, 480, 481, so the list needs a prune of Done items. Would settle it: a current CI run on antalya-26.8 showing which umbrella children are still red (last reading 2026-11-17, run 44084349150).
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged: CHANGED: November 21 evidence shows the new sanitizer matrix finishes and identifies the remaining session-warning failure.
Size: XL (unchanged). Estimate: 2–3 d coordination + fixes.
Assessment: size XL, estimate 2–3 d (bucket 2-3d), complexity medium, risk medium, certainty high.
Recommendation: do now: Refresh the umbrella from the November 21 PR 2917 results, retire delivered lines, and use the resulting matrix for the release-branch qualification.
Finding: New TSan/MSan matrix finishes on PR 2917; one MSan shard remains red on the Disk session warning. Full sign-off is open.
Remaining work: Start from the archived November 21 red list and record the run/head, full test counts, skips, BROKEN and FAIL signatures, timeout stage and artifacts for every required job. Land or account for the sharding change, qualify three complete runs with both architectures and sanitizers selected, and verify the exact `03572` and four port test results.
Links: Time-budget owners CAS-432/223 and warning owner CAS-127 come first for the sanitizer matrix.
Owner questions: 1. For the release sign-off, does a reproducible non-CAS red with public tracking satisfy the original umbrella criterion, or is every in-scope job required to pass as requested in the November 20 triage?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-450
---

author: merge-2917-20261123
created: 2026-11-23 17:11
---
PR 2917 (deletion intents, format generation 4) merged into `antalya-26.8` on 2026-11-23 as `9be3ad607ce` (https://github.com/Altinity/ClickHouse/pull/2917). CI of PR 2941 at `528db6e88f4` (2026-11-23): reds not shown caused by the series: Grype x2, regression `settings` snapshot x2, `04218_limit_by_partitions_independently` on ARM, `clickhouse_keeper_failover` (docker port clash). Undetermined: Integration tests (amd_asan_ubsan, db disk, old analyzer, 6/8) ran 1.78x slower and hit time limits; Stateless (amd_msan, cas s3 storage, parallel, 6/6) killed at the 14400 s job limit with 2312 of 2315 tests done, no test failed (relates to CAS-432). A rerun of both shards settles them.
---

author: Claude
created: 2026-11-24 20:18
---
https://github.com/Altinity/ClickHouse/pull/2941 merged into antalya-26.8 on 2026-11-24 as 5d403850d26 (head 41f7c4935be). It carries the fixes for CAS-62, CAS-136, CAS-404, CAS-511, CAS-512, CAS-513, CAS-525 and the stalled-row, `cas-fsck` and S3 read changes recorded on those tasks. Two follow-up commits are not in it: d052eea7ef0 (CAS-535 part c) and f1eead38b8d (CAS-536), on local branch work/antalya-26.8/cas-gc-followup-1.
---
<!-- COMMENTS:END -->
