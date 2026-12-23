---
id: CAS-436
title: Finish the remaining CAS port and verify release CI
status: Done
assignee: []
created_date: '2026-11-06 02:13'
updated_date: '2026-12-23 00:24'
labels:
  - 'user-impact:none'
  - 'area:backend'
  - 'area:ci'
  - 'complexity:small'
  - groomed-20261121
  - 'groom-20261121:rewrite'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'risk:low'
  - 'estimate:half-day'
dependencies: []
priority: low
type: task
ordinal: 539000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Complete the CAS port from `antalya-26.6` to `antalya-26.8` and verify the release checks.

**Why.** Operators need the fixes on the receiving release. The port and its CI sign-off have separate remaining questions.

**Goal.** Record the delivered fixes and confirm the remaining port and CI requirements.

**Details.**
- PR 2540 ported `antalya-26.6` CAS as of 2026-10-14, after PR 2437 and PRs 2509-2511.
- The original port list was 2512, 2552, 2513, 2516, 2555, 2517, 2566, 2567, 2594, 2574 and 2573. PR 2566 came through `antalya-26.6-20261008` and PR 2644. The list was recorded on 2026-11-04.
- At that time, `tmp/lanes/port_score.sh` in the master worktree found 0-24% of each PR's added source lines on 26.8. The ported control PR 2483 scored 100%. Patch IDs were also checked.
- Local branch `port/antalya-26.8/cas-from-26.6` in worktree `antalya-26.8-pr-2159` carried one cherry-pick per PR. Conflict notes were in the commit messages; analysis was in `tmp/lanes/REPORT.md`.
- The `EXPORT PART` `no-cas-storage` tags were deliberately not ported. 26.8 removed them in `5a1ffb222a5`; see CAS-434.
- The original plan also covered open 26.6 PRs 2577 and 2570 after merge.
- On 2026-11-21, the task recorded PR 2805 merged into `antalya-26.8` as `db0431e95cd`, carrying the eleven PRs and PR 2577. It said the remaining port was PR 2570 after its merge into 26.6. The ASan `cas-s3` 2/2 lane red is tracked as CAS-432.
- The later deep review reports equivalent PR 2570 behavior on 26.8. Verify its source-to-target map and decide what CI sign-off is required.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [x] #1 The eleven PRs are on antalya-26.8 with the CAS* gate and the ASan cas-s3 lane green
- [x] #2 PRs 2577 and 2570 are ported after they merge into antalya-26.6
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
2026-11-06: port/antalya-26.8/cas-from-26.6 @b8dfb399067 (15 commits: 11 picks + 4 fix-ups 78de57baf9d, 4e5fc3c5348, c7986555568, b8dfb399067) builds in release; CAS* gate 2904 passed, 0 failed, 2 disabled (antalya-26.8-pr-2159/build/test_cas_gate_port_a.log). ASan lane not run locally (disk full). Not pushed.

2026-11-06: PR https://github.com/Altinity/ClickHouse/pull/2805 (head b8dfb399067, base antalya-26.8) opened; CAS regression job ticked, ASan lanes on.

2026-11-06: open 26.6 PRs checked against branch A: 2570 and 2498 apply clean, 2577 (test .load() reads) and 2801 (include list) one trivial conflict each, drafts 2534/2542 conflict with the GC/sweep code (also on 26.6). Scratch branch port/antalya-26.8/cas-from-26.6-pending @35653f83562 (2570, 2498, 2577, 2801 on top of b8dfb399067) builds; CAS* gate 2913 passed. Not pushed; re-apply after 2805 merges and the source PRs settle.

2026-11-06: PR 2805 CI red on Build (amd_debug) and Build (amd_asan_ubsan): gtest_s3_object_creation_requests.cpp:71 passes a src_offset to copyS3File (26.6 signature; 26.8 has copyS3FileRange) inside DEBUG_OR_SANITIZER_BUILD, invisible to the local release build. Fix a2147e55697 on the branch (pending branch 0bcfad2533c), debug-arm syntax check of all 59 changed TUs green, not pushed yet. Lesson: gate ported tests with -DDEBUG_OR_SANITIZER_BUILD -fsyntax-only before pushing (build/debug_arm_check2.sh).

2026-11-06: a2147e55697 pushed to PR 2805 (fast-forward b8dfb399067..a2147e55697); CI restarted.

CI of PR 2805 @a2147e55697 (2026-11-06): builds and unit gate green. Reds: (1) python-bottle mock instances (test_cas_gcs x37, relink liveness, glue, sts) — docker used the arm64 variant of altinityinfra/python-bottle:<hash> on an amd64 runner ('requested image's platform (linux/arm64) does not match the detected host platform'), same on PR 2799; CI infra, rerun needed. (2) test_filesystem_cache x7 — real regression of the ported 2573: CAS-437. (3) 03927 on the cas s3 lane — 170 s per query under randomized settings: CAS-438. (4) base reds: test_export_partition_iceberg, test_custom_s3_disk_remote_url_allow_hosts. Details and evidence: tmp/lanes/REPORT.md.

086efc95363 (CAS-437 fix) added to branch A locally, gate green; waiting for push authorization and for a CI rerun once the python-bottle image cache on the runners is fixed.

2026-11-06: PR 2577 merged into antalya-26.6 as ae6e7493aba and picked onto the PR 2805 branch as 8f5bc113d3c (cherry-pick -m 1 -x; conflict in gtest_cas_ref_wedge_every_attempt.cpp resolved by keeping the 26.8 counter reads without .load()). Not pushed yet. CI of 2805 @8c26e8792eb: cas s3 asan 1/2 red = CAS-442 (05387 hardcoded part name); lightweight_delete_4 cas red = CAS-333/CAS-252 signature (mutation registration race, upstream PR 122934 open); test_custom_s3_disk_remote_url_allow_hosts in 3 integration jobs = CAS-443 (upstream 26.8 image rejects cas_log in config.xml); test_cas_gcs, test_sts, test_datalake_glue_token_forwarding, test_cas_gcs_relink_liveness = mock containers cannot exec /usr/bin/clickhouse (python-bottle image arch, infra, same on 2812 and 2806); 02210 and swarms not CAS (swarms red on both 2805 runs, green on 2577/2812).

2026-11-06: CAS* gate on the 2805 branch after the 2577 pick (8f5bc113d3c): 2905 passed, 0 failed, 2 disabled (build/test_cas_gate_2577_pick.log). Branch head 4810e687c92 (05387 fix), unpushed.

2026-11-07 audit: open PR https://github.com/Altinity/ClickHouse/pull/2805 (base antalya-26.8).

2026-11-12: PR https://github.com/Altinity/ClickHouse/pull/2805 merged into antalya-26.8 as db0431e95cd (head 2f89c5db182, approved by mkmkme). The eleven PRs and PR 2577 are on antalya-26.8. Still open: PR 2570 is not merged into antalya-26.6 yet, so its port waits; the ASan cas-s3 2/2 shard is red on the merged head (CAS-432).

2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): partly done. Evidence: AC2: PR 2805 (`db0431e95cd`) is an ancestor of 87a4; PR 2577 pick `8f5bc113d3cb` is an ancestor; PR 2570 is CLOSED unmerged on `antalya-26.6` (gh), so no port is owed. AC1 code part met. Left: AC1 clause "ASan cas-s3 lane green" cannot be shown here (CAS-432, CI). Priority high -> low: what is left is a measurement, a stand run, a test or diagnostics.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: rewrite (medium). Evidence: db0431e95cd (PR 2805 merge, ports of the eleven PRs and 2577) is an ancestor of the checked branch; task notes of 2026-11-12 say only the 2570 port is outstanding and ASan cas-s3 2/2 red is tracked as CAS-432. Changes: size unset -> small (S): one remaining PR port, clean apply per 2026-11-06 notes; type unset -> task: a port run, not a code change of its own; description: Update paragraph appended. Size: S. Links: related: CAS-432 (ASan cas-s3 lane), CAS-435 (backport of 2730). Would settle it: whether PR 2570 has merged into antalya-26.6 (not checkable from the worktree); ASan cas-s3 lane status on a current head.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: rewrite -> rewrite (high), unchanged.
Size: S (unchanged). Estimate: 1–3 h + CI.
Assessment: size S, estimate 1–3 h (bucket half-day), complexity low, risk low, certainty high.
Recommendation: rewrite the task: Record the twelve merged ports and the independently delivered retirement fix, and leave only the exact CI sign-off and any future source-branch delta.
Finding: All twelve ports shipped. 26.8 already has the #2570 behavior and bounded slots. Exact port-head ASan sign-off is unverified.
Remaining work: Record the source-to-target commit map and the #2570 behavior equivalence. For sign-off, attach the paired ASan CAS S3 results and full CAS gtest counts from the same accepted 26.8 delivery head. Reuse a saved qualifying pair if available. If CI still needs a run, include `CASNsFileIncarnation.*`, `CASRefWedgeEveryAttempt.*` and the sanitizer-only S3 object creation tests in the gate.
Links: CAS-378 owns the 26.6 retirement remainder. CAS-432 owns reproducible ASan lane stability, CAS-437 and CAS-444 own port regressions, and CAS-434 owns the intentional EXPORT PART difference.
Owner questions: 1. Can the later green pair on the receiving release line satisfy AC1, or does sign-off require a green rerun of the port merge head itself? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-436
---
<!-- COMMENTS:END -->

## Final Summary

<!-- SECTION:FINAL_SUMMARY:BEGIN -->
2026-12-23, checked at 65159a3eefb0. The ports merged in PR 2805; the ASan `cas s3` shards and the `CAS*` unit tests are green in run 50840092377. PR 2570 was closed, and its fix reached 26.8 through PR 2831 (`31a9bd92e3d4`).
<!-- SECTION:FINAL_SUMMARY:END -->
