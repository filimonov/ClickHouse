---
id: CAS-438
title: Compare slow randomized reads on CAS and plain S3
status: To Do
assignee: []
created_date: '2026-11-06 15:26'
updated_date: '2026-11-22 00:59'
labels:
  - 'user-impact:medium'
  - cas
  - ci
  - 'theme:ci-stabilization'
  - 'area:ci'
  - 'risk:low'
  - 'confidence:plausible'
  - 'impact:operability'
  - groomed-20261121
  - 'groom-20261121:done'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:trivial'
  - 'difficulty:low'
  - 'estimate:1h'
dependencies: []
priority: low
type: bug
ordinal: 541000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A test read took much longer under one set of randomized settings. It is unknown whether CAS adds to the delay.

**Example.** Nine queries took 166–183 s each in PR 2805, versus 0.03–1.2 s without those settings.

**Goal.** Compare CAS and plain S3 reads with the same settings. Fix any CAS-specific slowdown or adjust the test.

**Details.**
- The test now has `no-random-settings` in `tests/queries/0_stateless/03927_autopr_input_bytes_estimation_prewhere_filter.sql:1`. This avoids the recorded CI trigger; it does not establish the cause of the slow reads.
- PR 2805 @a2147e55697, Stateless tests (amd_binary, cas s3 storage, parallel): timeout 1200 s. Not a hang: the 9 SELECTs over test.hits (8.87M rows, 1084 marks, parallel replicas x3) take 166-183 s each with the randomized settings and 0.03-1.2 s without them (query_log: tmp/lanes/ci/dl2805_sl/query_log.tsv.zst, slow run settings as SET statements: tmp/lanes/ci/03927_slow_settings.sql). The CI minimizer ran out of budget; the only run with a settings subset (172 of 173) was slow too. Settings that differ between every slow and every fast run include enable_filesystem_cache=0 (fast runs read test.hits from the local cache, slow runs from S3), merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability=0.99, max_read_buffer_size=719992, merge_tree_min_bytes_per_task_for_remote_reading=16777216, filesystem_prefetches_limit=0, use_page_cache_for_object_storage=1. The same test passed in 4-7 s on the cas lanes of PR 2799, 2577 and 2802 (other random settings). Open question: does the CAS disk read path add anything over a plain s3 disk under these settings? To do: A/B locally (plain s3 disk vs cas disk, test.hits, the SET file), then either a CAS fix or a test tag/setting override proposal.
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
2026-11-06: fix on PR 2805 @8c26e8792eb (branch A): no-random-settings on 03800 and 03927, commit message links PR 2013 and the 2805 cas-lane job.log. Branch A also merged altinity/antalya-26.8 (0a4515c9f63, PR 2646). 2812 content already on the branch as 086efc95363, nothing to cherry-pick. 00165/00139/00038/00446 tags from PR 2013 deliberately not ported: no recorded reason for them.

2026-11-12: PR https://github.com/Altinity/ClickHouse/pull/2805 merged into antalya-26.8 as db0431e95cd (head 2f89c5db182, approved by mkmkme). The fix is on the base branch. Close after the first antalya-26.8 run that shows the lane green.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: done (medium). Evidence: cas-pr1 tests/queries/0_stateless/03927_autopr_input_bytes_estimation_prewhere_filter.sql line 1 carries no-random-settings (fix 8c26e8792eb merged with PR 2805). Changes: area set to ci; size unset -> small (S): A/B of plain s3 vs cas disk if the open question is pursued; risk set to low; confidence set to plausible; impact:operability; type unset -> bug: CI slowness under randomized settings; priority unset -> low: no priority set; test is tagged out of randomized settings. Size: S. Would settle it: The open question (does the CAS read path add cost over a plain S3 disk under those settings) was never A/B tested; the tag only hides it. A green antalya-26.8 lane run is also not recorded.
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: done -> rewrite (high), CHANGED: the mitigation shipped, the observed scan used Web storage, and the stated base-run sign-off is unverified.
Size: S -> XS (label updated). Estimate: 30–45 min sign-off.
Assessment: size S -> XS, estimate 30–45 min (bucket 1h), complexity low, risk low, certainty high.
Recommendation: rewrite the task: Keep the landed mitigation and reduce the remaining scope to branch CI sign-off.
Finding: The timed-out scan was on the Web disk. The tag shipped and PR lanes passed. First green AMD base sign-off is unverified.
Remaining work: Find the first post-merge `antalya-26.8` AMD binary CAS S3 CI record with the named test OK, elapsed time and whole-job status, and link it under CAS-450 AC6. No new test or code for that sign-off. If the owner wants a separate cold-read benchmark, start by reproducing the Web case with just cache state varied. Then materialize identical parts on real plain S3 and CAS S3 disks on the same store.
Links: CAS-436 delivered the tag through PR #2805. The remaining evidence unblocks CAS-450 AC6 for this case. CAS-432 tracks separate ASan lane qualification. No new stabilization commit needed.
Owner questions: 1. Should the cold-read comparison be a separate performance task, or should this stop at the named base-lane pass?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-438
---
<!-- COMMENTS:END -->
