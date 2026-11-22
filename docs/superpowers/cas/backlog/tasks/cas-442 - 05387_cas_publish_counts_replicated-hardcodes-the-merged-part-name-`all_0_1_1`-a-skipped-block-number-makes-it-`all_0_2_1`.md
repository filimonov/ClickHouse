---
id: CAS-442
title: >-
  05387_cas_publish_counts_replicated hardcodes the merged part name
  `all_0_1_1`; a skipped block number makes it `all_0_2_1`
status: Done
assignee: []
created_date: '2026-11-06 22:01'
updated_date: '2026-11-22 00:58'
labels:
  - cas
  - ci
  - test
  - 'theme:ci-stabilization'
  - 'area:testing'
  - 'complexity:trivial'
  - 'risk:low'
  - 'confidence:solid'
  - 'impact:operability'
  - groomed-20261121
  - 'groom-20261121:done'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:done'
  - 'deep-20261122:close-done'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:1h'
dependencies: []
priority: medium
type: bug
ordinal: 545000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
PR 2805 @8c26e8792eb, job `Stateless tests (amd_asan_ubsan, cas s3 storage, parallel, 1/2)`: reference `replicated_merge 1 0 3`, got `replicated_merge 0 0 3`. part_log of the run (database test_c6x3o3i6p0w4): r1 NewPart all_0_0_0, r2 DownloadPart all_0_0_0, r1 NewPart all_2_2_0 (block number 1 was skipped), r2 DownloadPart all_2_2_0, r1 MergeParts all_0_2_1 (rows 2000). The merge was published once under its final name, as the test asserts, but the test counts `ref_name = 'all_0_1_1'`. 3 reruns passed. Fix: take the merged part's name from system.parts (active, level > 0) instead of the literal, or match `ref_name LIKE 'all_%_1'`. The test lives on antalya-26.6 and on the PR 2805 port branch. Log: https://altinity-build-artifacts.s3.amazonaws.com/PRs/2805/8c26e8792eb4d675d6cfa59b06f8e31b38471008/stateless_tests_amd_asan_ubsan_cas_s3_storage_parallel_1_2/part_log.tsv.zst
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The test derives the merged part name instead of hardcoding it, on antalya-26.6 and on the 26.8 port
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
2026-11-06: fixed on the PR 2805 branch as 4810e687c92 (system.parts name instead of the literal); 5/5 local runs OK on a standalone 26.8 stand. The antalya-26.6 copy still has the literal.

2026-11-12: PR https://github.com/Altinity/ClickHouse/pull/2805 merged into antalya-26.8 as db0431e95cd (head 2f89c5db182, approved by mkmkme). The fix is on the base branch. Close after the first antalya-26.8 run that shows the lane green.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: done (medium). Evidence: cas-pr1 tests/queries/0_stateless/05387_cas_publish_counts_replicated.sh:43 takes the merged part name from system.parts (active, level > 0). Changes: area set to testing; size unset -> trivial (XS): 26.6 copy only; risk set to low; confidence set to solid; impact:operability. Size: XS. Would settle it: The antalya-26.6 copy still has the literal per the 2026-11-06 note (cannot be checked from this worktree); no green lane run recorded.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: done -> done (high), unchanged.
Size: XS (unchanged). Estimate: 20–35 min closure.
Assessment: size XS, estimate 20–35 min (bucket 1h), complexity low, risk low, certainty high.
Recommendation: close as done: The 26.8 fix has named passes in the affected ASan shard, and the checked 26.6 release ref lacks this test and its owner-move event. (status set to Done)
Finding: Fixed test passed affected ASan shard. Local 26.6 lacks the fixture and its owner-move event.
Remaining work: Record the exact pass and correct the release scope in the closure. No code, test or docs change is needed. If a maintained branch with the old fixture is identified, port the existing exact-name lookup and rerun the named test on the affected ASan lane. Preserve the three counts and both move endpoints. A name glob or default part name would weaken the assertion. Keep product code and frozen store formats out of the test-only fix.
Links: CAS-436 records PR 2805 delivery. CAS-450 AC6 can cite the named pass. CAS-411 owns broader move oracles, including the missing replica row-count check. CAS-432 tracks the separate ASan 2/2 failure.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-442
---
<!-- COMMENTS:END -->

## Final Summary

<!-- SECTION:FINAL_SUMMARY:BEGIN -->
Closed by deep grooming 2026-11-22: The 26.8 fix has named passes in the affected ASan shard, and the checked 26.6 release ref lacks this test and its owner-move event. Fixed test passed affected ASan shard. Local 26.6 lacks the fixture and its owner-move event.
<!-- SECTION:FINAL_SUMMARY:END -->
