---
id: CAS-70.1
title: Record the sanitizer evidence for the hot-key death test
status: Done
assignee: []
created_date: '2026-09-26'
updated_date: '2026-12-23 00:50'
labels:
  - 'user-impact:none'
  - 'area:testing'
  - 'complexity:trivial'
  - 'risk:low'
  - 'confidence:plausible'
  - 'origin:review'
  - 'impact:operability'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:1h'
dependencies: []
references:
  - src/Disks/tests/gtest_cas_ref_catalog.cpp
  - ci/defs/job_configs.py
documentation:
  - docs/superpowers/plans/2026-09-04-cas-hot-key-lane-phase-a.md
parent_task_id: CAS-70
priority: low
type: task
ordinal: 85000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** The phase A plan does not cite evidence for its sanitizer gate.

**Why.** The review found an archived ASan/UBSan run that passed the death test and 15 lane tests.

**Goal.** Record the retained evidence in the plan.

**Details.**
- Current correction: the 2026-11-22 deep study reports that an archived ASan/UBSan run passed this death test and all 15 lane tests. The plan still needs the citation; the test is now at `gtest_cas_ref_catalog.cpp:3188`.
- `CASRefCatalogDeathTest.AStaleHintCasAdmitEntryAdmitsWhenTheStoreHasRoomAborts` (`src/Disks/tests/gtest_cas_ref_catalog.cpp:2516`, both branches) was recorded as never executed under a debug or sanitizer build (phase A plan, Task 6 step 2).
- Altinity CI runs `Unit tests (asan_ubsan)`, `(tsan)` and `(msan)` on pull requests, so it may have run since the lane landed; the original review found no report proving it.
- Either cite a CI unit-test report where it passed, or run `CASRefCatalog*:CASHotKeys.*` once in a local ASan build.

- Provenance: BACKLOG/performance.md#hot-key-lane-phase-a-followups (first outstanding bullet). Verified 2026-09-26 against 59494ebf366 and 0dbbd797792.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [x] #1 A link to a CI unit-test report, or a local ASan log, shows the death test and the `CASHotKeys.*` suite passing
- [x] #2 The phase A plan's status table is updated to reference that evidence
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

Identifier trace: the earliest docs mention of `CASRefCatalog` is 2026-08-03 (0f7b755bb16); the finding itself has no record before this migration, so the creation date stays 2026-09-26.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: The death test still exists at src/Disks/tests/gtest_cas_ref_catalog.cpp:2961 (cas-pr1); no sanitizer-run record found in the task or plan.. Changes: impact:operability. Pointers stale: gtest_cas_ref_catalog.cpp:2516 is now :2961.. Would settle it: A CI unit-test report (asan_ubsan job) listing CASRefCatalogDeathTest.AStaleHintCasAdmitEntryAdmitsWhenTheStoreHasRoomAborts as passed; not searched here..
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: the requested ASan evidence exists and the plan still needs its citation.
Size: XS (unchanged). Estimate: 20–40 min.
Assessment: size XS, estimate 20–40 min (bucket 1h), complexity low, risk low, certainty high.
Recommendation: rewrite the task: Record the November 11 gate in the phase A plan and close the evidence follow-up.
Finding: Archived ASan/UBSan passed the exact death test and all 15 lane tests. The phase A plan still needs the citation.
Remaining work: Update the Task 6 status row, adjacent prose, frontmatter description and stale rerun instructions in the phase A plan. Record the build SHA, filter, result and a reference to a retained log or retained case-level excerpt. Keep Task 7 open for its independent workload measurement. This is documentation-only. Keep the existing exception oracle, error propagation and format.
Links: Child of CAS-70, whose section also identifies this archive. No prerequisite. CAS-70.3's performance gate is independent. A small documentation commit fits stabilization follow-up.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-70.1
---
<!-- COMMENTS:END -->

## Final Summary

<!-- SECTION:FINAL_SUMMARY:BEGIN -->
2026-12-23, The hot-key lane plan quotes the ASan log of 2026-11-11 with the death test and the lane suite.
<!-- SECTION:FINAL_SUMMARY:END -->
