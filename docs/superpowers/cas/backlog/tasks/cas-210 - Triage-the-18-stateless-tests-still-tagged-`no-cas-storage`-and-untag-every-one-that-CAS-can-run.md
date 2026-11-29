---
id: CAS-210
title: Review remaining CAS stateless test exclusions
status: To Do
assignee: []
created_date: '2026-09-04'
updated_date: '2026-11-22 10:08'
labels:
  - 'user-impact:none'
  - 'area:testing'
  - 'area:ci'
  - 'complexity:medium'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:review'
  - 'impact:operability'
  - groomed-20261121
  - 'groom-20261121:rewrite'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'estimate:2-3d'
  - '26.6:out-by-freeze'
milestone: m-8
dependencies: []
references:
  - tests/queries/0_stateless
documentation:
  - docs/superpowers/cas/2026-09-04-stateless-lane-triage.md
priority: medium
type: task
ordinal: 267000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Review tests excluded from the CAS storage lane.

**Why.** Excluded tests leave their behavior unchecked on that lane.

**Goal.** Run supported cases and explain each remaining exclusion.

**Details.**
- On 2026-09-26, 18 tests carried `no-cas-storage` (tag renamed in `c4f0ba4184f`): broken-part and lost-part tests (`02253`-`02255`, `02369`, `02370`, `02444`, `04215`), `s3_plain` DROP (`02980` x2), fetch-partition pool (`03350`), export-part (`03572` x3, `03608`), reader-executor (`04316`, `04327`, `04328`) and `04286`.
  Each tag hides a behaviour the CA-s3 lane never exercises.
  Point-fixes landed earlier and the full local run of 2026-09-04 (11137 tests) had no class-B 404.
  Classify each as recoverable, real CAS bug, or genuinely unsupported, following the `cas-test-triage` procedure.

- Provenance: BACKLOG/testing-and-ci.md [ca-s3-stateless-lane];
  tag count re-measured 2026-09-26 against 8b87aa15d21.

- Update 2026-11-21: Remaining scope at work/antalya-26.8/cas-blob-intents: 7 listed tests (02980_s3_plain_DROP_TABLE_MergeTree, 02980_s3_plain_DROP_TABLE_ReplicatedMergeTree, 03350_alter_table_fetch_partition_thread_pool, 04286_cas_remote_data_paths, 04316_reader_executor_basic, 04327_reader_executor_metrics, 04328_reader_executor_kpi_async_metric).
  Whether the 11 untagged ones are green on the CA-s3 lane was not checked.

- Current correction: six of those files carry the tag in `cas-pr1`. `03350_alter_table_fetch_partition_thread_pool.sql` retains an explanatory comment but no tag.
  Verify whether it runs in the lane.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Each of the 18 original tests is green on the CA-s3 lane, or keeps the tag with a one-line reason in the test file
- [ ] #2 Every real CAS bug found gets its own task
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
First recorded: 2026-09-04 (5d9bb3ec707, by 'ca-s3-stateless-lane')

2026-10-22, on `feature/cas-disk-transactions` @ 7a16106160c (19 commits on PR Altinity/ClickHouse#2579 head e612f2f6c94, antalya-26.8): `EXPORT PART`/`EXPORT PARTITION` are allowed on CAS disks (`MergeTreeData::checkAlterPartitionIsPossible`) and the export-partition descriptor write is atomic there (`MergeTreePartitionExportScheduler::persist`); the six export tests (03572 x3, 03608 and two more) lost `no-cas-storage` and pass on the CAS-S3 lane. Recount the tag after the branch lands.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:24
---
Grooming 2026-11-21. Verdict: rewrite (high). Evidence: cas-pr1 tests/queries/0_stateless: only 7 files still carry no-cas-storage: 02980 x2 (s3_plain DROP), 03350, 04286, 04316, 04327, 04328. The broken-part and lost-part tests (02253-02255, 02369, 02370, 02444, 04215) and the export tests (03572 x3, 03608) no longer carry it.. Changes: impact:operability; description: Update paragraph appended. Pointers stale: '18 tests' count is out of date (now 7 files); the list in the description includes 11 already untagged..
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: rewrite -> rewrite (high), unchanged.
Size: M (unchanged). Estimate: 12–18 h + CI.
Assessment: size M, estimate 12–18 h (bucket 2-3d), complexity medium, risk low, certainty high.
Recommendation: rewrite the task: Reconcile six active exclusions, seven migrations and the outstanding proof of coverage on each release line.
Finding: Six active tags, not seven. The seven broken/lost-part tests moved to ordinary-disk integration fixtures.
Remaining work: Recast AC1 as explicit per-fixture disposition. Record the five justified exclusions, and remove the sixth only with CAS-209's one-disk traversal proof and a successful `04286` on CAS-S3. Retrieve named actual results for all six export fixtures and `03350` on CAS-S3. Target `03350` on local CAS separately, retaining its concurrency assertion and checking detached data if a dedicated CAS regression is needed.
Links: CAS-209 gates `04286`; CAS-279 covers related mountpoint-directory handling. CAS-277 owns emulation atomic publication, if reproduced. CAS-434 and CAS-450 cover export sanitizer history, CAS-115 documents backup coverage.
Owner questions: 1. Should closure require CAS-native equivalents of the seven migrated filesystem cases or record those as separate coverage work?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-210
---

author: freeze-26.6-20261122
created: 2026-11-22 10:08
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences).
Workaround: No defect that users hit.
Consequences: Tests excluded from CAS lanes lose coverage (test coverage).
Exposure: CI only.
Fix: 12-18 h of triage.
Effect on this task: The 26.6 reconciliation is dropped; the task continues for 26.8.
---
<!-- COMMENTS:END -->
