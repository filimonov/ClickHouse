---
id: CAS-95
title: Verify the CAS directory-probe request reductions (#2439)
status: To Do
assignee: []
created_date: '2026-07-06'
updated_date: '2026-12-21 18:34'
labels:
  - 'user-impact:none'
  - 'area:read-path'
  - 'confidence:solid'
  - 'origin:otel-demo-audit'
  - 'origin:canary'
  - 'origin:issue'
  - 'impact:availability'
  - 'impact:cost'
  - groomed-20261121
  - 'groom-20261121:rewrite'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:small'
  - 'difficulty:medium'
  - 'risk:low'
  - 'estimate:1d'
milestone: m-0
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/ContentAddressedMetadataStorage.cpp
  - 'https://github.com/Altinity/ClickHouse/issues/2439'
documentation:
  - docs/superpowers/reports/2026-09-25-otel-demo-cas-s3-budget-audit.md
priority: low
type: enhancement
ordinal: 130000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Directory probes have caused costly S3 request bursts during startup and monitoring. Some probe costs remain after the part-file fix.

**Example.** An `otel.demo` restart took 2 min 11 s to accept connections and issued 77k LISTs in three minutes.

**Goal.** Verify the shipped part-file fix at different part counts and measure the remaining catalog probes. Close issue #2439 with before/after evidence.

**Details.**
- The 26-table, 1,672-part stand received 537 `503 Slow Down` responses and failed 139 uploads, including 108 ref-lane writes. Steady state had 155 LISTs per 10 minutes and ~150-200k catalog GETs per day from `system.detached_parts` polling.
- The three call chains are part-file `existsDirectory` (audit F15), table-dir `listDirectory` (F16), and the `detached` probe (F21). Originally open on both branches, the part-file fix landed in `2243045e8ed` (PR 2440, `cas-blob-intents` tree). `CAS-95.1` owns that fix.
- `CAS-95.2` was parked on 2026-09-27: its proposed cache was judged unsafe or not worth the mechanism. The `clearOldTemporaryDirectories` LIST half of the original AC #2 was withdrawn, so 155 LIST per 10 min remains. `CAS-95.3` owns remaining catalog probes.
- Measure a native-S3 restart at two part counts with fixed tables and policy. Capture prefix-level requests through readiness, including `_files/` LISTs, catalog GETs, `S3ListObjects` and `CASOtherGet`. The latter also counts other keys.
- Provenance: `BACKLOG/performance.md#scale-findings` [startup O(refs)], deleted as superseded by F15/F16/F21 and #2439; roadmap §2 'No LIST on directory probes'. Verified 2026-09-26 against `dd0ed2f263a` and `0dbbd797792`. See https://github.com/Altinity/ClickHouse/issues/2439 and `CAS-322`.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Measure restarts at two part counts and verify part-file LIST count is independent of N.
- [ ] #2 Measure warm `system.detached_parts` catalog requests and track their reduction in `CAS-95.3`. The `clearOldTemporaryDirectories` LIST target is withdrawn.
- [ ] #3 Close issue #2439 with before/after `S3ListObjects` and `CASOtherGet` numbers.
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
First recorded: 2026-07-06 (4abf5b743ed, by 'startup O')

Spec rev.1 (2026-09-26) for 95.1+95.2: docs/superpowers/specs/2026-09-26-cas-directory-probes-no-list-design.md; codex review loop in progress; implementation branch to be cut from altinity/antalya-26.6. 95.3 stays open.

2026-09-27: scope reduced to 95.1 (PartFile shape); 95.2 closed, see spec section 0; acceptance #2's clearOldTemporaryDirectories half withdrawn (155 LIST per 10 min stays).

2026-09-30, CI evidence from PR #2396 (Stress test amd_asan_ubsan, cas s3 storage, head dd44241da88f): the pre-stress restart with async_load_databases=false issued 23,739 S3 requests in the first 40 s of synchronous table loading for 106 parts on cas_s3; 18,692 of them (79%) are LISTs of `cas/ns/state/<ns>/_files/`, over only 24 distinct prefixes (one prefix listed 3,681 times, median 300), about 176 LISTs per part. The rest: 1,567 manifest GETs (~15 per part), 1,279 ref-log, 1,084 blob, 782 ns/state, 287 ref_catalog. The server reached 94.7% of loading when the stress script gave up after ~75 s (CAS-322). Same signature as the otel-demo restart. Parsed log: lane-g/tmp/pr2396/h3/stress_asan_cas/sync_load.log.

2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): partly done. Evidence: Part-file fix shipped (`05053_cas_part_file_probes_no_list`, `CASDirectoryProbes.CheckSizeProbesOfFiftyPartsAddNoList`, `test_cas_s3::test_attach_lists_do_not_grow_with_parts` at `tests/integration/test_cas_s3/test.py:279`): AC1 is covered by regression tests. Left: AC2 (warm `detached_parts` catalog requests, tracked in CAS-95.3); AC3 closing #2439 with before/after numbers. Priority high -> low: what is left is a measurement, a stand run, a test or diagnostics.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:27
---
Grooming 2026-11-21. Verdict: rewrite (medium). Evidence: cas-pr1: merge 2243045e8ed (PR 2440, fix/antalya-26.6/cas-part-file-probes-no-list) is an ancestor of work/antalya-26.8/cas-blob-intents, so the part-file probe subtask (CAS-95.1) landed; CAS-95.3 (detached / table-dir probes) is still a separate open task. Changes: impact:availability; impact:cost; description: Update paragraph appended. Links: children CAS-95.1, CAS-95.2, CAS-95.3. Would settle it: No before/after S3ListObjects and CASOtherGet numbers for issue 2439 (AC#3) and no restart measurement showing LIST count independent of part count (AC#1) were found..
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: rewrite -> rewrite (high), unchanged.
Size: M -> S (label updated). Estimate: 1 day + CAS-95.3.
Assessment: size M -> S, estimate 1 day (bucket 1d), complexity medium, risk medium -> low, certainty high.
Recommendation: rewrite the task: Mark the part-file fix delivered, keep native-S3 restart measurement as the verification remainder, and leave cold catalog probes to CAS-95.3.
Finding: Part-file probes shipped. Archived cold ATTACH uses 5 S3 LISTs, but startup and cold catalog budgets remain open.
Remaining work: Retain the existing regression and extend the yardstick with a native-S3 full restart at two part counts, constant tables/policy, and a pinned pre/post pair. Capture prefix-level HTTP requests through readiness, including `_files/` LISTs and exact catalog GETs alongside `S3ListObjects` and `CASOtherGet` (the latter also counts other keys under the same bucket of events, `Backend/CasInstrumentedBackend.cpp:118–153`).
Links: CAS-95.1 shipped, CAS-95.2 parked by owner, CAS-95.3 owns the catalog budget and cites CAS-176/decision-5. CAS-176’s foreground append optimization leaves these cold read contracts intact. CAS-322 is the overlapping old restart symptom.
Owner questions: 1. Is the surviving performance target the detached query’s catalog budget alone, or should CAS-95.3 also target repeated catalog GETs on disks where cleanup finds no namespace?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-95
---
<!-- COMMENTS:END -->
