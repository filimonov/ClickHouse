---
id: CAS-209
title: Limit `system.remote_data_paths` queries to the requested disk
status: To Do
assignee: []
created_date: '2026-07-25'
updated_date: '2026-11-30 22:53'
labels:
  - 'user-impact:medium'
  - 'area:upstream'
  - 'area:testing'
  - 'complexity:small'
  - 'risk:low'
  - 'touches:upstream-code'
  - 'confidence:solid'
  - 'origin:review'
  - 'upstream:fixed-master'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'estimate:1d'
  - '26.6:out-by-freeze'
  - 'stab-20261201:skipped'
milestone: m-5
dependencies: []
references:
  - src/Storages/System/StorageSystemRemoteDataPaths.cpp
  - tests/queries/0_stateless/04286_cas_remote_data_paths.sh
  - >-
    https://github.com/ClickHouse/ClickHouse/blob/master/src/Storages/System/StorageSystemRemoteDataPaths.cpp
priority: low
type: upstream
ordinal: 266000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A query for one disk still walks all disks.

**Example.** The test `04286_cas_remote_data_paths` timed out after 600 s.

**Goal.** Backport disk filtering and avoid unrelated disk traversal.

**Details.**
- The fork still has the filter TODO at `src/Storages/System/StorageSystemRemoteDataPaths.cpp:154`.
  The upstream change is a backport, not a new upstream implementation.

- Historical report: `StorageSystemRemoteDataPaths.cpp:153` still has `TODO: applyFilters` on both branches, so every query walks every disk.
  This timed out `04286_cas_remote_data_paths` at 600 s; the test is tagged `no-cas-storage` as a mitigation.
  Generic code: needs a consult before editing, and belongs in an upstream PR.

- Historical report: Provenance: BACKLOG/testing-and-ci.md#remote-data-paths-no-pushdown; verified 2026-09-26 against 8b87aa15d21 and 8d62c314ec1.

- Historical report: Update 2026-11-21: Upstream master now implements applyFilters for system.remote_data_paths (disk_name pushdown, StorageSystemRemoteDataPaths.cpp:222-260); the PR number was not looked up.
  This branch still has the TODO at :154, so the work is a sync/backport of that upstream change, not a new upstream PR; the no-cas-storage tag on 04286_cas_remote_data_paths can be revisited after it lands.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `WHERE disk_name = '<d>'` visits only that disk, shown by a test that counts visited disks or by timing on a many-disk config
- [ ] #2 `04286_cas_remote_data_paths` runs on the CA-s3 lane without the `no-cas-storage` tag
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
First recorded: 2026-07-25 (30f0e1dc93c, by 'remote-data-paths-no-pushdown')

2026-12-01, stabilization batch 3: not taken as a small fix. The upstream commit 5155d6867fd applies cleanly, but it changes an error path: it evaluates eligible disk_name expressions on every configured disk name before non-remote disks are discarded, so a filter such as toUInt64(if(disk_name = 'default', 'invalid', '1')) = 1 can throw during pushdown where it did not. Not a silent backport for a small-fix pull request; take it as its own port with that behavior stated. Evidence: tmp/stab/batch-03/SPEC-REVIEW-r1-sol.md.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:24
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-blob-intents src/Storages/System/StorageSystemRemoteDataPaths.cpp:154 still carries the TODO for applyFilters; upstream master already implements ReadFromSystemRemoteDataPaths::applyFilters with a disk_name predicate (StorageSystemRemoteDataPaths.cpp:222-260), so the fix is upstream and the branch lacks it. Changes: upstream reference added; description: Update paragraph appended. Upstream: fixed-master (https://github.com/ClickHouse/ClickHouse/blob/master/src/Storages/System/StorageSystemRemoteDataPaths.cpp); needs a backport.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 5–8 h + CI.
Assessment: size S, estimate 5–8 h (bucket 1d), complexity medium, risk low, certainty high.
Recommendation: schedule: Backport the focused upstream pruning commit and verify both the traversal savings and the loaded CAS-S3 test before removing its exclusion.
Finding: Upstream 5155d6867fd is absent from all target refs. Its row tests cannot prove disk pruning, and 04286 remains excluded.
Remaining work: Port the single `applyFilters` hunk and its test using the target suite's numbering. Preserve current disk eligibility, shadow traversal and exception behavior. Add mixed-column `OR` and `AND` checks to the row cases. Prove work avoidance separately with two isolated remote disk prefixes and a test endpoint request ledger, reset after fixture setup, or the card's before/after many-disk timing with result parity.
Links: No technical prerequisite. Unblocks the last `04286` exclusion in CAS-210. CAS-279 shares the test but concerns directory handling, whose HEAD-based traversal checks are already at `ContentAddressedMetadataStorage.cpp:1573,2047–2054`.
Owner questions: 1. Which release lines should get the backport, 26.8 only or 26.8 and 26.6?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-209
---

author: freeze-26.6-20261122
created: 2026-11-22 10:07
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences).
Workaround: None needed.
Consequences: A path query on one disk scans other remote disks (slow query, CI timeout).
Exposure: Path queries on busy CAS disks.
Fix: Upstream pruning commit, small.
Effect on this task: The 26.6 backport is dropped; the task continues for 26.8.
---
<!-- COMMENTS:END -->
