---
id: CAS-327
title: Check and clean up temporary projection entries
status: Done
assignee: []
created_date: '2026-09-30 15:03'
updated_date: '2026-12-21 17:21'
labels:
  - 'user-impact:none'
  - 'area:write-path'
  - 'confidence:needs-measurement'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:2-3d'
dependencies: []
references:
  - >-
    docs/superpowers/reports/2026-09-30-cas-part-removal-flow/02-design-inputs.md
priority: high
type: research
ordinal: 416000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Inspect a multi-level projection merge for temporary entries in its parent manifest.

**Why.** Intermediate `<parent>/<p>_N.tmp_proj` parts may leave unused files behind.

**Goal.** Inspect the final manifest and fix cleanup if temporary entries remain.

**Details.**
- The earlier committed-metadata probe described below is no longer the CAS removal path.
- CAS removal now calls `removeSharedRecursive` directly (`DataPartStorageOnDiskBase.cpp:1051-1057`); the deep study traces a separate staging cleanup concern.
- The leak remains unverified.
- Historical account: Temporary projection sub-parts `<parent>/<p>_N.tmp_proj` are never removed on a CAS disk: `removeIfNeeded` sees them through the held transaction (`DataPartStorageOnDiskFull.cpp:63-72` at antalya-26.6 @e2dd0f5d343), but `remove` probes committed metadata, logs 'doesn't exist' and returns (`DataPartStorageOnDiskBase.cpp:981-988`).
- Not verified: whether the staged entries of the intermediate merge levels then end up in the published parent manifest (`MergeProjectionPartsTask.cpp:130-138`), i.e. whether a part with projections carries dead files.
- Source: `docs/superpowers/reports/2026-09-30-cas-part-removal-flow/02-design-inputs.md`, 'Surprising' item 3.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [x] #1 A part with a projection built by a multi-level projection merge is inspected: its manifest lists no `.tmp_proj` entries, or the leak is shown with the manifest
- [ ] #2 If entries leak: a follow-up task with the fix shape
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
2026-12-19: the leak is CONFIRMED by a run on a release server built from `38bfabf59d6a` (base `antalya-26.8` line), default settings. `ALTER TABLE ... MATERIALIZE PROJECTION` on a part of more than 1048449 rows (default `min_insert_block_size_rows`) builds two or more temporary projection parts; the published manifest of the mutated part keeps every `<proj>_<n>.tmp_proj/*` entry next to the final `<proj>.proj`. Seen for `Wide` and `Compact` parts and for aggregating and sorting projections. User-visible effects: `CHECK TABLE` fails on such a part with code 107 `FILE_DOESNT_EXIST` (`p_sort_2.tmp_proj not in manifest of ...`); about one extra copy of the projection stays referenced per part until the part is merged or dropped. `SYSTEM CAS FSCK` reports Ok and query results are correct. `OPTIMIZE ... FINAL` publishes a clean manifest and GC then reclaims the blobs. Not run: Replicated tables, `Packed` parts, `UPDATE`/`DELETE` mutations that rebuild a projection, a real S3 store, a server restart. Reproducer and outputs: `docs/superpowers/cas/reports/2026-12-19-tmp-proj-leak/`. The user-impact label `none` no longer holds: `CHECK TABLE` fails with default settings.

2026-12-19: fix in draft PR https://github.com/Altinity/ClickHouse/pull/3170 (branch fix/antalya-26.8/cas-tmp-projection-leftovers, head a8e14e69ce1a). Close when it merges.

2026-12-21: PR 3170 merged into antalya-26.8 as 6e45a6807fa2 (head c39cf1a58052). Staged entries of .tmp_proj directories are discarded in removeRecursive; tests 06187, 06188 and the gtest suite CASTransactionNestedRemove cover it. A release without that pull request must list the limitation in the known issues.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:24
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: question still open: ContentAddressedTransaction.cpp:1526-1531 handles the tmp_proj to .proj rename and gtest_ca_transaction.cpp:1157-1172 covers one rename, but no test or note inspects a manifest after a multi-level projection merge. Changes: none. Pointers stale: DataPartStorageOnDiskFull.cpp:63-72, DataPartStorageOnDiskBase.cpp:981-988 and MergeProjectionPartsTask.cpp:130-138 are 26.6 line cites, not rechecked. Would settle it: the manifest of a part whose projection came from a multi-level projection merge, listing whether .tmp_proj entries remain (AC1).
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: the live code has an intact leak path, but CAS removal now bypasses the committed-directory probe described in the task.
Size: S -> M (label updated). Estimate: 1–1.5 d capture, 1.5–2 d fix.
Assessment: size S -> M, estimate 1–1.5 d (bucket 2-3d), complexity medium, risk low -> medium, certainty high.
Recommendation: rewrite the task: Capture the committed manifest for a forced multi-level spill and fix cleanup on the parent transaction if the capture confirms the static trace.
Finding: Consumed projection spills stay in the parent staging map. Current CAS removal takes a fresh transaction and does nothing.
Remaining work: Follow-up shape: discard consumed temporary projection paths from the parent CAS staging before publish. Use the held parent transaction and limit recursive staging removal to an exact slash-terminated `.tmp_proj` subtree for that parent. Keep the change local to temporary-projection cleanup and the CAS nested-removal branch.
Links: No prerequisite. Coordinate with CAS-508's staging bookkeeping and preserve its projection rekey tests. CAS-347's top-level commit proposal is unrelated to nested spill disposal.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-327
---
<!-- COMMENTS:END -->
