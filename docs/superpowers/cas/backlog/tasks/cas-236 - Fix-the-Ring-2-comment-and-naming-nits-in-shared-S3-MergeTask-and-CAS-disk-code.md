---
id: CAS-236
title: 'Tidy shared-code comments, names and a test tag'
status: Done
assignee: []
created_date: '2026-07-13'
updated_date: '2026-12-26 13:28'
labels:
  - 'user-impact:none'
  - 'area:upstream'
  - 'complexity:small'
  - 'risk:low'
  - 'touches:upstream-code'
  - 'confidence:solid'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:1d'
  - '26.6:out-by-freeze'
milestone: m-4
dependencies: []
references:
  - src/IO/S3Common.h
  - src/IO/S3Defines.h
  - src/Storages/MergeTree/MergeTask.h
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/ContentAddressedMetadataStorage.cpp
  - tests/queries/0_stateless/05011_cas_gc_rebuild_access.sh
priority: low
type: chore
ordinal: 301000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Clean up the listed comments, names and test isolation.

**Why.** The cleanup reduces confusion for maintainers and removes an unnecessary test restriction.

**Goal.** Fix the remaining items without changing product behavior.

**Details.**
- The `projection_uses_parent_transaction` member is absent from `MergeTask.h`.
  The S3 reference to `CasRequestControl.cpp`, cache member names and `no-parallel` tag remain in the fork.

- Historical report: Five small nits, most in fork patches to shared files, so they ship with the Group G carve-outs if not fixed first: - `src/IO/S3Common.h:87-92` overstates what the 412 predicate is shared by; `:102` names the deleted `CasRequestControl.cpp`. - No `static_assert(DEFAULT_EXPECT_CONTINUE_MIN_BYTES == 0)` pins the "disabled by default" claim (`src/IO/S3Defines.h:43`). - `MergeTask::projection_uses_parent_transaction` is a `global_ctx` member (`MergeTask.h:225`) used only at `MergeTask.cpp:570-573`. - `cas_part_folder_cache_*` members (`CA/ContentAddressedMetadataStorage.cpp:307-309`) outlived the setting-key rename. - `05011_cas_gc_rebuild_access.sh` is tagged `no-parallel` only because of a fixed user name; suffix it with the database.

- Historical report: Provenance: BACKLOG/docs-and-cleanup.md#minor [Ring-2 comment/convention nits]; dropped sub-nits: `_ms` column (columns are `started_at`/`expires_at`), `GC REBUILD` spelling (no spelled-out sibling), `poc/` (untracked local dir); ProfileEvents fragment merged into CAS-2.2.
  Verified 2026-09-26 against 6eb16e1cc56 and 8d62c314ec1.

- Historical report: Update 2026-11-21: Nit 3 (`projection_uses_parent_transaction` in global_ctx) no longer applies: the member is not in MergeTask.h. Nits 2 and 4 are still present; nits 1 and 5 not re-checked.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The remaining nits are fixed; S3 edits touch only comments and a `static_assert`
- [ ] #2 `05011_cas_gc_rebuild_access` runs without the `no-parallel` tag and passes in the parallel stateless run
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
First recorded: 2026-07-13 (45a6c8ee2b6, by 'Ring-2 comment/convention nits')

Split off: the two comment fixes in S3Common.h (nit 1 and the CasRequestControl.cpp citation) are done by the task "Correct two stale comments in S3Common.h". Left here: the static_assert on DEFAULT_EXPECT_CONTINUE_MIN_BYTES, the cas_part_folder_cache_* member names and the no-parallel tag of 05011_cas_gc_rebuild_access.sh; criterion 1 then covers only those. New task: CAS-612.

2026-12-23: code is on the local branch `fix/antalya-26.8/cas-backlog-tails` (1974849231d3, ee27a44708a6, 76823dcdb6d4). Both criteria are met; `05011_cas_gc_rebuild_access` passes without `no-parallel`. The `CAS*` unit gate is green on 88cdde0aa2f3, release and ASan. Set Done after the merge.

2026-12-26: the code is in `antalya-26.8` since 2026-12-24: PR 3188 (https://github.com/Altinity/ClickHouse/pull/3188), merge commit `a92b39a03c1f`.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:25
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: on cas-blob-intents: no static_assert on DEFAULT_EXPECT_CONTINUE_MIN_BYTES in S3Defines.h (constant at :46); cas_part_folder_cache_* members still at ContentAddressedMetadataStorage.cpp:312-313; but `projection_uses_parent_transaction` is no longer in MergeTask.h. Changes: description: Update paragraph appended. Pointers stale: S3Defines.h:43 now :46; ContentAddressedMetadataStorage.cpp:307-309 now :312-313; MergeTask.h:225 member gone (nit 3 already done or removed). Would settle it: state of the S3Common.h comment nit and the 05011 no-parallel tag.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged: MergeTask is fixed on 26.8, while the S3 comments, default guard and fixed test users still need attention.
Size: S (unchanged). Estimate: 3–5 h + CI.
Assessment: size S, estimate 3–5 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Make the remaining mechanical edits, keeping the S3 classifier behavior and SQL access checks intact.
Finding: MergeTask is fixed on 26.8. S3 comments and default guard, private names, and two fixed global test users remain.
Remaining work: Update the two S3 comment blocks, add the default assertion by the constant, and rename the three private fields and their uses to match the internal keys. Scope both test user names to `CLICKHOUSE_DATABASE` consistently and remove the tag, retaining the existing error-code assertions and reference. Run `05011_cas_gc_rebuild_access` in the parallel stateless lane and the existing CAS gtest and touched ASan gates.
Links: No prerequisite or unblocker found. Coordinate the shared header with CAS-231, which changes classification behavior. CAS-2.2 owns the separate event text.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-236
---

author: freeze-26.6-20261122
created: 2026-11-22 10:08
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences).
Workaround: No defect that users hit.
Consequences: Misleading comments and a missing compile-time guard.
Exposure: Maintainers.
Fix: 3-5 h.
Effect on this task: The 26.6 change is dropped; the task continues for 26.8.
---
<!-- COMMENTS:END -->
