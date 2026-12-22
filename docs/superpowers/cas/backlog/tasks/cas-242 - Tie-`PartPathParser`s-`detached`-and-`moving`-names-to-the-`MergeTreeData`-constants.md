---
id: CAS-242
title: Keep part directory names in sync with MergeTree
status: Done
assignee: []
created_date: '2026-08-04'
updated_date: '2026-12-22 12:04'
labels:
  - 'user-impact:none'
  - 'area:read-path'
  - 'complexity:trivial'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:1h'
milestone: m-4
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Parts/PartPathParser.h
  - src/Storages/MergeTree/MergeTreeData.h
priority: low
type: chore
ordinal: 307000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Tie the parser directory names to the `MergeTreeData` constants.

**Why.** A future upstream rename could otherwise make the parser misinterpret paths.

**Goal.** Make a mismatch fail at build time.

**Details.**
- `CA/Parts/PartPathParser.h:25,41` hardcode `kDetachedDirName = "detached"` and `kMovingDirName = "moving"` instead of using
`MergeTreeData::DETACHED_DIR_NAME` / `MOVING_DIR_NAME` (`src/Storages/MergeTree/MergeTreeData.h:227-228`). If upstream ever renames
either directory, the parser misparses part paths silently. If including `MergeTreeData.h` is too heavy for this header,
a `static_assert` of equality in a `.cpp` that already includes both is enough.

- Provenance: BACKLOG/docs-and-cleanup.md#orphan-triage-2026-08-04 [partpathparser-duplicated-path-constants]; verified 2026-09-26 against 6eb16e1cc56 and 8d62c314ec1.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The existing part-path parser gtests pass unchanged
- [ ] #2 `unit_tests_dbms` fails to build if the parser's names and the `MergeTreeData` constants differ.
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
First recorded: 2026-08-04 (f08734d17df, by 'partpathparser-duplicated-path-constants')

2026-12-01: done in the stabilization branch work/antalya-26.8/cas-stabilization-small-clean, commit f5aa7142947e; not pushed yet. Spec and reviews: tmp/stab/batch-04/.

The change is in draft pull request https://github.com/Altinity/ClickHouse/pull/3167 as commit `2fef1e572b71` (source commit `9b7acc5eb7f7` on the local branch `work/antalya-26.8/cas-stabilization-small-2` never reached `antalya-26.8`). Set Done when that pull request merges.

2026-12-19: the history of pull request 3167 was rebuilt into 41 commits (head `0154d3bbd588`); the commit hash above no longer exists on the branch. The change itself is unchanged: find it in the pull request by its subject.

2026-12-22: pull request https://github.com/Altinity/ClickHouse/pull/3167 merged into `antalya-26.8` as `6501593e0a74` (2026-12-22 06:24 UTC). Done.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: Parts/PartPathParser.h:25 still hardcodes kDetachedDirName = "detached"; no DETACHED_DIR_NAME/MOVING_DIR_NAME use or static_assert under ContentAddressed/. Changes: none. Pointers stale: PartPathParser.h:41 kMovingDirName now near :34-40.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged: Both pairs currently match, but builds have no equality guard.
Size: XS (unchanged). Estimate: 35–55 min + gates.
Assessment: size XS, estimate 35–55 min (bucket 1h), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Add two compile-time equality checks on the MergeTree side, keeping the parser and ref names intact.
Finding: Both names match today. The parser fixtures never compare them with MergeTree; add a production static assertion.
Remaining work: Add the lightweight parser include directly to `src/Storages/MergeTree/MergeTreeData.cpp`, which already includes `MergeTreeData.h` at :9 and uses both directory constants for cleanup. Put namespace-scope `static_assert` comparisons there using `std::string_view` value equality. This compiles in a normal MergeTree build, keeps the disk-side header free of the larger storage header, and avoids a new translation unit or link dependency.
Links: No prerequisite or unblock. CAS-261 covers a separate reserved-name ambiguity in the same parser and may reuse the names. Suitable for one stabilization commit.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-242
---
<!-- COMMENTS:END -->
