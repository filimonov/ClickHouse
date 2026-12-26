---
id: CAS-526
title: Report zstd allocation failures as memory errors
status: Done
assignee: []
created_date: '2026-11-23 20:18'
updated_date: '2026-12-26 13:28'
labels:
  - 'user-impact:low'
  - cas
  - gc
  - 'area:gc'
  - 'impact:diagnostics'
dependencies: []
priority: low
ordinal: 631000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Garbage collection (GC) can misreport a memory allocation failure as a corrupt reference log.

**Example.** A `ZSTD_error_memory_allocation` becomes `CORRUPTED_DATA` and a `BodyUndecodable` hold.

**Goal.** Propagate allocation failures as `CANNOT_ALLOCATE_MEMORY`.

**Details.**
- The predicate is now `isMalformedStoredRecordError`; PR 2941 changed the catches but not the zstd error mapping.
- Evidence and scope: openObject (Formats/CasTextFormat.cpp) maps a failed one-shot ZSTD_decompress to CORRUPTED_DATA, including ZSTD_error_memory_allocation (zstd mallocs its context; the memory tracker does not see it).

The GC walk then records a BodyUndecodable hold on a valid log; the hold clears itself when a later round folds through it. Fix: throw CANNOT_ALLOCATE_MEMORY for that zstd code and let the GC predicate that separates resource errors from record errors (the former `isNotAboutTheRecord` predicate in `Gc/CasGc.cpp` (now `isMalformedStoredRecordError`)) propagate it.

Found by the review of commit e2cd63ea0e8 (tmp/intents/frontier/final/REVIEW-walk-catch.md).

Pre-existing; needs a real allocator failure.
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
2026-12-23: code is on the local branch `fix/antalya-26.8/cas-backlog-tails` (15a719085bf6). A failed zstd allocation gives `CANNOT_ALLOCATE_MEMORY`. No test covers it. The `CAS*` unit gate is green on 88cdde0aa2f3, release and ASan. Set Done after the merge.

2026-12-26: the code is in `antalya-26.8` since 2026-12-24: PR 3188 (https://github.com/Altinity/ClickHouse/pull/3188), merge commit `a92b39a03c1f`.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: Claude
created: 2026-11-24 20:18
---
Partly delivered in PR 2941, merged into antalya-26.8 on 2026-11-24 as 5d403850d26 (commit 2b94ac8a4aa 'Fail GC record and manifest decodes on errors other than bad bytes'). Planning, the walk, `resolveRefCursorSuccessor` and the orphan sweep hold or retain only on `isMalformedStoredRecordError`; any other error fails the operation. Remains: `openObject` in `Formats/CasTextFormat.cpp` still maps a zstd allocation failure to `CORRUPTED_DATA`, so this case still reads as a bad body.
---
<!-- COMMENTS:END -->
