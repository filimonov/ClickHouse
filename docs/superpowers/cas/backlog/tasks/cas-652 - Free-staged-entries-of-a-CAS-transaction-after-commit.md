---
id: CAS-652
title: Free staged entries of a CAS transaction after commit
status: To Do
assignee: []
created_date: '2026-12-19 18:28'
updated_date: '2026-12-22 12:13'
labels:
  - 'user-impact:medium'
  - cas
  - memory
  - 'area:write-path'
dependencies: []
priority: medium
ordinal: 755000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** On a CAS disk a table with a projection keeps 15 KB to 569 KB of heap per part created by the running server. A table without a projection keeps none of it.

**Example.** 207 columns, 2000 rows per part: 569 KB per part. 100 columns and 10000 such parts would be about 2.7 GB (extrapolation, not measured).

**Goal.** A finished CAS transaction frees its staged entries and inline bytes after a successful commit.

**Details.**
- Cause: projection part storage keeps a `shared_ptr` to its parent's `ContentAddressedTransaction` for the life of the part object (`src/Storages/MergeTree/DataPartStorageOnDiskFull.cpp`). The committed transaction still holds the parent's staged entry vector with inline file bytes.
- What is held: the parent's inline files (`statistics.packed`, `serialization.json`, `columns_substreams.txt`, skip-index files), about 2.7 KB per column at 2000 rows. `.bin`, `.mrk*` and `primary.idx` are never inline, so data size does not matter.
- Measured on `38bfabf59d6a`: linear in parts (88.5 and 87.2 KB per part at 500 and 2000 parts); freed by `DETACH TABLE` + `ATTACH TABLE` or a restart; heap profile: 28% of live bytes under `convertBlobEntryToInline`.
- Report: `reports/2026-12-19-cas-529-566/RETAINED-TXN-MEMORY-REPORT.md`.
- Proposed fix: after a successful commit the transaction drops its staging. Reads through the retained transaction then miss and go to the disk. Check every in-flight reader first (`tryGetInFlightFileSize`, `hasInFlightDirectory`, `listInFlightDirectory`, `tryGetInFlightStorageObjects`, `tryReadFileInFlight`).
- Alternative, rejected for now: projection storage releases the transaction pointer after the parent commits. It changes shared MergeTree code.
- Same cause as CAS-529 (writes through a committed projection transaction). With the staging dropped, such a write can fail loudly.
- Open: whether the memory is released when a merge removes the part, and what a merged or mutated part retains.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A unit test shows that a committed transaction holds no staged entries and no inline bytes
- [ ] #2 The measurement of the report repeated: a table with a projection retains no more per created part than a table without one
- [ ] #3 Every in-flight reader has a test for a read after commit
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
2026-12-19 follow-up measurement (reports/2026-12-19-cas-529-566/RETAINED-TXN-MEMORY-MERGE-REPORT.md, binary 38bfabf59d6a): the memory is released when a merge or mutation removes the source parts (A-B falls from 85.7 MB for 500 insert parts to 7.0-12.9 MB, 85-92% released). Steady state with background merges, 5000 parts of 57 columns: about 1.4 MB retained, against about 855 MB if it followed parts ever created. So the amount follows live part objects, not parts created since start. Per-part retention of merged and mutated parts is within noise (upper bound about 0.9 MB per part). Unexplained and unrelated to projections: 115-220 MB of jemalloc.allocated after merges, same with and without a projection, kept over DETACH/ATTACH, gone after a restart. Priority stays medium: the cost is bounded by the number of live parts created since start; it matters for wide tables (100+ columns) that hold thousands of unmerged parts.

2026-12-22: linked to the umbrella task CAS-654 (CAS disk transaction interface, hard to break across release lines).
<!-- SECTION:NOTES:END -->
