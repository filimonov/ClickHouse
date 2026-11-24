---
id: CAS-526
title: >-
  A zstd allocation failure while GC opens a ref log is reported as a corrupt
  body
status: To Do
assignee: []
created_date: '2026-11-23 20:18'
labels:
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
openObject (Formats/CasTextFormat.cpp) maps a failed one-shot ZSTD_decompress to CORRUPTED_DATA, including ZSTD_error_memory_allocation (zstd mallocs its context; the memory tracker does not see it). The GC walk then records a BodyUndecodable hold on a valid log; the hold clears itself when a later round folds through it. Fix: throw CANNOT_ALLOCATE_MEMORY for that zstd code and let the GC predicate that separates resource errors from record errors (isNotAboutTheRecord, Gc/CasGc.cpp) propagate it. Found by the review of commit e2cd63ea0e8 (tmp/intents/frontier/final/REVIEW-walk-catch.md). Pre-existing; needs a real allocator failure.
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
