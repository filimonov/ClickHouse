---
id: CAS-237
title: Share GC listing code without changing budget boundaries
status: Done
assignee: []
created_date: '2026-07-13'
updated_date: '2026-12-23 00:10'
labels:
  - 'user-impact:none'
  - 'area:gc'
  - 'complexity:small'
  - 'confidence:solid'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:1d'
milestone: m-4
dependencies: []
references:
  - src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Gc/CasGc.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Backend/CasRequests.h
priority: low
type: chore
ordinal: 302000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** GC has a separate listing loop for wholesale prefix deletion.

**Why.** `deletePrefixWholesale` pages with `op.list` and stops when its object budget is exhausted.

**Goal.** Share page-aware listing code only if it preserves the exact budget and cursor behavior.

**Details.**
- Current review: Gc/CasGc.cpp:5067-5101 already counts pages and needs the last-page boundary; a key-only callback cannot preserve it.
- Correction: The existing loop already counts pages. A key-only callback cannot preserve the final page boundary; use page-aware reuse or leave the loop in place.
- Historical account and provenance (the earlier line numbers and claims reflect the recorded review):
  - `deletePrefixWholesale` (`CA/Gc/CasGc.cpp:3725-3750`) hand-rolls `op.list(prefix, cursor, kListPageLimit, ...)` pagination.
  - `forEachListedKey` (`CA/Backend/CasRequests.h:278`) now takes a `ListedKeyFn` returning `bool` (`:133`), the stop-on-true hook this loop needed to stop at its object budget.
  - It is the last hand-rolled listing loop in GC; the page hook (`CasGc.cpp:84`) then counts its pages like every other listing.
  - Called for the generation hand-off reclaim (`:1080`), whose budget CAS-29.11 may change.
  - Provenance: BACKLOG/docs-and-cleanup.md#minor [C2-followups] (narrowed: the hook exists, `CasRefIntake.cpp` is gone); verified 2026-09-26 against 6eb16e1cc56 and 8d62c314ec1.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 If listing is shared, preserve exact budget and page cursor boundaries using a page-aware API.
- [ ] #2 The existing wholesale-reclaim gtests pass unchanged and the page counter covers this listing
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
- First recorded: 2026-07-13 (45a6c8ee2b6, by 'C2-followups')

2026-12-23, checked at 65159a3eefb0. The loop stays separate because it needs the last-page boundary for the budget and the prune cursor. Its pages are counted in `cas_requests_total` with object `gc_state` and request `list`, together with other listings under `gc/`.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:19
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 Gc/CasGc.cpp:203 deletePrefixWholesale (defined at :193) still calls op.list(prefix, cursor, kListPageLimit, ...) in its own loop; no forEachListedKey in it. Changes: none. Pointers stale: CasGc.cpp:3725-3750 (now ~:193-240), :1080 caller (now ~:1445), :84 page hook not rechecked.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: pages are already counted and the key-only callback cannot preserve exact-budget cursor behavior.
Size: S (unchanged). Estimate: 5–8 h + gates.
Assessment: size S, estimate 5–8 h (bucket 1d), complexity medium, risk low -> medium, certainty high.
Recommendation: rewrite the task: Specify page-aware reuse and preserve the exact request and cursor boundaries, or leave the current loop in place.
Finding: Wholesale already counts pages. The key callback hides the final-page boundary needed to preserve the prune cursor.
Remaining work: If consolidating, put the existing paging loop in a page-aware `CasOperation` walk in `Backend/CasRequests.{h,cpp}`, retain the current key-only API on top of it, and let wholesale reclaim finish or stop from the delivered page's entry count and continuation.
Links: No dependency on CAS-29.11. Its accepted budget revision kept wholesale and hand-off controls and its remainder concerns outcome accounting. This is suitable for an isolated cleanup commit after the boundary regression exists.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-237
---
<!-- COMMENTS:END -->
