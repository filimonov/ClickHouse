---
id: CAS-70.2
title: Count reference catalog conflict pauses
status: Done
assignee: []
created_date: '2026-09-26'
updated_date: '2026-12-19 00:14'
labels:
  - 'user-impact:none'
  - 'area:observability'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:review'
  - 'impact:operability'
  - quick-win
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'complexity:small'
  - 'difficulty:low'
  - 'estimate:half-day'
milestone: m-7
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasRefCatalog.cpp
  - src/Common/ProfileEvents.cpp
parent_task_id: CAS-70
priority: medium
type: enhancement
ordinal: 86000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Count pauses in the reference catalog update loop.

**Why.** The existing request counter does not measure this loop.

**Goal.** Measure clean conflicts and settled faults separately.

**Details.**
- Correction: The catalog loop now uses `sleepFor` and `pauseAfterUnresolvedWrite`, not the old direct `op.pause` call. It reads before retrying and caps decisions at 100.

Historical evidence and implementation context:

`casUpdateImpl` pauses on a lost race with `op.pause(...)` directly (`R/Pool/CasRefCatalog.cpp:190-191`); `CasOperation::pause` (`R/Backend/CasRequests.h:255`) counts nothing.
`CASRequestConflictPause` is incremented only by `recordConflictPause` inside the engine's `readModifyWrite` (`CasRequests.cpp:65-68`), so the pacing of the hottest key in the pool is invisible.
The acceptance measurement needs this counter.

Provenance: BACKLOG/performance.md#hot-key-lane-phase-a-followups (deferred item 1). Verified 2026-09-26 against 59494ebf366 and 0dbbd797792.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A counter increments once per pause in the catalog update loop, split by clean conflict versus settled fault
- [ ] #2 A gtest with a forced catalog conflict asserts the counter delta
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
First recorded: 2026-09-26 (filed during the Backlog.md migration; no earlier trace in docs/superpowers history)

Identifier trace: the earliest docs mention of `CasRefCatalog` is 2026-07-30 (94bd8deaadd); the finding itself has no record before this migration, so the creation date stays 2026-09-26.

2026-12-01: done in the stabilization branch work/antalya-26.8/cas-stabilization-small-clean, commit df5843018039 ("Count the reference catalog loop's conflict and fault pauses"); not pushed yet. Spec and reviews: tmp/stab/batch-01/.

The base has the `CASRefCatalogConflictPause` event (PR 3122); the fault-pause counter was dropped in the 211-to-90 event cut, not delivered. Source commit `80cdc1df461a` on the local branch `work/antalya-26.8/cas-stabilization-small-2` was not taken into https://github.com/Altinity/ClickHouse/pull/3167.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 Pool/CasRefCatalog.cpp:205 still calls op.pause directly with no counter; CASRequestConflictPause is incremented only via detail::recordConflictPause in Backend/CasRequests.cpp:69-71,947. Changes: impact:operability; label quick-win. Pointers stale: CasRefCatalog.cpp:190-191 is now :205; CasRequests.cpp:65-68 is now :69-71.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: XS -> S (label updated). Estimate: 2–3 h.
Assessment: size XS -> S, estimate 2–3 h (bucket half-day), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Add two catalog-specific counters and feed their deltas into the phase A acceptance measurement.
Finding: Existing test forces both pause reasons. Add split counters without folding unresolved redecision or raw GC erase into them.
Remaining work: Register one clean and one settled-fault catalog event and increment the chosen event immediately before the actual pause at `casUpdateImpl` :205, including a zero-ms jitter draw. Keep the existing generic event and both retry schedules intact. Update the metrics reference and phase A measurement query.
Links: Child of CAS-70. Feeds CAS-70.3. Coordinate future catalog erase attribution with CAS-71.4 / CAS-321.3 and event inventory with CAS-2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-70.2
---
<!-- COMMENTS:END -->
