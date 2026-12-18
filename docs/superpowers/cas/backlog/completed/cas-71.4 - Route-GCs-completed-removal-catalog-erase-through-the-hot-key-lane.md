---
id: CAS-71.4
title: "Send GC catalog removals through the shared write lane"
status: Done
assignee: []
created_date: '2026-09-26'
updated_date: '2026-11-27 00:29'
labels:
  - 'user-impact:high'
  - 'area:gc'
  - 'complexity:medium'
  - 'risk:high'
  - 'touches:protocol'
  - 'confidence:plausible'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:duplicate'
  - 'deep-20261122:merge'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'estimate:1w'
dependencies:
  - CAS-71.1
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasRefCatalog.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Gc/CatalogLifecycleReconciler.cpp
documentation:
  - docs/superpowers/specs/2026-09-04-cas-hot-key-write-lane-design.md
parent_task_id: CAS-71
priority: medium
type: feature
ordinal: 95000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Concurrent table changes can prevent garbage collection from finishing.

**Example.** In run `ddl16`, 12 of 13 GC rounds aborted during steady `CREATE` and `DROP`.

**Goal.** Serialize the catalog removal with other local catalog writes.

**Details.**
- `CasRefCatalog::deleteCompletedRemovingAtSnapshot` writes with `op.replace(layout.refCatalogKey(), ...)` (`R/Pool/CasRefCatalog.cpp:516`), racing the lane and costing it one stale cache entry per erase.
Target: the body from "refresh authority" through the `replace` becomes one `submit` whose `decide` refreshes authority, checks `op.admitted()`, `throwIfAmbiguous` and the exact row.
  The resolution read after `Committed` stays authoritative.
Earlier prerequisite, now obsolete with CAS-71.1: the `gc/state` refresh reads through the erase's own operation so the clamp reaches it. Each request now binds its own window and the loop has at most 100 decisions. Other requirements: the `decide` keeps the absent-catalog refusal; `CompletedRemovingDeleteResult` still needs the catalog cut for `FencedOut`/`EntryChanged`.
  The operation carries a `Liveness` closure, so it never combines.
The authority gap across the engine's internal reissue (a TTL on the GC lease) stays a separate item.

- Provenance: BACKLOG/performance.md#hot-key-lane-phase-b item 4. Verified 2026-09-26 against 59494ebf366 and 0dbbd797792. CAS-321.3 covers this lane migration and batching; keep both open until their owner merges the scope.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The erase goes through `submit`; `FencedOut` and `EntryChanged` results still carry the catalog cut
- [ ] #2 A gtest interleaving a lane write and a GC erase shows no stale cache entry after the erase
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
2026-11-30: closed as a duplicate of CAS-321.3; all details moved there.

First recorded: 2026-09-26 (b1c34d03479, by 'hot-key-lane-phase-b item 4')

2026-11-11 defaults review: the catalog erase outside the lane stops GC completely under steady CREATE/DROP (12 of 13 rounds aborted in run `ddl16`); see the new bug task filed today for the numbers.

2026-11-27: PR https://github.com/Altinity/ClickHouse/pull/2970: the prerequisite "the clamp reaches the `gc/state` refresh" is gone with CAS-71.1, closed as obsolete. Every request of the erase binds its own window; the loop in `CasRefCatalog::deleteCompletedRemovingAtSnapshot` ends after `kCasMaxDecisions` (100) conflict decisions, not necessarily 100 erases. The rest of this task (lane conversion, `FencedOut`/`EntryChanged` carry the cut) is unchanged; see the CAS-321.3 note of today.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:24
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: Pool/CasRefCatalog.cpp:532 deleteCompletedRemovingAtSnapshot (defined :459) still writes via op.replace(layout.refCatalogKey(), ...); the hot-key lane submit is used only at :192. Changes: none. Links: depends on CAS-71.1 (already stated); the 2026-11-11 note refers to a new bug task for GC aborts under CREATE/DROP. Pointers stale: CasRefCatalog.cpp:516 moved to :532.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> duplicate (high), CHANGED: CAS-321.3 owns the same lane conversion plus batching, and can carry both acceptance criteria.
Size: M (unchanged). Estimate: 3–4 days shared.
Assessment: size M, estimate 3–4 days (bucket 1w), complexity medium, risk high, certainty high.
Recommendation: merge into CAS-321.3: Carry over the result-cut, authority-window and cache-interleaving requirements into the critical drain fix. (merge target: CAS-321.3; no status or dependency changed, the merge is for the owner)
Finding: The raw erase remains. Fold its lane conversion into batching, with the same frozen deadline on a probe that can run.
Remaining work: Implement the CAS-321.3 batch as one conditional hold over selected exact Removing rows. Recheck proof, mandatory catalog presence, ambiguity and authority for the base used to encode the candidate. Deliver EntryChanged only on an authoritative cut and preserve the last exact cut and sent-vs-unsent accounting on FencedOut.
Links: CAS-71 parent. CAS-71.1 is deferred; use an explicit shared frozen policy here or land a clamp that reaches the probe. Same fix as CAS-321.3, part of CAS-463. CAS-463.1 is independent model work. CAS-71.3 would also pace this erase on GCS.
Owner questions: 1. Keep CAS-71.1 deferred and pass the erase deadline explicitly, or reopen the generic clamp as a prerequisite?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-71.4
---
<!-- COMMENTS:END -->
