---
id: CAS-68
title: "List wedged reference lanes in a system table"
status: To Do
assignee: []
created_date: '2026-08-03'
updated_date: '2026-11-22 00:58'
labels:
  - 'user-impact:low'
  - 'area:observability'
  - 'area:ref-ledger'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:review'
  - 'impact:operability'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'estimate:2-3d'
milestone: m-7
dependencies: []
references:
  - src/Storages/System/StorageSystemContentAddressedMounts.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasRefLedger.cpp
  - docs/en/antalya/cas/operations/debugging.md
priority: medium
type: enhancement
ordinal: 82000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** The mount view counts stuck reference lanes but does not identify them.

**Example.** A rising `wedged_namespace_count` requires a log search to find the namespace.

**Goal.** Expose each wedged namespace and its diagnostic details in SQL.

**Details.**

Historical evidence and implementation context:

`content_addressed_mounts.wedged_namespace_count` is only an aggregate (`src/Storages/System/StorageSystemContentAddressedMounts.cpp:55`, from `wedgedRefLaneCount`, `Pool/CasRefLedger.cpp:1958-1975`), although the ledger's own map is keyed by namespace and the writer's error at wedge time already names namespace and txn id (`Pool/CasRefLedger.cpp:2358-2362,2371-2375`, `CASRefAppendWedged`). An operator who sees the count rise cannot list which namespaces are wedged without grepping logs. Add a per-namespace row (namespace, wedge reason, txn id, since) to a system table, either a new `system.cas_wedged_namespaces` or as a detail of the future per-part/ref views (DRAFT-1).

Provenance: BACKLOG/operability-and-introspection.md #cas-inspect (queryable list of wedged namespaces), split out of DRAFT-1 per review.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A SQL query lists every currently wedged namespace with reason, txn id and wedge time
- [ ] #2 The count in `content_addressed_mounts.wedged_namespace_count` equals the number of rows
- [ ] #3 Documented in the operations debugging guide next to the `cas-fsck --detail` recipe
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
First recorded: 2026-08-03 (09151538323, by 'cas-inspect')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 StorageSystemContentAddressedMounts.cpp:55 and :228 expose only wedged_namespace_count; grep for cas_wedged / per-namespace wedge listing in src finds none; Pool::wedgedRefLaneCount (CasPool.cpp:2385) returns a size_t. Changes: impact:operability. Pointers stale: CasRefLedger.cpp:1958-1975 and :2358-2375 moved (count now reached via Pool::wedgedRefLaneCount at CasPool.cpp:2385); the table is now documented as system.cas_mounts.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 2–3 working days.
Assessment: size S -> M, estimate 2–3 working days (bucket 2-3d), complexity medium, risk low, certainty high.
Recommendation: schedule: Add a local, I/O-free wedge inventory and derive the existing mount count from the same ledger state.
Finding: Count is scheduler-coupled and may be NULL on a wedged disk. Snapshot typed reason and time at both writer transitions.
Remaining work: Store compact typed reason and millisecond observation time at entry to `Wedged`, under the same state lock, for ordinary appends, tombstones and the fixture seam. Keep the original timestamp across failed resolution and classify without allocating or rendering a provider message before the transition. Preserve existing settlement and durable-install behavior.
Links: DRAFT-1 is optional broader introspection and has no bearing on the local inventory's backend cost. CAS-1.2 shares mount-table policy wiring. CAS-56's checkpoint recovery is a distinct lane state.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-68
---
<!-- COMMENTS:END -->
