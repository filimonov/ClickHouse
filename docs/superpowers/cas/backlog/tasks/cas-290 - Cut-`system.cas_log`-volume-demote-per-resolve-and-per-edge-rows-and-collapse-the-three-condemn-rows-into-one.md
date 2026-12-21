---
id: CAS-290
title: Reduce the volume of CAS audit logs
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-12-21 18:34'
labels:
  - 'user-impact:high'
  - 'area:observability'
  - 'complexity:medium'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:otel-demo-audit'
  - 'origin:canary'
  - 'impact:cost'
  - 'impact:operability'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'estimate:1w'
milestone: m-7
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Primitives/CasEvent.h
  - src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Gc/CasGc.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasRefLedger.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Parts/PartFolderAccess.cpp
documentation:
  - docs/superpowers/reports/2026-09-25-otel-demo-cas-s3-budget-audit.md#f22
  - docs/en/antalya/cas/operations/monitoring.md
priority: low
type: enhancement
ordinal: 364000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** CAS audit logs can generate substantial storage and merge traffic.

**Example.** The canary produced about 8 million `system.cas_log` rows per day.

**Goal.** Reduce routine audit rows while retaining useful diagnostic evidence.

**Details.**
- Canary, audit F22: ~8M rows per day; `system.cas_log` is the stand's second-largest part producer (10.9k parts, 350 MB of new parts and 2.7-3.4 GB of merge writes per day), ~10% of all uploaded blob bytes, on the CAS disk it audits.
  Composition per day: `ref_resolve` 1.34M (83% background, part removal resolving once per unlinked file, an in-memory lookup), `root_add` + `root_remove` 1.44M (one row per edge), three condemn rows (`indegree_zero`, `gc_retire_observe`, `blob_retire`) 3 x 340k.
  Emission sites: `RefResolve` at `CA/Pool/CasRefLedger.cpp:339` and `CA/Parts/PartFolderAccess.cpp:225`; `RootAdd`/`RootRemove` at `CA/Gc/CasGc.cpp:1333`; `GcRetireObserve` at `:1855`, `BlobRetire` at `:1871`. 28 event types in `CA/Primitives/CasEvent.h:17`. decision-6 is untouched: the stand's logs stay on the CAS disk; this task cuts rows, not placement.
  Neighbours: CAS-51 (no sink when the log is off), CAS-229 (cost without a CAS disk), CAS-7, CAS-8.
- Provenance: umbrella-roadmap.md section 3 bullet '`cas_log` volume'; filed 2026-09-26 (user decision).
  Verified 2026-09-26 against c16a2589f56 (cas-gc-rebuild) and 8d62c314ec1 (altinity/antalya-26.6).
- Current code suppresses repeated cached resolves (`PartFolderAccess.cpp:166-181`).
  Rebaseline the row mix.
  The 2026-11-22 study estimated about 43% direct savings from the proposed cuts.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `ref_resolve` and per-edge `root_add`/`root_remove` rows are off by default (counter or opt-in level), and a condemn writes one row
- [ ] #2 On a soak, `cas_log` rows per part written fall by at least half, measured before and after
- [ ] #3 `docs/en/antalya/cas` lists which event types are logged by default and says that `cas_log` on a CAS default disk feeds the pool it audits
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

Identifier trace: the earliest docs mention of `ref_resolve` is 2026-06-18 (b3564a10c11); the finding itself has no record before this migration, so the creation date stays 2026-09-26.

2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): partly done. Evidence: AC1 met by the typed redesign, commits `c5c154e06fd0`, `b9232954feca` (PR 3122): `docs/en/operations/system-tables/cas_log.md:100-140` has no `RefResolve`, `RootAdd`, `RootRemove`; one `BlobCondemn` row replaces the three condemn rows (`BlobDeleteSchedule` is a later, separate event). Left: AC2: rows per part before and after on a soak. AC3: `docs/en/antalya/cas` does not say which events are logged by default, nor that `cas_log` on the CAS default disk feeds the pool it audits (grep: no hit). Priority high -> low: what is left is a measurement, a stand run, a test or diagnostics.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:24
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: cas-pr1: RefResolve still emitted at Parts/PartFolderAccess.cpp:230 and Pool/CasRefLedger.cpp:414, RootAdd/RootRemove at Gc/CasGc.cpp:1711, GcRetireObserve at :2263; no opt-in level or counter substitute found at those sites. Changes: impact:cost; impact:operability. Pointers stale: CasRefLedger.cpp:339, PartFolderAccess.cpp:225, CasGc.cpp:1333/:1855/:1871 moved to :414, :230, :1711, :2263. Would settle it: Not checked whether the blob-intent rework changed the three condemn rows (indegree_zero, gc_retire_observe, blob_retire) that the task wants collapsed..
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: M (unchanged). Estimate: 2.5–3.25 d + soak.
Assessment: size M, estimate 2.5–3.25 d (bucket 1w), complexity medium, risk low, certainty high.
Recommendation: schedule: Reduce default audit traffic after rebaselining the workload and agreeing which evidence the default log must preserve.
Finding: All three condemn rows survive the intent switch. The historical mix predicts about 43% direct savings, below the 50% gate.
Remaining work: Prefer one opt-in verbose audit switch, wired at pool configuration, with an event-type check before building the hot rows. Gate both resolve paths and only the event builder in the edge loop. Preserve resolve lock discipline, error/anomaly events, the dedicated short-body audit, and the distinct supersede, intent and delete rows.
Links: No blocking dependency. CAS-51 owns absent-log sink cost, CAS-229 owns no-CAS-disk cost, CAS-7 tests manifest-delete parity, CAS-8 owns emitter attribution. Coordinate Drilldown text with CAS-289.1.
Owner questions: 1. If the scoped cut misses 50% on the current build, keep the scope and use the measured reduction, or extend to another high-volume family after reviewing consumers?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-290
---
<!-- COMMENTS:END -->
