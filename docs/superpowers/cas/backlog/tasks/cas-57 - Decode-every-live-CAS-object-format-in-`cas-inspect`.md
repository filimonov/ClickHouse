---
id: CAS-57
title: "Decode all live CAS object formats in cas-inspect"
status: To Do
assignee: []
created_date: '2026-08-21'
updated_date: '2026-11-22 01:00'
labels:
  - 'user-impact:low'
  - 'area:tooling'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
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
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Tools/CasInspect.cpp
  - src/Disks/tests/gtest_cas_inspect.cpp
documentation:
  - docs/en/antalya/cas/operations/debugging.md
priority: low
type: enhancement
ordinal: 71000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** The inspection tool cannot decode several live object formats.

**Example.** An operator inspecting `cas/ref_catalog` receives an unrecognized-key error.

**Goal.** Decode every live format and recognize keys precisely.

**Details.**

- `caInspectToJson` (`CA/Tools/CasInspect.cpp:484-548`) historically decoded 10 of 17 live formats; the current build has 18 live formats and 11 decoder routes. `PoolMeta`, `RefCatalog`, `GcMaintenanceState`, `GcHeartbeat`, `GcOutcomes`, `Owner` and `ServerEpoch` (`CA/Formats/CasFormat.h:26-59`; `Roster` is reserved) fall to the closing `BAD_ARGUMENTS`. `cas/ref_catalog` and `gc/maintenance_state` are exactly what an operator reads when GC or a namespace lifecycle is stuck.
  Also: a `cas/ns/state/<life>/_files/<name>` key is tried only against `parseRefCkptKey` (`:502-506`), so `_files/mount` and `_files/fold_seal` are caught by the suffix branches (`:527-531`) and fail as `CORRUPTED_DATA` instead of "unrecognized key layout".
  The earlier review described every gap as fail-loud. A namespace file whose bytes happen to satisfy a suffix decoder could instead be rendered as the wrong control object.
- Provenance: BACKLOG/operability-and-introspection.md#cas-inspect-format-coverage-and-hold (2031-triage CAS-097); verified 2026-09-26 against 59494ebf366 (cas-gc-rebuild) and 0dbbd797792 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `cas-inspect` renders JSON for one object of each of the 18 live formats, covered by a test per format
- [ ] #2 A `_files/mount` or `_files/fold_seal` key is reported as an unrecognized layout or decoded as a namespace file, never as a mount lease or fold seal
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
First recorded: 2026-08-21 (9e105470c4a, by 'cas-inspect-format-coverage-and-hold')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: Tools/CasInspect.cpp has no reference to PoolMeta, RefCatalog or GcMaintenanceState decoders (grep empty); the dispatcher still ends in BAD_ARGUMENTS (:496, :513). Changes: none. Pointers stale: caInspectToJson line range :484-548 has moved (dispatch now around :491-522).
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 1.5–2.5 days.
Assessment: size S -> M, estimate 1.5–2.5 days (bucket 2-3d), complexity medium, risk low, certainty high.
Recommendation: schedule: Complete typed inspection with an updated 18-format target on intent HEAD and strict key recognition.
Finding: Intent HEAD has 18 registered types and 10 routes. Suffix dispatch can render ordinary namespace files as control records.
Remaining work: Add the four singleton routes and typed JSON renderers. Include catalog lifecycle word, life, creator fence and removal round (`CA/Formats/CasRefCatalogFormat.h:31–90`), all pool constants including token dialect (`CA/Formats/CasPoolMetaFormat.h:28–39`), janitor cursor and heartbeat owner/sequence. Match a validated one-component server root and exact owner, epoch or mount leaf.
Links: No prerequisite. CAS-58 overlaps the fold-seal renderer and test file but can land separately. CAS-60 overlaps the offline tools guide. CAS-321.2 could use catalog JSON for diagnostics but has no dependency on it.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-57
---
<!-- COMMENTS:END -->
