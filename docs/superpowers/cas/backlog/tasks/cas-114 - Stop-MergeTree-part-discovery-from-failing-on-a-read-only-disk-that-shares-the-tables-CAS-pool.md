---
id: CAS-114
title: "Allow restart with a read-only view of the same CAS pool"
status: To Do
assignee: []
created_date: '2026-07-13'
updated_date: '2026-11-22 00:58'
labels:
  - 'user-impact:medium'
  - 'area:mounts'
  - 'touches:upstream-code'
  - 'confidence:solid'
  - 'origin:soak'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:2-3d'
milestone: m-7
dependencies: []
references:
  - src/Storages/MergeTree/MergeTreeData.cpp
  - utils/ca-soak/configs/fsck_only_ca.xml
  - utils/ca-soak/soak/run.py
priority: medium
type: bug
ordinal: 152000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A read-only inspection disk on the same CAS pool can prevent a server restart.

**Example.** Part discovery finds the same parts on the extra disk and reports `UNKNOWN_DISK`.

**Goal.** Allow a proven read-only alias without hiding genuinely orphaned parts.

**Details.**
- An operator who adds a `<readonly>` CAS disk on the same pool (for fsck or inspection) cannot restart: `loadDataParts`'s orphaned-parts scan finds every part again on that undefined disk and throws `UNKNOWN_DISK` (`src/Storages/MergeTree/MergeTreeData.cpp:2459-2490`). Eligibility ignores read-only and same-pool (`isDiskEligibleForOrphanedPartsSearch`, `:2405-2412`); default `search_orphaned_parts_disks = any` (`MergeTreeSettings.cpp:2248`). Workarounds today: per-table `search_orphaned_parts_disks='local'` (`utils/ca-soak/soak/run.py:114-135`) and a standalone `clickhouse-disks -C` fsck config.
- Fix options: skip read-only disks of the same pool in the scan, or a `hidden` disk flag.
- The shared `MergeTreeData.cpp` change needs an upstream-coupling review.
- Provenance: BACKLOG/operability-and-introspection.md#f1-prod-ca-ro-shadow-disk ([F1-prod], harness B143); verified 2026-09-26 against dd0ed2f263a and 0dbbd797792.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A server with a read-only same-pool CAS disk in `config.d` restarts with CAS tables loaded and no `UNKNOWN_DISK`
- [ ] #2 An integration test covers it without `search_orphaned_parts_disks` overrides
- [ ] #3 The fsck-only config workaround is described in the operations docs or removed as unnecessary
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
First recorded: 2026-07-13 (45a6c8ee2b6, by 'F1-prod')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:19
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: MergeTreeData.cpp:2867-2870 isDiskEligibleForOrphanedPartsSearch checks only isBroken/isCustomDisk/mode, not read-only or same pool. Changes: none. Pointers stale: MergeTreeData.cpp:2405-2412 is now :2867-2874.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 1.5–2 days + CI.
Assessment: size S -> M, estimate 1.5–2 days (bucket 2-3d), complexity medium, risk low -> medium, certainty high.
Recommendation: schedule: Recognize a proven read-only alias of a policy disk's CAS namespace and keep orphan discovery for independent views.
Finding: Orphan scan treats the observer as off-policy. Prove physical pool and server-root identity before excluding it.
Remaining work: Add a narrow alias check in the off-policy branch before `existsDirectory`. Keep CAS comparison in a CAS helper, grounded in the known physical pool location, a nonempty validated pool UUID and `serverRootId`; the UUID is established on open (`ContentAddressedMetadataStorage.cpp:909–913,956–968`, accessor and root in `.h:373,411`). `tryFromDisk` at `.cpp:350–365` is a useful entry point.
Links: No declared dependency or known downstream task. The standalone FSCK workflow is adjacent to CAS-56.2, which covers raw diagnostics when metadata startup itself fails.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-114
---
<!-- COMMENTS:END -->
