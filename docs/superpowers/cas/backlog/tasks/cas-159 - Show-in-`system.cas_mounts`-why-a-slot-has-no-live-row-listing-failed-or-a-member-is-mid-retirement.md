---
id: CAS-159
title: Show mount listing failures in `system.cas_mounts`
status: To Do
assignee: []
created_date: '2026-08-21'
updated_date: '2026-11-30 21:20'
labels:
  - 'user-impact:low'
  - 'area:mounts'
  - 'area:observability'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:solid'
  - groomed-20261121
  - 'groom-20261121:rewrite'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:1d'
  - 'stab-20261201:skipped'
milestone: m-7
dependencies: []
references:
  - src/Storages/System/StorageSystemContentAddressedMounts.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasServerRoot.cpp
priority: low
type: enhancement
ordinal: 205000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** `system.cas_mounts` does not say when it could not list a pool's members. An operator can mistake a failed listing for an empty pool.

**Example.** A throttled LIST produces a snapshot-only row with an empty `state`, the same result as other cases with no emitted rows.

**Goal.** Make a failed listing visible and test the signal.

**Details.**
- `Cas::listMounts` exceptions produce a local snapshot row with default values via `insertDefault` (`src/Storages/System/StorageSystemContentAddressedMounts.cpp:161-177`, `:227-245`; now `:193-203`, `:256-278`). Options include `unknown` or a nullable `mount_list_error` column.
- An older decommission could stop after deleting `mount` and `epoch` but before tombstoning the owner anchor. `listMounts` lists `mount` keys (`CA/Pool/CasServerRoot.cpp:1195-1216`), so that slot had no row. Recovery uses `Pool::openForDecommission` and `EpochMintPolicy::DecommissionRecovery`. Tests in `gtest_cas_decommission.cpp` include `SuccessorReclaimAfterEpochDeleteKeepsOwnerAnchor` and `MidRetirementCrashResumesViaMountLeaseFallback`.
- New decommissions use a `retired` state; the owner-only case no longer arises from them (2026-10-14 note). Decide whether old interrupted retirements still need a `retiring` row.
- Provenance: `BACKLOG/mounts-and-lifecycle.md#owner-only-slot-invisible-in-mounts`, merged with [mounts-list-failure-indistinguishable]; verified 2026-09-26 against `b1c34d03479` (`cas-gc-rebuild`) and `0dbbd797792` (`altinity/antalya-26.6`). Update 2026-11-21: a failed listing has no listing-error marker (`StorageSystemContentAddressedMounts.cpp:186-196`).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A failed mount listing is distinguishable from an empty pool in `system.cas_mounts`, shown by a test with an injected LIST failure
- [ ] #2 An owner-only slot appears with a state that says it is retiring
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
First recorded: 2026-08-21 (71adf002454, by 'mounts-list-failure-indistinguishable')

2026-10-08: 9a is ready locally (branch `lease/antalya-26.6/pr09a-squash`): `lifecycle` computed from the lease clock, `is_local`, `listing_error`, local row without object-store I/O. Opens after https://github.com/Altinity/ClickHouse/pull/2517 merges.

2026-10-14: PR C (CAS-388.3) adds a `retired` state to system.cas_mounts. The 'owner-only slot with no row' cause no longer arises from new decommissions.

2026-12-01, stabilization: not taken as a small fix. Adds a column to system.cas_mounts and its owner question is open; only an integration test with fault injection can show it. Evidence: tmp/stab/batch-01/DOSSIER-B.md.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: rewrite (medium). Evidence: StorageSystemContentAddressedMounts.cpp:186-196 now falls through to a snapshot-only row with lifecycle columns when listMounts throws, but sets no listing-error marker (no listing_error column found); the mid-retirement cause is largely gone per the 2026-10-14 note (retired state). Changes: description: Update paragraph appended. Would settle it: whether the unpushed 9a branch's listing_error column landed; remaining scope is the listing-failure marker (AC1), AC2 likely moot.
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: rewrite -> rewrite (high), unchanged.
Size: S (unchanged). Estimate: 6–8 h + CI.
Assessment: size S, estimate 6–8 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Add a nullable discovery error to the existing per-disk snapshot row and document the legacy owner-only case separately.
Finding: Listing errors are still hidden on all three refs. Current retirement keeps a slot, but legacy owner-only records stay invisible.
Remaining work: Append nullable `listing_error` to the current schema and output columns in `StorageSystemContentAddressedMounts`. Capture the discovery exception at the existing catch, preserve current error logging and local lifecycle and renewal data, and emit a bounded operator-safe diagnostic on the existing synthesized disk row. Successful rows, successful empty discovery, and typed no-store admission should have NULL.
Links: CAS-388.3 supplied current retirement display. CAS-291 lists this as an input to the schema review. CAS-1.2 shares the view but owns explicit local GC health state, which should not be inferred from discovery failure.
Owner questions: 1. Is legacy owner-only visibility still required in SQL, or should the compatibility guide and targeted operator diagnostics remain the supported path for that case?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-159
---
<!-- COMMENTS:END -->
