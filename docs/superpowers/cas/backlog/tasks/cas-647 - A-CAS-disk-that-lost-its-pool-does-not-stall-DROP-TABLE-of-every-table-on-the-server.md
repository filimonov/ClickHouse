---
id: CAS-647
title: >-
  A CAS disk that lost its pool does not stall DROP TABLE of every table on the
  server
status: To Do
assignee: []
created_date: '2026-12-18 20:15'
labels:
  - 'area:mounts'
  - 'impact:availability'
  - 'complexity:small'
  - 'risk:medium'
  - 'confidence:plausible'
  - 'needs:repro'
  - 'origin:soak'
dependencies: []
references:
  - src/Interpreters/DatabaseCatalog.cpp
priority: medium
type: bug
ordinal: 750000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
A CAS disk whose pool identity is lost makes `DROP TABLE` fail for every table on the server, on any disk, and retry forever. Seen once on 2026-12-04: stateless test `05821` removed its pool directory without `SYSTEM CAS FORGET` and the run hung 20 minutes; the test was fixed, the server was not. Not reproduced on the current base.

Mechanism, read from code at `antalya-26.8` `8d82ccf86e4c`:
- `DatabaseCatalog::dropTableFinally` calls `existsDirectory` for the table's `store/` path on every disk that is not read-only (`src/Interpreters/DatabaseCatalog.cpp:1745-1757`). For a table that is not `MergeTree` every disk qualifies. For a `MergeTree` table on another policy the CAS disk qualifies under the default `search_orphaned_parts_disks = any`.
- When both pool sentinels are authoritatively absent the pool becomes `IdentityLost` (`Pool/CasPool.cpp:121`, `:173-180`). `ContentAddressedMetadataStorage::checkOpAdmitted` then throws for every operation class, `Probe` included (`ContentAddressedMetadataStorage.cpp:1408-1459`). Only `VanishedReplaced` and `VanishedForgotten` answer a `Probe` as absent.
- `DatabaseCatalog::dropTablesParallel` logs "Cannot drop table ... Will retry later." and requeues the table after `database_catalog_drop_error_cooldown_sec` (5 s) (`DatabaseCatalog.cpp:1672-1680`). The table never leaves the queue; `DROP TABLE ... SYNC` waits in `waitTableFinallyDropped` until cancelled.
- `TransientNotLive` (lease blip, store outage) throws too, so drops also wait for the length of an outage. That one recovers by itself.

Reproducer: a CAS disk on local object storage; remove its pool directory; wait until `system.cas_disks` shows `IdentityLost`; then `CREATE TABLE t (x UInt8) ENGINE = Memory` on the default disk and `DROP TABLE t SYNC`. Expected today: the drop hangs, `system.dropped_tables` keeps the row, the log repeats "Cannot drop table". `SYSTEM CAS FORGET` should end it.

Owner rule of 2026-12-16: a defect that can hit a user is fixed, not parked. If the reproducer holds and the fix is small, fix it at once and close this task.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Needs a reproducer first: the steps in the description run on the current `antalya-26.8` head and the stall is shown, or a written reason why it no longer happens
- [ ] #2 If reproduced: `DROP TABLE` of a table that has no data on the CAS disk finishes, and a table on the CAS disk fails with an error that names the lost pool and `SYSTEM CAS FORGET`
- [ ] #3 A stateless or integration test covers the reproducer
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
