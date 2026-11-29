---
id: CAS-149
title: "Define how to stop and remove a CAS disk"
status: To Do
assignee: []
created_date: '2026-07-23'
updated_date: '2026-11-22 00:58'
labels:
  - 'user-impact:medium'
  - 'area:mounts'
  - 'complexity:epic'
  - 'touches:upstream-code'
  - 'confidence:solid'
  - 'needs:spec'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:owner-decision'
  - 'deep-20261122:certainty-high'
  - 'difficulty:high'
  - 'risk:high'
  - 'estimate:more'
milestone: m-8
dependencies: []
references:
  - src/Interpreters/Context.cpp
  - src/Disks/DiskSelector.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/ContentAddressedMetadataStorage.cpp
documentation:
  - docs/superpowers/models/CaDiskLifecycle.tla
priority: medium
type: design
ordinal: 191000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Dropping the last table does not stop the CAS disk and its background work.

**Example.** A test removed a pool after dropping its table while GC and lease threads still ran.

**Goal.** Define and implement safe mount, unmount, and last-table cleanup behavior.

**Details.**
- A CAS disk, once created, is cached for the life of the process: `Context::getOrCreateDisk` (`src/Interpreters/Context.cpp:6771-6785`) adds it to the disk map and nothing removes it. `DROP TABLE` leaves the disk, its mount lease renewer and its GC scheduler running, Earlier reports said a leaked GC thread could terminate a debug server; the renewal failure has since changed, as noted below.
- The rev.8 round met the per-node goals only through `SYSTEM CAS FORGET`; the Dormant/UNMOUNT/MOUNT reuse machinery was rolled back (`1dc57a8d820`, spec rev.8 §9).
- Owner goals (2026-07-22): `UNMOUNT` stops all background work of the disk (GC, lease renewal, remount, sweepers) and ideally ejects it from the registry; `MOUNT` can bring up a disk, including an inline `disk(...)`, without creating a table; separate GC stop and start (done: `SYSTEM CAS GC STOP/START`). Ejecting from the registry touches generic `DiskSelector`/`Context` code, so the spec needs an upstream-coupling verdict.
- A disk removed from config has the same shape (`CAS-67`).
- Provenance: BACKLOG/mounts-and-lifecycle.md#disk-lifecycle-rev8-closure (the disk-lifecycle-leak proper); verified 2026-09-26 against b1c34d03479 (cas-gc-rebuild) and 0dbbd797792 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A spec states the `UNMOUNT`, `MOUNT` and last-`DROP TABLE` semantics and is reviewed against the invariants in AGENTS.md §2
- [ ] #2 After `UNMOUNT` of a CAS disk, no thread of that disk remains and its mount lease is released, shown by a test
- [ ] #3 A stateless test can create and fully remove a uniquely-named CAS disk without leaving a running GC or renewer in the server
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
First recorded: 2026-07-23 (87aeefac9bd, by 'disk-lifecycle-rev8-closure')

Merged from u19c-soak (Design the CAS disk lifecycle: stop and eject a disk on `UNMOUNT` or last `DROP TABLE`, mount without a table): Observed consequence of the missing lifecycle (CI, PR #2073, `Stateless tests (amd_debug, sequential)`, sha 0d18313ddbc, 2026-07-19):
a stateless test created an inline `disk(...)` CAS disk, dropped its only table and deleted the pool directory; the leaked GC
and mount-lease threads kept running against it and a LOGICAL_ERROR killed the debug server, failing two unrelated tests.
The same shape hits an operator who deletes a pool's storage after dropping its tables without a disk teardown step.
Since then: a vanished mount slot ends the renewal as a terminal `FILE_DOESNT_EXIST` failure, not LOGICAL_ERROR
(`CA/Pool/CasServerRoot.cpp:1516-1525`, also on antalya-26.6); the GC scheduler still logs `CORRUPTED_DATA` "gc/state vanished after
being observed" every tick for such a disk (`CA/Gc/CasGc.cpp:4748`); the CAS no-leftovers tests tear down with `SYSTEM CAS FORGET`
before removing the directory (`tests/queries/0_stateless/04295_cas_mutation_no_leftovers.sh:117-129`).
Provenance: utils/ca-soak/scenarios/BACKLOG.md#PRODUCT BUG (custom CAS disk objects are never torn down on DROP TABLE/DATABASE).
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: src/Parsers/ASTSystemQuery.h:172-178 lists CAS_GC_RUN/REBUILD/DROP_POOL_MEMBER/FSCK/FORGET/GC_STOP/GC_START only: no CAS_MOUNT/CAS_UNMOUNT, so the lifecycle verbs and ejection do not exist. Changes: none. Links: CAS-296.1 implements the verbs on this design; CAS-67 same shape.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: XL (unchanged). Estimate: 11.5–17 working days.
Assessment: size XL, estimate 11.5–17 working days (bucket more), complexity high, risk medium -> high, certainty high.
Recommendation: needs owner decision: Set the ejection and last-table policy before implementing the lifecycle and SQL verbs.
Finding: Disk names and cached policies retain the old instance. Final DROP cleanup needs a pin, and FORGET is terminal.
Remaining work: Specify admission and completion for MOUNT/UNMOUNT, explicit vs implicit holds, and the boundary after final table cleanup. Prefer a fresh CAS runtime on remount. Gate new users and policy lookups while stopping the old generation, and either retain a stable disk handle or retire its registry entry and dependent policies together. See `Context`, `DiskSelector`, `DiskFromAST`, final DROP cleanup and `CA/ContentAddressedMetadataStorage`.
Links: Unblocks CAS-296.1 and the node-local step of CAS-433. Coordinate failure/retry state with CAS-149.1. CAS-67 documents the retained configured lease while ejection is unavailable. Split spec, explicit lifecycle and automatic last-use handling.
Owner questions: 1. Should last completed DROP auto-unmount inline disks with no explicit pin, or require explicit UNMOUNT? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-149
---
<!-- COMMENTS:END -->
