---
id: CAS-108
title: "Require opt-in for SQL-created CAS disks"
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-11-22 10:33'
labels:
  - 'user-impact:medium'
  - 'area:mounts'
  - 'touches:settings'
  - 'confidence:solid'
  - 'origin:review'
  - 'impact:security'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:do-now'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:2-3d'
  - 'ga-20261122:major'
milestone: m-0
dependencies: []
references:
  - src/Disks/DiskObjectStorage/RegisterDiskObjectStorage.cpp
  - src/Disks/DiskObjectStorage/MetadataStorages/MetadataStorageFactory.cpp
documentation:
  - docs/superpowers/specs/2026-08-25-dynamic-cas-disk-gate-design.md
  - docs/superpowers/plans/2026-08-25-dynamic-cas-disk-gate.md
priority: high
type: bug
ordinal: 146000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** SQL can create a CAS disk without a CAS-specific operator opt-in.

**Example.** A user with `CREATE TABLE` can specify `disk(metadata_type='cas', ...)`.

**Goal.** Require explicit opt-in before a dynamic CAS disk can access or register a pool.

**Details.**
- `disk(type=object_storage, metadata_type=cas, ...)` in `CREATE TABLE` builds a CAS disk through `DiskFromAST` with no gate: any user with `CREATE TABLE` joins a process-wide shared pool, may use server credentials, gets a pool-wide view of other namespaces and starts background work, all without a `SYSTEM CAS` grant or an operator-declared `storage_configuration`.
- The earlier review said the disk creator ignored `custom_disk` (`src/Disks/DiskObjectStorage/RegisterDiskObjectStorage.cpp:31-37`, then unnamed `bool, bool`). It now uses the flag for remote host filtering. The `"cas"` factory (`MetadataStorageFactory.cpp:219`) still has no CAS-specific opt-in. Template one file over: the `use_fake_transaction` rejection (`RegisterDiskObjectStorage.cpp:97-100`). Design and TDD plan are written: server setting `cas_allow_unsafe_dynamic_disks` (default `false`), checked before any disk-construction side effect; server-configured disks are unaffected. Open on both branches.
- Originally fable umbrella-review B1 (P1).
- Provenance: BACKLOG/operability-and-introspection.md#dynamic-cas-disk-no-gate and #cas-custom-disk-privilege-bypass (final-checks-todo.md 9.B3); verified 2026-09-26 against dd0ed2f263a (cas-gc-rebuild) and 0dbbd797792 (altinity/antalya-26.6).
- Related: docs-and-cleanup.md#pool-trust-boundary-undocumented (docs only).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `CREATE TABLE ... SETTINGS disk = disk(metadata_type='cas', ...)` fails with a clear error when `cas_allow_unsafe_dynamic_disks` is false, before any S3 request or pool registration
- [ ] #2 With the setting true the dynamic disk works as today, and a disk from `storage_configuration` is unaffected either way
- [ ] #3 The design doc records whether a dedicated grant is also required, and the choice is implemented or explicitly rejected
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
First recorded: 2026-09-26 (eff9336f676, by 'cas-custom-disk-privilege-bypass')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:19
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: grep finds no cas_allow_unsafe_dynamic_disks anywhere in src or docs/en; RegisterDiskObjectStorage.cpp:31-36 uses custom_disk only for the remote-host-filter check, no CAS gate. Changes: impact:security. Pointers stale: RegisterDiskObjectStorage.cpp:31-37 now names custom_disk (used for RemoteHostFilterCheck); factory line 219 not rechecked.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 10–14 h.
Assessment: size S -> M, estimate 10–14 h (bucket 2-3d), complexity medium, risk low -> medium, certainty high.
Recommendation: do now: Put the default-off server gate at the shared disk creator and verify upgrades of existing inline disks before rollout.
Finding: Shared creator has no CAS opt-in. S3 credential hardening is separate. Persisted inline disks need restart coverage.
Remaining work: Add restart-bound `cas_allow_unsafe_dynamic_disks` in `src/Core/ServerSettings.cpp` and reject resolved explicit CAS when `custom_disk` is set at the start of the shared object-storage creator. Test the default refusal before construction, no scratch or pool creation, no new disk registration, and no S3 traffic on an otherwise valid S3 fixture.
Links: No hard dependency or named downstream blocker. CAS-110 owns the static experimental policy, CAS-245 the pool credential trust docs, and CAS-392 supplies restart/single-flight fixtures.
Owner questions: 1. Is the restart-bound server setting sufficient, as the plan assumes, or should opt-in also require a dedicated grant for interactive creation with an explicit policy for metadata loading?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-108
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: MAJOR for moving CAS from Experimental to GA (item М8, gate G7: documented limits and refused unsupported setups).
What a user meets: A user with the `CREATE TABLE` privilege can create a CAS disk through `disk(...)`; it mounts the pool and starts GC. There is no operator opt-in.
Trigger and evidence: Reasoned from the code; no observation cited.
Workaround today: None recorded.
This task's part: Refuses SQL-defined `metadata_type=cas` disks unless the operator opts in; medium, 2-3 d.
Needs: Just the work: medium, 2-3 d.
---
<!-- COMMENTS:END -->
