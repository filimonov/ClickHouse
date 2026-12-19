---
id: CAS-650
title: >-
  SYSTEM CAS DROP POOL MEMBER drains a member whose id extends the removed id,
  and runs under ON CLUSTER without a refusal
status: To Do
assignee: []
created_date: '2026-12-19 00:01'
labels:
  - 'area:tooling'
  - 'area:mounts'
  - 'impact:data-loss'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:review'
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Tools/CasDecommission.cpp
  - src/Interpreters/InterpreterSystemQuery.cpp
  - src/Parsers/ParserSystemQuery.cpp
  - docs/en/antalya/cas/operations/migration.md
priority: low
type: bug
ordinal: 753000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Two ways to point `SYSTEM CAS DROP POOL MEMBER` at the wrong data are guarded only by documentation. The command deletes data and cannot be undone.

Read from code at `antalya-26.8` `8d82ccf86e4c`:
- Id extension. The drain selects a member's namespaces by the exact id or by `<id>/` as a prefix (`Tools/CasDecommission.cpp:383-388` and `:508`). Removing `a` therefore also drains the tables of a member `a/b`. The sibling case `victim` against `victim2` is already handled by the trailing slash. New ids with `/` are refused at configuration time (`Pool/CasServerRoot.h:88-100`, called from `ContentAddressedSettings.cpp:343` and `Pool/CasPool.cpp:795`), and `Pool::openForDecommission` validates the typed id the same way (`Pool/CasPool.cpp:1141`). So the case needs an id written by an older build. `decommissionPoolMember` does not look for such a member before it drains. `docs/en/antalya/cas/operations/migration.md:600-604` says to check by hand and notes that `system.cas_pool_members` lists only members with a mount slot, so an empty result there proves nothing.
- `ON CLUSTER`. The parser accepts it (`Parsers/ParserSystemQuery.cpp:577`) and the interpreter sends the statement to every host before the `CAS_DROP_POOL_MEMBER` case runs (`Interpreters/InterpreterSystemQuery.cpp:375-379`). Each host runs it against its own disk of that name. `migration.md:605-608` forbids it. No code path refuses it.

Wanted: the command refuses both cases with a message that names the cause. For the first, it lists the namespaces or owners under `<id>/` before it claims the slot and refuses when it finds any. For the second, the parser or the interpreter rejects `ON CLUSTER` for this statement type. The two documented preconditions then become checks.

FSCK `OnMemoryLimit::Propagate`, named in the same review thread, is not an open point: no FSCK read passes it (`OnMemoryLimit::Propagate` appears only at `Parts/PartFolderAccess.cpp:300`), and FSCK rethrows `MEMORY_LIMIT_EXCEEDED` through its own helper.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A decommission of an id that has a namespace or owner under `<id>/` is refused before the claim, with a message that names that member, and deletes nothing
- [ ] #2 `SYSTEM CAS DROP POOL MEMBER ... ON CLUSTER` fails with a message that says to run the command once on one server
- [ ] #3 A test covers each refusal; the precondition list in migration.md describes the refusals instead of the manual checks
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
