---
id: CAS-645
title: A server crash during FREEZE does not leak the shadow namespace
status: To Do
assignee: []
created_date: '2026-12-18 20:15'
labels:
  - 'area:write-path'
  - 'impact:cost'
  - 'complexity:medium'
  - 'risk:medium'
  - 'confidence:solid'
  - 'needs:decision'
  - 'origin:review'
dependencies: []
priority: medium
type: bug
ordinal: 748000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
A server killed during `ALTER TABLE ... FREEZE` on a CAS disk leaves a shadow namespace that keeps its parts and their blobs. Reproduced with `docker kill` on build `d58188a6e921`: 4 killed `FREEZE` statements left 21 parts and 21 extra manifests (`tmp/rebuild-break/FIX2-VERIFY-REPORT.md`, item 1; `tmp/intro/pr6/VIABILITY-REPORT.md`, finding O2 and section 8 question 3). A control run without a GC rebuild shows the same.

What an operator sees:
- Nothing in the local `shadow/` directory or in the system tables. The leak shows only as `namespaces_live` of the pool statistics (PR 3144) and as FSCK `manifests_unreferenced` (`Tools/CasFsck.cpp:2099`).
- A restart does not free it. `ALTER TABLE ... UNFREEZE WITH NAME '<name>'` does, but needs the name. `SYSTEM UNFREEZE` is disabled by default (`enable_system_unfreeze`).
- Shadow namespaces live under the server root: `shadowNamespace`, `shadowScope` in `ContentAddressedMetadataStorage.cpp:1606-1618` at `antalya-26.8` `8d82ccf86e4c`.

Not checked: whether `KILL QUERY` on a running `FREEZE` leaves the same residue.

Options named in the viability report: (a) list shadow namespaces with their name in a system table; (b) reclaim an unfinished shadow at start or in a sweep, once an unfinished `FREEZE` can be told from a finished one; (c) document the `UNFREEZE WITH NAME` workaround. Its recommendation: (c) now, (a) as the next step, (b) only after the "unfinished" test is defined. No decision recorded.

CAS-260 is a different `FREEZE` rule (a second `FREEZE WITH NAME` into an existing shadow ref).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The chosen option (a, b, c or a mix) is recorded in this task
- [ ] #2 A test kills the server after the shadow namespace of a `FREEZE` is created and shows the namespace with its name, and, if reclaim is chosen, that a later GC round or command reclaims it
- [ ] #3 `docs/en/antalya/cas` names the leak and the `ALTER TABLE ... UNFREEZE WITH NAME` workaround
- [ ] #4 `UNFREEZE` of a completed backup works as before
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
