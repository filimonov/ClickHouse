---
id: CAS-235
title: Move namespace listing out of `CasPool`
status: To Do
assignee: []
created_date: '2026-07-13'
updated_date: '2026-11-30 21:45'
labels:
  - 'user-impact:none'
  - 'area:mounts'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:review'
  - 'complexity:small'
  - groomed-20261121
  - 'groom-20261121:rewrite'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:1d'
  - 'stab-20261201:skipped'
milestone: m-4
dependencies: []
references:
  - src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasPool.h
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasPool.cpp
documentation:
  - docs/superpowers/cas/umbrella-roadmap.md
priority: low
type: chore
ordinal: 300000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Move the remaining namespace-listing helpers out of `CasPool` without changing behavior.

**Why.** The pool implementation remains large. Smaller modules can make future maintenance easier.

**Goal.** Isolate the remaining suitable helpers and keep the `CAS*` tests green.

**Details.**
- `CA/Pool/CasPool.cpp` + `.h` were 3461 lines at the original review. Caches and the ref-log lane had already moved to `CasManifestReader` and `CasRefLedger`.
- The remount thread used to be inline. It now lives in `Pool/CasMountRuntime` as `remountLoop` (`CasMountRuntime.cpp:724`; now `:867`), so that part is done in this tree.
- Remaining candidates are `listNamespaces` / `listMirroredChildren` (`CasPool.h:618,624`, ~112 lines; now `:683,689`) and `reportImpossibleInterference` (`CasPool.h:933`; now `:1011`). Its former partner `peekForeignRefLogHeader` no longer exists.
- This alone has low value: the composition root is sound and the mount protocol still dominates the file.
- Provenance: `BACKLOG/docs-and-cleanup.md#refactoring` [refactor: Store de-god-classing], formerly [source-layout-casstore-followups]. Verified 2026-09-26 against `6eb16e1cc56` and `8d62c314ec1`. Update 2026-11-21: the 2026-10-09 note that the remount thread was deleted does not match this branch.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The namespace listing lives outside `CasPool.cpp`, with no behavior change; the remount thread stays in `CasMountRuntime`
- [ ] #2 The `CAS*` gtest gate is green on the committed tree after the move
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
First recorded: 2026-07-13 (45a6c8ee2b6, by 'refactor: Store de-god-classing')

PR 15 (fix/antalya-26.6/cas-remove-remount-machine, c64cf779b15) deleted the remount thread instead of moving it: `tryRemountOnce` and `remountLoop` are gone. Only the namespace listing half remains.

2026-12-01, stabilization: not taken as a small fix. Moves about 110 lines between files: not a small fix. Evidence: tmp/stab/batch-01/DOSSIER-E.md.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: rewrite (high). Evidence: remountLoop is in Pool/CasMountRuntime.h:491 / CasMountRuntime.cpp:724 (a separate unit, not CasPool.cpp), so the remount half is already extracted; listNamespaces is still declared in CasPool.h:675; CasPool.cpp+h are 3914 lines. Changes: size medium -> small (S): only the namespace listing (and reportImpossibleInterference) remains to move; description: Update paragraph appended. Size: S. Pointers stale: CasPool.h:618,624,933 moved (listNamespaces now :675); 3461 lines is now 3914 across .cpp+.h.
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: rewrite -> rewrite (high), unchanged.
Size: S (unchanged). Estimate: 3–5 h + gates.
Assessment: size S, estimate 3–5 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: rewrite the task: Mark worker extraction complete and defer a behavior-preserving listing split until the next related pool cleanup.
Finding: Both releases already extract the worker. Two listing methods remain, with distinct catalog and loose-key contracts.
Remaining work: Keep the two public `Pool` entry points and extract the implementations into a small sibling listing module with the shared `CasRequests` and `Layout` passed explicitly. Existing `src/CMakeLists.txt:147` collects the directory. Update listing comments to describe catalog ambiguity and the separate loose-key LIST.
Links: Coordinate with CAS-294 to avoid moving pool/test seams twice. No prerequisite or product unblock. A small independent commit is possible, but the remaining layout cleanup has little stabilization value.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-235
---
<!-- COMMENTS:END -->
