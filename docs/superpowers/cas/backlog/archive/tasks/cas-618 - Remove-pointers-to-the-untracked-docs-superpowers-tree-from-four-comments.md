---
id: CAS-618
title: Remove pointers to the untracked docs/superpowers tree from four comments
status: To Do
assignee: []
created_date: '2026-12-01 05:26'
labels:
  - 'area:docs'
  - 'risk:low'
  - 'difficulty:low'
  - 'stab-20261201:batch-7'
dependencies: []
priority: low
type: docs
ordinal: 723000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Four comments point at `docs/superpowers/...` files or a spec date that no reader of this tree can open. The sites are `CommandCaGcRebuild.cpp` (a spec date and `04-gc-protocol.md`), `CasFsck.h` (`AGENTS.md`), `Formats/README.md` (a design note) and `StorageTableProxy.h` (`BACKLOG.md`). Replace each with the text of the spec's **Change.** In `CommandCaGcRebuild.cpp` the new comment points to `docs/en/antalya/cas/operations/debugging.md#offline-tools`.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `CommandCaGcRebuild.cpp`: the 11-line comment above `class CommandCaGcRebuild` (old first line `/// The gc/state disaster-recovery command (spec 2026-07-03)`) is the three-line text of the spec.
- [ ] #2 `CasFsck.h`: the five-line paragraph above `static_assert(kFsckHardFindings.size() == 8` (old first line `/// AND IT REACHES NO PROSE.`) is the one-line text of the spec.
- [ ] #3 `Formats/README.md`: the sentence `Exact full C++ member names everywhere were deliberately rejected` and its pointer are gone.
- [ ] #4 `StorageTableProxy.h`: the six-line comment above `startup` (old first line `/// NOTE: this proxy deliberately does NOT forward`, seven lines) is the two-line text of the spec.
- [ ] #5 The diff is comment lines and the one markdown deletion only.
- [ ] #6 `clickhouse` and `unit_tests_dbms` build.
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
