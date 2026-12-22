---
id: CAS-613
title: >-
  Correct eight misleading comments in the CAS request engine, GC page hook and
  a wiring test
status: Done
assignee: []
created_date: '2026-12-01 04:06'
updated_date: '2026-12-22 12:04'
labels:
  - 'area:write-path'
  - 'risk:low'
  - 'difficulty:low'
  - 'stab-20261201:batch-5'
dependencies: []
priority: low
type: docs
ordinal: 718000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Several comments describe code that does not exist. `isDefinitelyRefusedWrite` mentions "no reissue left", but no such branch exists; a refusal is returned when no refresh helped and nothing earlier is unanswered. The `any_ambiguous` and `writeLoop` comments name the wrong proof for a conflict. The GC page hook comments say "physical LIST page" and name `recoverRefTable`, but the hook fires per page delivered and is passed to `forEachListedKey` only. A wiring test says the injected `CORRUPTED_DATA` exhausts a retry budget with long sleeps, but it is a deterministic local failure rethrown on the first attempt. Rewrite the comments to match. The eight blocks, as file, symbol and first old line:
  1. `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Backend/CasRequests.h`, comment above `isDefinitelyRefusedWrite`: `/// TRUE when the store's own answer proves this write never applied` (8 lines).
  2. `CasRequests.h`, `WriteState::any_ambiguous`: `/// The one field that belongs to the INNER write instead` (6 lines).
  3. `CasRequests.cpp` (same directory), `writeLoop`, before `state.any_ambiguous = false`: `/// This inner write's own bytes are what an ambiguity of it could have landed. A previous inner` (3 lines).
  4. `.../ContentAddressed/Gc/CasGc.cpp`, above `void onGcEnumerationPage()`: `one increment per physical LIST page` (3 lines).
  5. `.../ContentAddressed/Gc/CasOrphanManifestSweep.cpp`, above `void onGcEnumerationPage()` (2 lines).
  6. `src/Disks/tests/gtest_ca_wiring.cpp`, test `CASWiringWrite.PartialCommitRollsBackPublishedParts`, above `setCasRetrySleepForTest`: `/// The manifest-body PUT rides the CAS request controller` (4 lines).
  7. `gtest_ca_wiring.cpp`, same test, above `int manifest_writes = 0;`: `/// Fail the SECOND part's manifest-body write` (the whole comment).
  8. `gtest_ca_wiring.cpp`, `isPartManifestBodyPath`: the first paragraph of its comment, from `/// True for a per-part manifest BODY object` to `/// (`gc/`) and verbatim files are excluded.`
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The commit diff touches exactly the eight comment blocks listed in the task description.
- [ ] #2 `git grep -nE 'there is no reissue left to sign|physical LIST page|CasRequestControl|recoverRefTable[^D]' -- src/Disks` finds nothing.
- [ ] #3 `git diff` shows only comment lines, and `unit_tests_dbms` and `clickhouse` build.
- [ ] #4 The literal `injected publish failure (B122)` stays (it is code). The `pre-B122` sentence of the same test comment is replaced by a description of what `commit` does today.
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
Split from CAS-238.

2026-12-01: done in the stabilization branch work/antalya-26.8/cas-stabilization-small-clean, commit 258a540ae728; not pushed yet. Spec and reviews: tmp/stab/batch-05/.

The change is in draft pull request https://github.com/Altinity/ClickHouse/pull/3167 as commit `cb0ee4df51e7` (source commit `692dd4fd5ebf` on the local branch `work/antalya-26.8/cas-stabilization-small-2` never reached `antalya-26.8`). Set Done when that pull request merges.

2026-12-19: the history of pull request 3167 was rebuilt into 41 commits (head `0154d3bbd588`); the commit hash above no longer exists on the branch. The change itself is unchanged: find it in the pull request by its subject.

2026-12-22: pull request https://github.com/Altinity/ClickHouse/pull/3167 merged into `antalya-26.8` as `6501593e0a74` (2026-12-22 06:24 UTC). Done.
<!-- SECTION:NOTES:END -->
