---
id: CAS-200
title: Clean up CAS test object-store directories
status: Done
assignee: []
created_date: '2026-07-29'
updated_date: '2026-12-26 13:28'
labels:
  - 'user-impact:none'
  - 'area:testing'
  - 'area:ci'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:review'
  - 'impact:operability'
  - quick-win
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'complexity:small'
  - 'difficulty:low'
  - 'estimate:1d'
  - 'stab-20261201:skipped'
milestone: m-4
dependencies: []
references:
  - src/Disks/tests/cas_test_helpers.h
priority: low
type: chore
ordinal: 257000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Verify cleanup of temporary object-store directories after CAS tests.

**Why.** Earlier test runs left directories behind and exhausted host inodes.

**Goal.** Keep roots under a gate-controlled directory and verify cleanup after the full gate.

**Details.**
- `makeLocalObjectStorageForTest` (`T/cas_test_helpers.h:319`) roots each store at `temp_directory_path()/cas_unit_<pid>_<n>` (`:323`) and historically only cleared the path before creating it (`:328`).
  Earlier full `CAS*` gates left thousands of directories in `/tmp`.
  Concurrent gates exhausted inodes.

- Current correction: `cas_test_helpers.h:522` uses `ownedByDirectory`. `cas_scoped_test_directory.h:23-32` removes the directory when its owner dies.
  The roots still use `temp_directory_path` (`cas_test_helpers.h:509`), which can use `TMPDIR`.
  Full-gate cleanup and a gate-controlled `TMPDIR` remain unverified.
  CAS-513 records the merged cleanup, while CAS-349 tracks removal errors.
  A re-executed death-test child exiting via `std::_Exit` is not covered by CAS-513.

- Provenance: BACKLOG/testing-and-ci.md#ca-gtest-tmp-scratch-leak;
  verified 2026-09-26 against 8b87aa15d21 and 8d62c314ec1.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A full `CAS*` gate run leaves no `cas_unit_*` directory behind
- [ ] #2 The roots live under a directory the gate controls (build dir or `TMPDIR`), not a fixed `/tmp` path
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
First recorded: 2026-07-29 (294a3efc23a, by 'ca-gtest-tmp-scratch-leak')

2026-12-01, stabilization: not taken as a small fix. The code part is already done in base commit 44d5f2ea3a59; the rest is the gate script in the other tree. Evidence: tmp/stab/batch-01/DOSSIER-C.md.

2026-12-23: code is on the local branch `fix/antalya-26.8/cas-backlog-tails` (b67610b4303b). A release gate leaves no `cas_unit_*` directory. An ASan gate leaves 46, from death-test children that end without destructors. The `CAS*` unit gate is green on 88cdde0aa2f3, release and ASan. Set Done after the merge.

2026-12-26: the code is in `antalya-26.8` since 2026-12-24: PR 3188 (https://github.com/Altinity/ClickHouse/pull/3188), merge commit `a92b39a03c1f`.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: cas-pr1 src/Disks/tests/cas_test_helpers.h:468 still roots stores at std::filesystem::temp_directory_path()/cas_unit_<unique>; the only remove_all (:473) runs before creation. No teardown removal seen in that helper.. Changes: impact:operability; label quick-win. Pointers stale: cas_test_helpers.h :319/:323/:328 are now :468/:468/:473.. Would settle it: Did not check whether a fixture elsewhere removes the roots at teardown..
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: XS -> S (label updated). Estimate: 4–7 h + gates.
Assessment: size XS -> S, estimate 4–7 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Own each test root for its store's lifetime and give each gate invocation its own build-local temporary directory.
Finding: Five factories emit cas_unit_* with no shared teardown; private gate TMPDIR also covers child aborts.
Remaining work: Factor one CAS test-only factory for the five named producers. Create a unique directory exclusively, as in `src/Disks/tests/gtest_cas_upload_fanout.cpp:1015–1021`, with a guard already armed before constructing storage. Preserve concrete mock types and shared-pointer behavior, with a root owner whose lifetime covers every copy of the returned store and whose cleanup runs after storage destruction.
Links: CAS-199 can use the owned fixture. CAS-226 concerns separate repo-root debris. No hard prerequisite.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-200
---
<!-- COMMENTS:END -->
