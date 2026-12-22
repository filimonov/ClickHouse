---
id: CAS-349
title: Report failures to remove CAS test directories
status: Done
assignee: []
created_date: '2026-10-08 15:53'
updated_date: '2026-12-22 12:04'
labels:
  - 'user-impact:none'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:incident'
  - 'area:testing'
  - quick-win
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'estimate:1d'
dependencies: []
priority: medium
type: bug
ordinal: 443000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Complete cleanup of temporary directories created by CAS unit tests.

**Why.** A 2026-10-08 test run exhausted host tmpfs inodes with leftover directories.

**Goal.** Keep automatic cleanup and report removal failures without failing tests.

**Details.**

- The named helpers now use `ownedByDirectory`. Its `ScopedTestDirectory` destructor removes the root but silently ignores removal errors.

The earlier `makeLocalObjectStorageRoot` (`src/Disks/tests/cas_test_helpers.h`) and the three sibling helpers in `gtest_cas_backend_generation.cpp` and `gtest_cas_upstream_slice.cpp` created `temp_directory_path()/cas_unit_<pid>_<n>` and returned a bare `LocalObjectStorage`. At that time nothing removed the directory afterwards (`remove_all` ran only before creation). Every `CAS*` gate leaves ~150 directories; on 2026-10-08 the accumulated debris (12 957 top-level entries) exhausted the 1 M inodes of the tmpfs `/tmp` and every tool on the host failed with ENOSPC. The implemented fix returns storage with a guard that `remove_all`s the root in its destructor (a removal error should be logged, never thrown — teardown must not fail a green test). Workaround until then: run the gates with `TMPDIR=<build>/tmp`.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The four helper sites all use the guard
- [ ] #2 A removal failure in the guard is reported on `stderr` with the path and does not fail the test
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
2026-10-19: ported to fix/antalya-26.6/cas-unit-test-temp-roots-2 @c3e92a4c3b4a (base 8fefc27bd625, 2 commits); release CAS* 2665, ASan 2669, TMPDIR empty after both. Local, not pushed. Body tmp/lease-series/port/cas349/pr-body.md.

2026-12-01: the full-gate leftover-directory check moved to CAS-601; this task now covers the guard and the four helper sites.

2026-12-01: done in the stabilization branch work/antalya-26.8/cas-stabilization-small-clean, commit 169453ae31ee; not pushed yet. Spec and reviews: tmp/stab/batch-03/.

The change is in draft pull request https://github.com/Altinity/ClickHouse/pull/3167 as commit `ed2aad4ff94c` (source commit `0563041ad84a` on the local branch `work/antalya-26.8/cas-stabilization-small-2` never reached `antalya-26.8`). Set Done when that pull request merges.

2026-12-19: the history of pull request 3167 was rebuilt into 41 commits (head `0154d3bbd588`); the commit hash above no longer exists on the branch. The change itself is unchanged: find it in the pull request by its subject.

2026-12-22: pull request https://github.com/Altinity/ClickHouse/pull/3167 merged into `antalya-26.8` as `6501593e0a74` (2026-12-22 06:24 UTC). Done.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas_test_helpers.h:468 creates cas_unit_<n> under temp_directory_path with remove_all only before creation (:473); gtest_cas_backend_generation.cpp:90,120,158 and gtest_cas_upstream_slice.cpp:58 create the same way. The fix is on the 26.6 port branch (c3e92a4c3b4a, unpushed), not on this 26.8 branch. Changes: label area:tests -> area:testing; label quick-win. Links: fix ported only to fix/antalya-26.6/cas-unit-test-temp-roots-2 per task note; 26.8 branch still needs it.
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 5–8 h + CI.
Assessment: size S, estimate 5–8 h (bucket 1d), complexity medium, risk low, certainty high.
Recommendation: stabilization PR: Port the local temp-root fix, including the extra generation-token fixture present on 26.8, and verify clean temp directories on both release and ASan.
Finding: Both lines leak. The local 26.6 port passed both gates, but 26.8 has a fifth creator and an extra ownership case.
Remaining work: Use the local port as the starting point. Consolidate all five `cas_unit_*` creators on an exclusively created test root with an owner whose lifetime follows the concrete storage and retained backend. Acquire ownership before storage construction so setup exceptions also clean up. Preserve real setup errors, and keep both filesystem failure reporting and the warning machinery inside a non-throwing cleanup boundary.
Links: No dependency. Fits one test-only stabilization commit per delivery line. CAS-207 shares gate reliability but has no dependency on the fixture cleanup.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-349
---
<!-- COMMENTS:END -->
