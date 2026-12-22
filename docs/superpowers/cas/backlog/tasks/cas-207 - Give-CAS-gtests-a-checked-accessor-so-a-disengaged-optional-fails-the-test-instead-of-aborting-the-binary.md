---
id: CAS-207
title: Guard empty optionals in CAS tests
status: Done
assignee: []
created_date: '2026-08-04'
updated_date: '2026-12-22 12:04'
labels:
  - 'user-impact:none'
  - 'area:testing'
  - 'area:ci'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:review'
  - quick-win
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:1d'
milestone: m-8
dependencies: []
references:
  - src/Disks/tests/cas_test_helpers.h
  - src/Disks/tests/gtest_cas_orphan_nomination.cpp
  - src/Disks/tests/gtest_cas_gc_frontier_gate.cpp
priority: medium
type: task
ordinal: 264000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Guard optional values and iterators before dereferencing them in CAS tests.

**Why.** An empty value can abort a test process and prevent later tests from running.

**Goal.** Report a test failure and keep the remaining tests running.

**Details.**
- A gtest that dereferences an empty `std::optional` aborts the process;
  every later test in the binary never runs and the gate reports a smaller total that still reads green.
  This hid suites three times in one night.
  Measured 2026-09-26: `EXPECT_TRUE(x.has_value())` appears 16 times against 489 `ASSERT_TRUE`;
  confirmed unguarded sites remain at `T/gtest_cas_orphan_nomination.cpp:184`, `:188` and, for iterators after `EXPECT_NE(it, end)`, `T/gtest_cas_gc_frontier_gate.cpp:1350`, `:1403`.
  In a `void` body `ASSERT_*` is enough;
  a non-`void` helper must `EXPECT` then bail (`sealedCursorOf`/`holdOf` in `gtest_cas_gc_hold_grammar.cpp`).
  A one-off sweep does not close the class;
  the next test reintroduces it.

- Provenance: BACKLOG/testing-and-ci.md#cas-tests-unchecked-optional-deref;
  counts re-measured 2026-09-26 against 8b87aa15d21.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A checked accessor in `cas_test_helpers.h` records a test failure and stops the test on an empty value
- [ ] #2 A deliberately emptied optional in one test leaves the rest of the `CAS*` run executing and counted
- [ ] #3 The confirmed sites (the five unguarded dereferences in `gtest_cas_orphan_nomination.cpp` and `gtest_cas_gc_frontier_gate.cpp`) use the accessor or an `ASSERT_*`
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
First recorded: 2026-08-04 (55a6903535b, by 'cas-tests-unchecked-optional-deref')

2026-12-01: the 16 remaining unchecked sites and the scan for missing guards moved to CAS-600; this task now covers the accessor and the five confirmed sites.

2026-12-01: done in the stabilization branch work/antalya-26.8/cas-stabilization-small-clean, commit b9cfcbee60f9; not pushed yet. Spec and reviews: tmp/stab/batch-03/.

The change is in draft pull request https://github.com/Altinity/ClickHouse/pull/3167 as commit `47acc359b523` (source commit `585efba9a9d5` on the local branch `work/antalya-26.8/cas-stabilization-small-2` never reached `antalya-26.8`). Set Done when that pull request merges.

2026-12-19: the history of pull request 3167 was rebuilt into 41 commits (head `0154d3bbd588`); the commit hash above no longer exists on the branch. The change itself is unchanged: find it in the pull request by its subject.

2026-12-22: pull request https://github.com/Altinity/ClickHouse/pull/3167 merged into `antalya-26.8` as `6501593e0a74` (2026-12-22 06:24 UTC). Done.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:24
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 src/Disks/tests/cas_test_helpers.h has no checked optional accessor (only an ASSERT_TRUE(got.has_value()) inside one helper at :449); gtest_cas_orphan_nomination.cpp:174 and :178 still use EXPECT_TRUE(x.has_value()) before dereferencing.. Changes: label quick-win. Pointers stale: orphan_nomination sites :184/:188 are now :174/:178..
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 6–8 h.
Assessment: size S, estimate 6–8 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Harden test fixture preconditions and verify that the failure stops only the affected test.
Finding: Both orphan reads and both frontier iterators are still unchecked. The gate detects aborts but suite totals miss skipped cases.
Remaining work: Use fatal assertions in test bodies. Add a test-only checked accessor for required optionals in value-returning fixtures, with a diagnostic identifying the expression or key. Prefer a test-only standard exception and let it escape fixture construction.
Links: No declared dependencies or unblockers. The test API umbrella in `docs/superpowers/cas/PM-BACKLOG.md:128` groups CAS-207 with the test-control work. This fix can land independently.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-207
---
<!-- COMMENTS:END -->
