---
id: CAS-224
title: Audit CAS test callback lifetimes
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-12-21 18:34'
labels:
  - 'user-impact:none'
  - 'area:testing'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:issue'
  - 'impact:availability'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'estimate:2-3d'
  - '26.6:out-by-freeze'
milestone: m-8
dependencies: []
references:
  - src/Disks/tests/gtest_cas_pool.cpp
  - src/Disks/tests/gtest_cas_mount.cpp
priority: medium
type: bug
ordinal: 282000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Audit test callbacks that may outlive their fixtures.

**Why.** A callback can access destroyed test state and cause an ASan failure.

**Goal.** Fix callbacks whose owners or workers can outlive their captured state.

**Details.**
- ASan caught a use-after-free in `gtest_cas_ref_writer.cpp` (fixed `a726e933419`): a `Pool` outlives its test frame through a background publish's `shared_from_this()`, and deferred teardown calls a hook that captured a dead local by reference.
  Of the original 92 `_fn = [&` sites in 10 files, 36 remained at the 2026-09-26 count: 18 in `T/gtest_cas_pool.cpp` and 18 in `T/gtest_cas_mount.cpp`, same on antalya.
  The earlier review sought to fix this sanitizer defect class at every sibling site.
  Each site needs a read: over half of the ref-writer sites needed shared state, not a by-value copy.
  Alternative that removes the class: `Pool` teardown stops calling config hooks and snapshots the clock values it needs at construction.

- Provenance: BACKLOG/testing-and-ci.md#poolconfig-hooks-capture-by-reference;
  counts re-measured 2026-09-26 against 8b87aa15d21 and 8d62c314ec1.

- Current correction: the same grep pattern finds 20 sites in `gtest_cas_pool.cpp` and 15 in `gtest_cas_mount.cpp`.
  The 2026-11-22 deep study found those 35 hits to be direct-runtime hooks or synchronous locals.
  Audit escaping callbacks across suites instead of treating every match as unsafe.
  Include the three decommission callbacks and `LeaseReleasesPoolBeforeDecrementing`.
  The 26.6 test-only backport was dropped at the 2026-11-22 freeze.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Audit callback owners and worker lifetimes, including aliases and captured fixture state. Fix unsafe captures, or stop teardown from calling config hooks.
- [ ] #2 `gtest_cas_pool.cpp` and `gtest_cas_mount.cpp` pass 5 consecutive ASan runs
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
First recorded: 2026-09-26 (6cbfb916bcf, by 'poolconfig-hooks-capture-by-reference')

2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): open. Evidence: Grep counts unchanged: `_fn = [&` 20 in `gtest_cas_pool.cpp`, 15 in `gtest_cas_mount.cpp`. No audit result and no 5x ASan run recorded. Study found those 35 hits benign. Left: The audit of escaping callbacks (three decommission callbacks, `LeaseReleasesPoolBeforeDecrementing`), fixes, 5 ASan runs. Priority high -> medium: the main defect is fixed or has a workaround.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:24
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 src/Disks/tests: grep -c '_fn = \[&' gives 20 in gtest_cas_pool.cpp and 15 in gtest_cas_mount.cpp (35 total, task says 36: 18+18); the pattern still exists at both files.. Changes: impact:availability. Pointers stale: counts 20+15 instead of 18+18; some sites may have moved or been fixed..
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: the current 35 grep hits are all direct-runtime hooks or synchronous locals, and escaping hooks are in other suites.
Size: S -> M (label updated). Estimate: 8–12 h + CI.
Assessment: size S -> M, estimate 8–12 h (bucket 2-3d), complexity medium, risk low, certainty high.
Recommendation: rewrite the task: Replace the stale two-file inventory with an audit of callbacks whose owners or workers can outlive their fixtures.
Finding: The 35 grep hits are direct-runtime hooks or synchronous locals. Real escaping callbacks need a wider ownership audit.
Remaining work: Inventory `PoolConfig` fields and projected mount/request settings, including aliases, named lambdas, multiline assignments, fixture `this`, raw pointers and detached setters in the affected suites. Record each owner and when it joins. Begin with the three decommission callbacks and `LeaseReleasesPoolBeforeDecrementing`.
Links: No prerequisite. CAS-294 overlaps seam ownership and is a broader API move. A bounded fixture-only correction after the inventory is a stabilization candidate. Audit or port the same risky fixture on 26.6 if both lines are in scope.
Owner questions: 1. Should the corrected task cover the release-bound 26.8 code only, or include a separate 26.6 test-only backport?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-224
---

author: freeze-26.6-20261122
created: 2026-11-22 10:08
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences).
Workaround: No defect that users hit.
Consequences: Test fixtures can outlive their callbacks (test-only lifetime bugs).
Exposure: CI only.
Fix: 8-12 h.
Effect on this task: The 26.6 test-only backport is dropped; the task continues for 26.8.
---
<!-- COMMENTS:END -->
