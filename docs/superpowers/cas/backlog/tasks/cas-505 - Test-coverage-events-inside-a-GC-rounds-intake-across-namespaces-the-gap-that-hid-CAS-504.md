---
id: CAS-505
title: Cover cross-namespace copies during GC intake
status: To Do
assignee: []
created_date: '2026-11-19 11:48'
updated_date: '2026-12-21 18:34'
labels:
  - 'user-impact:none'
  - cas
  - gc
  - tests
  - coverage
  - 'area:testing'
  - 'risk:low'
  - 'confidence:solid'
  - 'impact:data-loss'
  - groomed-20261121
  - 'groom-20261121:rewrite'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:large'
  - 'difficulty:high'
  - 'estimate:2w'
dependencies: []
priority: medium
type: task
ordinal: 610000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Extend coverage for copies and removals during a GC round.

**Why.** CAS-504 deleted a body still named in another namespace despite extensive prior testing.

**Goal.** Qualify the remaining harness, interleavings and multi-namespace model.

**Details.**

- The hook and repros now exist. A 1,012-case matrix and S48 scenario also exist, although the deep study did not verify their delivery and full gates. PR 2941 added `CASInterleavePlanningGap`.

Historical task details follow. Later evidence above corrects any stale claims.

CAS-504 (a body deleted while a no-bytes copy in another namespace names it) passed 3,500 unit tests, 19 integration suites, 46 scenario cards, two soaks, real-cloud runs, five model families and about twenty reviews. At the time, what was missing included:

- (1) no test placed an event BETWEEN the fold's reads of two namespaces: unit tests drive a round as one step, with hooks only at the cut boundary and at decision HEADs;

- (2) no test combined a cross-namespace no-bytes copy (`MOVE PARTITION TO TABLE`, cross-namespace `RENAME TABLE`, `ATTACH PARTITION FROM`, `REPLACE PARTITION`, replica fetch by relink) with a drop of the source and a running GC whose row for that blob is already `pending`;

- (3) the models had one namespace or one consistent cut: the per-namespace frontier was never modelled; the spec's argument for no-bytes copies (section 4.2) assumed a consistent cut without listing it as an assumption;

- (4) the soaks and scenario cards exercised insert / drop / truncate / mutate under GC, not cross-table moves of revived content;

- (5) the protocol change shortened condemn-to-delete from three zero cuts to two and no review asked what the third cut had protected.

To do: a fold test facility that runs a callback between namespace reads (both walk orders, every pair of adjacent reads), and a matrix: {each operation that adds a reference without reading the body} x {source dropped: before / inside / after the intake} x {row state: none, candidate, pending, standing} x {one hop, relay}; a soak phase and a scenario card with cross-table moves of hot content under continuous GC; the model of record with at least two namespaces and independent frontiers; the same audit for other 'inside a round' interleavings (namespace birth and removal, ref-log snapshot, intake slice cut, rebuild, decommission). Related: CAS-504.

Update 2026-11-21: Part

- (1) of the gap is covered: a hook between the two namespace walks of pass 1 exists (`CASGcRoundPoint.BetweenNamespacesInPassOneFiresBetweenTheTwoWalks`) and the cross-namespace repro tests are committed. The scope then listed was: the full operation x drop-timing x row-state x hops matrix, a soak phase and scenario card for cross-table moves under GC (the `intents` soak profile has MOVE/ATTACH copies), the multi-namespace model, and the audit of the other inside-a-round interleavings. Split into one story per bullet before work.
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->

## Implementation Notes

<!-- SECTION:NOTES:BEGIN -->
2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): partly done. Evidence: 1,012-cell matrix (`gtest_cas_gc_round_interleave.cpp:825`), 64-cell `CASInterleavePlanningGap` (`gtest_cas_gc_intents.cpp:5289`), between-namespace hook, `tests/integration/test_cas_cross_table_copy_gc`. Left: Two-namespace record model; decommission/catalog interleaving case; soak phase and scenario card (outside `87a4515908ab`). Priority high -> medium: the main defect is fixed or has a workaround.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:24
---
Grooming 2026-11-21. Verdict: rewrite (medium). Evidence: cas-pr1 src/Disks/tests/gtest_cas_gc_intents.cpp:5371 TEST(CASGcRoundPoint, BetweenNamespacesInPassOneFiresBetweenTheTwoWalks): a between-namespaces hook exists; cross-namespace repro tests are committed (4e478a0ce9f, 2389c55c9f5). Changes: area set to testing; size unset -> epic (XL): matrix, soak, model and audit: must be split; risk set to low; confidence set to solid; impact:data-loss; type unset -> task: test coverage work in several parts; description: Update paragraph appended. Size: XL. Links: Related: CAS-504 (the defect), CAS-507. Would settle it: How much of the matrix (operation x drop timing x row state x hops), the soak phase, the scenario card and the two-namespace model is already done.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: rewrite -> rewrite (high), unchanged: current matrix, SQL coverage, soak workload and scenario already exist.
Size: XL -> L (label updated). Estimate: 5–8 days.
Assessment: size XL -> L, estimate 5–8 days (bucket 2w), complexity high, risk low, certainty high.
Recommendation: rewrite the task: Record the existing coverage and give the combined model, decommission overlap and remaining harness acceptance separate criteria.
Finding: The matrix has 1,012 cases and S48 exists. Deposed leaders with skewed cuts remain unmodeled.
Remaining work: Keep the existing matrix and publish its gate results against the intended delivery commit. Land and qualify S48 with CAS-507's harness, require per-operation success and observed GC progress, and retain a clean final fsck and content digests. Add a named-hook decommission case with a witnessed life transition, proof suppression or safe continuation as appropriate, and a quiet-round reclamation control.
Links: CAS-504 supplies the shipped intent-line regression. CAS-507 overlaps harness delivery and evidence. CAS-511 adds a separate decommission/catalog race worth exercising with the same hook.
Owner questions: 1. Should the combined record-model check gate PR 2917, or be a follow-up with the existing split-model and deterministic regressions as the merge evidence?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-505
---

author: merge-2917-20261123
created: 2026-11-23 17:11
---
PR 2917 (deletion intents, format generation 4) merged into `antalya-26.8` on 2026-11-23 as `9be3ad607ce` (https://github.com/Altinity/ClickHouse/pull/2917). Owner question 1 is settled by the merge: the combined record-model check did not gate PR 2917; it stays a follow-up. PR 2941 adds a 64-cell planning-gap suite (`CASInterleavePlanningGap`) for the mixed cut across two lives.
---

author: Claude
created: 2026-11-24 20:18
---
https://github.com/Altinity/ClickHouse/pull/2941 merged into antalya-26.8 on 2026-11-24 as 5d403850d26. It carries the `CASInterleavePlanningGap` suite (commit fef9834806b 'Test GC planning gaps at read-ahead widths 1 and 16', with `GetHookBackend` `armAfterGet`, `holdGet`, `releaseHeldGet`) and the `RoundPointForTest::AfterDiscovery` point with two guards (commit 953d635de9d 'Add a GC round point after intake setup and guards for the read path'). The scope listed above is otherwise unchanged.
---
<!-- COMMENTS:END -->
