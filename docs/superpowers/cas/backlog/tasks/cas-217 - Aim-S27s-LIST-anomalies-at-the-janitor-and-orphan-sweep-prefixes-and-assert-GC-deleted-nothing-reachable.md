---
id: CAS-217
title: "Test GC safety when maintenance listings are wrong"
status: To Do
assignee: []
created_date: '2026-08-31'
updated_date: '2026-11-22 00:58'
labels:
  - 'user-impact:none'
  - 'area:soak'
  - 'area:gc'
  - 'confidence:solid'
  - 'origin:soak'
  - 'impact:operability'
  - quick-win
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:2-3d'
milestone: m-8
dependencies: []
references:
  - utils/ca-soak/scenarios/cards/s23_s27_misc.py
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Gc/CasNamespaceJanitor.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Gc/CasOrphanManifestSweep.cpp
documentation:
  - docs/superpowers/specs/2026-09-25-cas-gc-rounds-in-minutes-design.md
priority: medium
type: task
ordinal: 275000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** The S27 soak does not exercise two garbage collector listing paths or check which objects survive.

**Why.** S27 perturbs `cas/ns/stream/`, while the janitor lists a different prefix.

**Goal.** Exercise both maintenance prefixes and check that reachable objects survive.

**Details.**
- `d6986f799f4` re-aimed S27 from the retired `cas/refs/` to `cas/ns/stream/` (`utils/ca-soak/scenarios/cards/s23_s27_misc.py:584-589`, `:649`), the prefix of GC discovery. Still uncovered: `CasNamespaceJanitor` pages `namespaceRootPrefix()` and `CasOrphanManifestSweep` pages `casManifestsPrefix()`; pagination ambiguity there is the hazard S27 exists for. The card asserts only that LISTs were perturbed, not GC's outcome. Spec B1 removes the global `cas/ns/stream/` LIST, which would retire S27's target a second time. Per decision-2 a LIST lie may delay reclamation, never authorize a delete.
- Provenance: BACKLOG/testing-and-ci.md#s27-list-anomaly-aimed-at-a-retired-path (fix direction not fully met by d6986f799f4); verified 2026-09-26 against 8b87aa15d21. Related: CAS-29.1. S27's full-scale run (subtask s27-full-scale-run of the scenario sweep) waits for this re-aim.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 S27 perturbs LISTs on the janitor and orphan-sweep prefixes, with the not-vacuous guard per prefix
- [ ] #2 The verdict checks that no object a complete listing shows as reachable was deleted
- [ ] #3 After spec B1 lands the card still has a live LIST target, or fails its guard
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
First recorded: 2026-08-31 (a4390780578, by 's27-list-anomaly-aimed-at-a-retired-path')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: utils/ca-soak/scenarios/cards/s23_s27_misc.py:681,695 still arms list_anomaly only on list_prefix cas/ns/stream/; the not-vacuous check (:711) is for that prefix only; no janitor or orphan-sweep prefix in the card.. Changes: impact:operability; label quick-win. Pointers stale: card lines moved from :584-589,:649 to ~:616-713. worktree has no utils/ca-soak; checked master tree..
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 11–17 h + stand.
Assessment: size S -> M, estimate 11–17 h (bucket 2-3d), complexity medium, risk low -> medium, certainty high.
Recommendation: schedule: Give each maintenance path its own attributed fault window and verify exact survivors before the ordinary cleanup checkpoint.
Finding: S27 misses both maintenance prefixes. Its counter can count unchanged pages, and its GC error check misses returned failures.
Remaining work: Match the two exact decoded prefixes separately, track per-window deltas by prefix and mode, and require genuine changed responses. Use fixtures with confirmed live keys and known reclaimable debris for both paths. Require a genuinely truncated page for the token-loss case and verify the resulting logical GC page was affected. Account for the extra-key sentinel when sizing the fixture or shaping a short truncated test page.
Links: CAS-217 unblocks CAS-220.5. CAS-29.1 removes the global target and can land before or after the retarget. Keep S22 behavior compatible and coordinate shared harness delivery with CAS-507.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-217
---
<!-- COMMENTS:END -->
