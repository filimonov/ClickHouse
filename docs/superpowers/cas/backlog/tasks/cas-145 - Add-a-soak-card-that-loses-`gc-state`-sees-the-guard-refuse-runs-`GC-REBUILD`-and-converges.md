---
id: CAS-145
title: Exercise GC state rebuild under live load
status: To Do
assignee: []
created_date: '2026-07-13'
updated_date: '2026-11-22 00:58'
labels:
  - 'user-impact:none'
  - 'area:soak'
  - 'area:gc'
  - 'complexity:medium'
  - 'confidence:solid'
  - 'origin:soak'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'difficulty:high'
  - 'risk:medium'
  - 'estimate:2w'
milestone: m-8
dependencies:
  - CAS-141
references:
  - utils/ca-soak/scenarios/cards
  - src/Disks/tests/gtest_cas_gc_rebuild.cpp
priority: medium
type: task
ordinal: 187000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Exercise recovery after losing or corrupting `gc/state` on a real pool.

**Why.** Unit tests alone do not measure the retained garbage after a rebuild under load.

**Goal.** Verify the guard, rebuild and GC convergence, and measure the retained residue.

**Details.**
- No soak card exercises the disaster-recovery path end to end.
- None of `utils/ca-soak/scenarios/cards/*.py` removes or damages `gc/state`.
- The gtests cover rebuild pieces on the in-memory backend (`src/Disks/tests/gtest_cas_gc_rebuild.cpp`).
- The rebuild deliberately over-protects: an unowned alive manifest's edges are kept (`CASGCRebuild.UnownedAliveManifestOverProtected`, `:579`).
- The leak this leaves is bounded and fsck-visible only in principle; nobody has measured it on a real pool under load.
- Provenance: BACKLOG/gc.md [gc-rebuild follow-ups] parts (b) and (c).
- Verified 2026-09-26 against d4be7f7045a.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A card deletes `gc/state` under a live workload, observes the guard refusing rounds, runs `GC REBUILD`, and reaches the GC fixpoint with `dangling = 0`
- [ ] #2 A variant writes garbage bytes into `gc/state` and recovers the same way
- [ ] #3 The card reports the over-protected residue (count and bytes) after the fixpoint and fails above a stated bound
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
First recorded: 2026-07-13 (45a6c8ee2b6, by 'gc-rebuild follow-ups')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: grep for 'GC REBUILD|gc/state' in utils/ca-soak/scenarios/cards finds only a docstring mention (s28_s33_corner.py:768); no card removes or damages gc/state. Changes: none.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: keep the missing-state exercise, switch recovery to the exclusive CLI, and separate corrupt-state recovery and residue attribution.
Size: M (unchanged). Estimate: 4–6 days + stand.
Assessment: size M, estimate 4–6 days (bucket 2w), complexity high, risk low -> medium, certainty high.
Recommendation: rewrite the task: Qualify absent-state recovery after CAS-506 and treat undecodable-state repair as a separate gated variant.
Finding: The lost-state unit test reuses the GC identity. Qualify exclusive repair and measure known residual body keys and bytes.
Remaining work: Use an isolated disposable native object-store pool with verified expected identity and key prefix. Run enough workload and actual leading folds to prove adopted history, capture exact state/seal, selected survivor and dead-body keys, and baseline logical checksums. Make the fault observable on the same leading scheduler that saw the state.
Links: CAS-506 supersedes CAS-144 and gates the supported recovery drill. CAS-44 gates lost-state recovery when adoption provenance is missing. CAS-141 gates successful corrupt-state repair.
Owner questions: 1. Is the existing-leader missing-state refusal sufficient, or should the card also require the legacy trimmed-history guard under a separate fixture? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-145
---
<!-- COMMENTS:END -->
