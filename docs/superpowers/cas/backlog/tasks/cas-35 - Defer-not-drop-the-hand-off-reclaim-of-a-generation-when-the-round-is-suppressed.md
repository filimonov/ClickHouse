---
id: CAS-35
title: "Retry generation cleanup skipped during a suppressed GC round"
status: To Do
assignee: []
created_date: '2026-07-29'
updated_date: '2026-11-22 01:00'
labels:
  - 'user-impact:medium'
  - 'area:gc'
  - 'confidence:solid'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'complexity:large'
  - 'difficulty:high'
  - 'risk:high'
  - 'estimate:2w'
milestone: m-8
dependencies:
  - CAS-34
references:
  - CA/Gc/CasGc.cpp
  - src/Disks/tests/gtest_cas_gc_frontier_gate.cpp
priority: low
type: bug
ordinal: 45000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A suppressed garbage collection round can permanently skip cleanup of an old generation. Its bookkeeping objects remain in storage.

**Example.** A held namespace can suppress a round while the generation pointer advances.

**Goal.** Keep skipped cleanup work discoverable for a later safe round.

**Details.**
- The hand-off is a one-shot difference between the parent seal's runs and the new seal's.
- A suppressed round still folds, so the ref moves off the old generation and nothing revisits it: `handoff_candidates = suppress_destructive ? kNoRuns : parent_seal_runs` (`CA/Gc/CasGc.cpp:1057-1059`), and `snap_pruned_through` is already past it.
- The prefix leaks to fsck, which does not see `gc/` today.
- Rarer since `kDefault = Authoritative`, but still fires on an unproven frontier, a held namespace; a lost CAS alone does not adopt the new seal and needs separate analysis.
- Spec C1 keeps the hand-off uncut, so this is not covered there.
- Pinned by `CASGCFrontierGate.TheHandOffReclaimIsInertUnderSuppression`.
- Provenance: BACKLOG/gc.md#suppressed-handoff-consumption; verified 2026-09-26 against aefe80eba98 (cas-gc-rebuild) and altinity/antalya-26.6.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A generation skipped by a suppressed round is reclaimed by a later unsuppressed round
- [ ] #2 The existing inertness test still passes: nothing is deleted on the suppressed round itself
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
First recorded: 2026-07-29 (113bb4e0966, by 'SUPPRESSED-HANDOFF-CONSUMPTION')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: Gc/CasGc.cpp:1423-1424 handoff_candidates = suppress_destructive ? kNoRuns : parent_seal_runs; the comment at :1418-1421 accepts the permanent cost; inertness test still at gtest_cas_gc_frontier_gate.cpp:1842. Changes: none. Links: depends on CAS-34 (already stated). Pointers stale: CasGc.cpp:1057-1059 moved to :1423-1424.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: M -> L (label updated). Estimate: 5–7 days.
Assessment: size M -> L, estimate 5–7 days (bucket 2w), complexity high, risk medium -> high, certainty high.
Recommendation: schedule: Define durable retry and fencing with the retention work after CAS-34 makes the debt visible.
Finding: Suppressed adoption drops the last hand-off reference. The existing test explicitly expects the prefix to survive the next fold.
Remaining work: In `Gc::runRegularRound`, compute the released set once, independent of suppression, and adopt deferred generation IDs in the same CAS as the successor seal. Prefer versioned `GcState` debt so it survives process loss, leader changes and ordinary rebuild, which copies state before publishing its baseline (:5261–5279). Design explicit handling for damaged-state repair and bound queue growth without dropping entries.
Links: Depends on CAS-34 for advisory inventory. Coordinate the adopted-generation guard and cursor contract with CAS-386, CAS-40 and CAS-372, and update CAS-29.10's deadline treatment once the hand-off is resumable.
Owner questions: 1. Should the next format schedule include restart-safe online reclamation, or should bounded fsck diagnostics remain the operational remedy until that format is available?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-35
---
<!-- COMMENTS:END -->
