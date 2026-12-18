---
id: CAS-136
title: >-
  Stamp `GcFoldBegin` and `GcFoldEnd` with the round being folded, not the
  previous one
status: Done
assignee: []
created_date: '2026-08-21'
updated_date: '2026-11-24 20:18'
labels:
  - 'area:observability'
  - 'area:gc'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - 'impact:operability'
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
  - 'estimate:half-day'
milestone: m-7
dependencies: []
references:
  - src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Gc/CasGc.cpp
priority: low
type: bug
ordinal: 178000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Both fold events set `e.round = state.round` (`src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Gc/CasGc.cpp:639`, `:676`),
while every other event of the round uses `new_round = state.round + 1` (`:450`, e.g. `:514`, `:747`).
A `cas_log` join of fold events to their round's `cas_gc_log` rows is therefore off by one. One-line fix on both events.

Provenance: BACKLOG/gc.md#gc-outcome-budget-skews-round-report-counters (2031-triage CAS-101) refinement 2. Refinement 1 (report counters tallied from budget-capped outcome logs, still open at CasGc.cpp:905-914) is carried by CAS-29.11. Verified 2026-09-26 against d4be7f7045a and 0dbbd797792.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A gtest runs two rounds and sees `GcFoldBegin`, `GcFoldEnd` and the round's `Finish` row carry the same round number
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
First recorded: 2026-08-21 (e811b3d68f4, by 'CAS-101')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: cas-pr1 Gc/CasGc.cpp:994 (GcFoldBegin) and :1029 (GcFoldEnd) still set e.round = state.round while other events use new_round = state.round + 1 (:805, :868, :881, :632 ctx.new_round); comment at :951-954 says state.round is the previously adopted round until the round CAS commits. Changes: impact:operability. Pointers stale: CasGc.cpp:639,:676 are now :994,:1029; :450 is :805. Would settle it: Not confirmed that `state` has not been reassigned to the committed next state before :989 on the fold path (would make the stamp already correct)..
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: XS -> S (label updated). Estimate: 1.5–2.25 h + CI.
Assessment: size XS -> S, estimate 1.5–2.25 h (bucket half-day), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Fix the two fold-event stamps and pin agreement with the successful round log across two successive folds.
Finding: Fold changes generation and attempt only. Both audit stamps stay one behind the successful Finish on both release lines.
Remaining work: Stamp these two events with `new_round` and preserve the current generation, defer, log delivery and durable commit semantics. Add `CASGCLog.FoldEventsMatchSuccessfulFinishRound` in `src/Disks/tests/gtest_cas_gc_log.cpp`. Capture the two sinks in the same scheduler fixture, using the heap-owned `SharedEventLog` pattern at `gtest_cas_event_log.cpp:200–217` for audit events.
Links: No hard dependency. `CAS-29.11` shares audit provenance and owns the independent outcome-count regression. `CAS-134` covers attempt progress and abort visibility. This can land independently as one stabilization commit.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-136
---

author: Claude
created: 2026-11-24 20:18
---
Delivered in PR 2941, merged into antalya-26.8 on 2026-11-24 as 5d403850d26 (commit 8ea160884bd 'Stamp GC fold begin and end events with the round they belong to'). `gc_fold_begin` and `gc_fold_end` carry `state.round + 1`; `CASGCLog.FoldBoundariesCarryTheCommittedRound` checks them against the `Finish` row; the docs say which events carry which number.
---
<!-- COMMENTS:END -->
