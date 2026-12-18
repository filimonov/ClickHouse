---
id: CAS-228
title: >-
  Explain why `CaRefWriterCleanupCore` with `Builds = {}` reports a vacuously
  true violation
status: Done
assignee: []
created_date: '2026-07-30'
updated_date: '2026-11-22 01:00'
labels:
  - 'area:tooling'
  - 'risk:low'
  - 'confidence:plausible'
  - 'needs:repro'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:done'
  - 'deep-20261122:close-done'
  - 'deep-20261122:certainty-high'
  - 'complexity:trivial'
  - 'difficulty:low'
  - 'estimate:1h'
dependencies: []
references:
  - docs/superpowers/models/CaRefWriterCleanupCore.tla
documentation:
  - docs/superpowers/models/2026-07-30-empty-set-survey.md
priority: low
type: research
ordinal: 286000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
The empty-entity-set survey reproduced a violation in `CaRefWriterCleanupCore` with `Builds = {}` whose counter-example is vacuously true.
The mechanism, most likely how `Spec`'s fairness composes when every fair action is permanently disabled, is not identified.
An unexplained violation in a gate model is a false red waiting to recur. Note for future gate models: eleven models have no entity set at all,
so "zero namespaces" is inexpressible there; a gate model needs a namespace set that none of the catalog/ref models has.

Provenance: BACKLOG/testing-and-ci.md#empty-set-survey-residues; verified 2026-09-26 against 8b87aa15d21.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The mechanism is identified and written into the survey document
- [ ] #2 The model either `ASSUME`s non-empty `Builds` or passes with it empty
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
First recorded: 2026-07-30 (d0d73d46835, by 'empty-set-survey-residues')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: docs/superpowers/models/2026-07-30-empty-set-survey.md:82 still shows the CaRefWriterCleanupCore counter-example without an identified mechanism; line 135 gives only the general 'never enabled holds vacuously' remark and line 156 says the jar version is not the mechanism. Changes: none. Would settle it: read survey lines 130-160 to confirm no mechanism statement for this model.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> done (high), CHANGED: the survey identifies a checker defect and records the empty model passing on the official pinned build.
Size: S -> XS (label updated). Estimate: 10–20 min.
Assessment: size S -> XS, estimate 10–20 min (bucket 1h), complexity low, risk low, certainty high.
Recommendation: close as done: The investigation and checker fix are recorded, with a current-revision regression run available as follow-up verification. (status set to Done)
Finding: TLC 2.19 also fails the tautology. The pinned checker passed the empty model before the ownership-duty extension.
Remaining work: Close the historical diagnosis. For a durable current-revision check, add `empty_builds` as a named green row in `run_refwcleanup.sh` alongside `safe` and keep its pinned checker and the `TlcTemporalSmoke` gate. Run this after CAS-227's per-invocation isolation if combining runner edits, and capture the current empty-config output. Preserve `Builds = {}`, the liveness assertion, and the nonempty sabotage/witness controls.
Links: CAS-227 owns runner isolation and the README rule. CAS-196 concerns a separate production single-grant admission gap in the same ownership area. No prerequisite for closure. Optional runner change belongs with model tooling.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-228
---
<!-- COMMENTS:END -->

## Final Summary

<!-- SECTION:FINAL_SUMMARY:BEGIN -->
Closed by deep grooming 2026-11-22: The investigation and checker fix are recorded, with a current-revision regression run available as follow-up verification. TLC 2.19 also fails the tautology. The pinned checker passed the empty model before the ownership-duty extension.
<!-- SECTION:FINAL_SUMMARY:END -->
