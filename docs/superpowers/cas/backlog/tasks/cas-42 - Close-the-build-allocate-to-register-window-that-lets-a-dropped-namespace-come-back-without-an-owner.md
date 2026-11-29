---
id: CAS-42
title: Check for an ownerless namespace after a concurrent drop
status: To Do
assignee: []
created_date: '2026-07-18'
updated_date: '2026-11-22 01:00'
labels:
  - 'user-impact:low'
  - 'area:write-path'
  - 'area:gc'
  - 'risk:medium'
  - 'confidence:plausible'
  - 'needs:repro'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:high'
  - 'estimate:1w'
milestone: m-8
dependencies: []
references:
  - CA/Pool/CasPool.cpp
  - CA/Pool/CasMountRuntime.h
priority: low
type: bug
ordinal: 52000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A write may register too late to be cancelled by a concurrent namespace drop.

**Example.** A drop between build allocation and registration may leave an ownerless live namespace.

**Goal.** Test the race with current namespace lives and prevent a leak if it is reachable.

**Details.**
- `Pool::beginPartWrite` allocates the build sequence before registering the build for `dropNamespace`'s cancellation (`CA/Pool/CasPool.cpp:1729,1736`).
  A drop landing in that window misses the build.
  The earlier review suspected that it could revive a `Live` but ownerless empty ref table that GC never sweeps.
  This would be narrow and non-self-healing, but current reachability is unverified.
  Not re-checked since namespaces became incarnation-keyed lives (`Pool::namespaceLife` mints a new life when the catalog names none).
  Fix candidates: a GC backstop, or a namespace-life check in the birth-time gate.
- Provenance: BACKLOG/gc.md [codex-11];
  verified 2026-09-26 against aefe80eba98 (cas-gc-rebuild) and altinity/antalya-26.6.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A test with a drop injected between allocation and registration either reproduces the ownerless namespace or proves it impossible
- [ ] #2 If reproduced, the fix makes the late build fail closed and the test passes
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
First recorded: 2026-07-18 (73d58405952, by 'codex-11')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:26
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: Pool::beginPartWrite (CasPool.cpp:1953-1961) still allocates the build seq before registerInflightBuild; a SCOPE_EXIT retires the seq only if registration is skipped; no life check in this window. Changes: none. Pointers stale: CasPool.cpp:1729,1736 are now :1953,:1960. Would settle it: whether a drop in the window can still revive an ownerless Live ref table under incarnation-keyed lives (Pool::namespaceLife); needs a repro.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 2–4 days.
Assessment: size S -> M, estimate 2–4 days (bucket 1w), complexity high, risk medium, certainty high.
Recommendation: schedule: Reproduce the stale build creating or joining a successor life, then close build admission across logical DROP.
Finding: DROP misses pending registration. After catalog drain a stale precommit can birth a new life that abandon leaves empty.
Remaining work: Extend `CASRefWriterNamespaceRemoval` with a deterministic hook between sequence allocation and registration. Park the build, perform real DROP plus fold and catalog drain as in `SameNameSameWriterEpochRebirthInvalidatesResidentLifeAndStartsAtZeroCoverage`, then attempt stage/precommit/abandon and assert the row stays absent.
Links: CAS-321.3 touches downstream catalog drain. CAS-368/CAS-449 address reuse of a retired incarnation, a different failure from a stale build minting a fresh one. CAS-511 overlaps stalled creation only. No hard prerequisite.
Owner questions: Should DROP also invalidate already-started builds when the name is absent from the catalog, or should those builds retain permission to create the first life?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-42
---
<!-- COMMENTS:END -->
