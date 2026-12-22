---
id: CAS-131
title: Keep the in-memory CAS backend in test builds
status: Done
assignee: []
created_date: '2026-08-22'
updated_date: '2026-12-22 12:04'
labels:
  - 'user-impact:none'
  - 'area:tooling'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'complexity:small'
  - 'difficulty:low'
  - 'estimate:half-day'
milestone: m-4
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Backend/CasInMemoryBackend.cpp
  - src/CMakeLists.txt
priority: low
type: chore
ordinal: 170000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** The production binary includes a backend used by tests.

**Why.** This adds unused code to the production build.

**Goal.** Build the backend only for tests.

**Details.**

- `CA/Backend/CasInMemoryBackend.{h,cpp}` (228 + 490 lines) is linked into `dbms` by the directory glob at `src/CMakeLists.txt:138`, with no production construction site and no registry entry; production files mention it only in comments (`CasBackend.h:205`, `CasGcShardPlan.h:81`, `CasPlainObjects.cpp:67`).
  Its users are gtests (`gtest_cas_backend.cpp`, `cas_test_helpers.h`, `gtest_ca_wiring.cpp`).
  Dead weight and an audit smell, no behaviour.
- Provenance: BACKLOG/operability-and-introspection.md#in-memory-backend-ships-unused (opus review M10); verified 2026-09-26 against dd0ed2f263a and 0dbbd797792.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The backend builds only into the unit-test target, and the `CAS*` gtest gate passes
- [ ] #2 `libdbms.a` has no `CasInMemoryBackend` member, and the `clickhouse` binary defines no `InMemoryBackend` symbol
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
First recorded: 2026-08-22 (8b9cd77b94e, by 'in-memory-backend-ships-unused')

2026-12-01: done in the stabilization branch work/antalya-26.8/cas-stabilization-small-clean, commit 352cac24018d; not pushed yet. Spec and reviews: tmp/stab/batch-03/.

The change is in draft pull request https://github.com/Altinity/ClickHouse/pull/3167 as commit `7b46dd097931` (source commit `8e9a2c79d8c0` on the local branch `work/antalya-26.8/cas-stabilization-small-2` never reached `antalya-26.8`). Set Done when that pull request merges.

2026-12-19: the history of pull request 3167 was rebuilt into 41 commits (head `0154d3bbd588`); the commit hash above no longer exists on the branch. The change itself is unchanged: find it in the pull request by its subject.

2026-12-22: pull request https://github.com/Altinity/ClickHouse/pull/3167 merged into `antalya-26.8` as `6501593e0a74` (2026-12-22 06:24 UTC). Done.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: Backend/CasInMemoryBackend.{h,cpp} still sit under ContentAddressed/Backend/ and src/CMakeLists.txt uses add_headers_and_sources(dbms ...) directory globs for Disks/DiskObjectStorage/MetadataStorages/*. Changes: none. Pointers stale: src/CMakeLists.txt:138 glob line not matched exactly; CA subtree is globbed from a parent entry. Would settle it: the exact add_headers_and_sources line that globs ContentAddressed/Backend into dbms.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: XS -> S (label updated). Estimate: 1.5–3 h + build/CI.
Assessment: size XS -> S, estimate 1.5–3 h (bucket half-day), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Move the backend fixture into the unit-test build and verify both target membership and the resulting symbols.
Finding: Explicit backend glob compiles the fake into dbms. Move it to tests and add it explicitly to unit_tests_dbms.
Remaining work: Move the pair to `src/Disks/tests`, update the includes and the module layout list, and explicitly list the helper source on `unit_tests_dbms` inside the existing `ENABLE_TESTS` block. Keep the move mechanical and keep backend behavior, fault hooks, request ordering and formats unchanged. Existing `CASInMemory`, `CASInMemoryFaults` and the rest of the CAS gate cover behavior.
Links: No required predecessors or named dependents. Suitable as one build-only stabilization commit.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-131
---
<!-- COMMENTS:END -->
