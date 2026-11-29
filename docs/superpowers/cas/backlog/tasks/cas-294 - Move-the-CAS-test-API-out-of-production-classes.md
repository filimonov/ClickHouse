---
id: CAS-294
title: Move CAS test controls behind a test API
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-11-22 01:01'
labels:
  - 'user-impact:none'
  - 'area:testing'
  - 'area:tooling'
  - 'complexity:epic'
  - 'risk:medium'
  - 'confidence:solid'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'difficulty:high'
  - 'estimate:more'
milestone: m-4
dependencies: []
references:
  - src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasPool.h
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasRefLedger.h
priority: low
type: chore
ordinal: 368000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Move test controls out of the public production interfaces.

**Why.** Test hooks and operator settings are mixed in production classes.

**Goal.** Provide test-only access and typed configuration without changing behavior.

**Details.**
- Production CAS code carries 556 `ForTest`/`_for_test`/hook mentions at the 2026-09-26 audit (486 on antalya-26.6).
  Top files: `CA/Pool/CasPool.h` 99, `CA/Pool/CasRefLedger.h` 88, `CA/Pool/CasRefLedger.cpp` 75, `CA/Pool/CasPool.cpp` 66. `PoolConfig` (`CA/Pool/CasPool.h:50`) is one flat struct that mixes operator settings with test hooks (35 `std::function` members in `CasPool.h`);
  by-reference captures in those hooks caused the ASan failures CAS-224 still tracks.
  Target: a `CasTestControl` adapter reached from tests only, injectable `Clock`, `Sleeper`, `Executor` and `FaultInjector`, a test factory, and typed sub-configs instead of a flat `PoolConfig`.
  Move code, do not rewrite.
  Schedule with the splits CAS-233, CAS-234, CAS-235 to avoid moving the same code twice.
  Neighbours: CAS-131, CAS-205, CAS-224.

- Provenance: umbrella-roadmap.md section 5 bullet 'Test API out of production classes';
  filed 2026-09-26 (user decision).
  Verified 2026-09-26 against c16a2589f56 (cas-gc-rebuild) and 8d62c314ec1 (altinity/antalya-26.6).

- These counts are historical, not a current inventory.
  The 2026-11-22 deep study reports test access across 41 CAS files.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Production headers under `CA/` hold no `ForTest` members or hook `std::function`s outside the named seams
- [ ] #2 The `CAS*` gtest gate passes with the same test count before and after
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
First recorded: 2026-09-26 (filed during the Backlog.md migration; no earlier trace in docs/superpowers history)

Identifier trace: the earliest docs mention of `PoolConfig` is 2026-06-11 (99466809c92); the finding itself has no record before this migration, so the creation date stays 2026-09-26.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:24
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 Pool/CasPool.h has 131 and Pool/CasRefLedger.h 103 ForTest/_for_test mentions (task: 99 and 88); the test API is still inside the production headers.. Changes: none. Pointers stale: counts have grown since the task was written; 556 total is now higher..
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: XL (unchanged). Estimate: 12–18 d in slices.
Assessment: size XL, estimate 12–18 d (bucket more), complexity high, risk medium, certainty high.
Recommendation: schedule: Split accessors, injected dependencies and component configuration into independently verifiable migrations.
Finding: Test access spans 41 CAS files. Existing typed projections and GC friend access are usable starting points.
Remaining work: First inventory each callable and accessor by component, production consumers, ownership and exact call boundary. Move read-only and fixture setup access to per-component test friends under `src/Disks/tests`, following the GC precedent. Then give clock, retry/observation waits, worker launch and phase faults explicit injection points, with separately owned fixture state where work can outlive the initiating frame.
Links: CAS-224 owns the escaping-capture audit and should go first. Coordinate ledger work with CAS-234, GC with CAS-233 and remaining pool extraction with CAS-235. CAS-131 can move the fake backend independently.
Owner questions: 1. Should the acceptance rule allow named private injection seams in production code with test-only configuration and access, or require compiling all fault injection out of production targets?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-294
---
<!-- COMMENTS:END -->
