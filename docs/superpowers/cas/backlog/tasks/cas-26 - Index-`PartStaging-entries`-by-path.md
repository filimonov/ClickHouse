---
id: CAS-26
title: Reduce repeated path scans while staging a part
status: To Do
assignee: []
created_date: '2026-08-21'
updated_date: '2026-12-22 12:13'
labels:
  - 'user-impact:low'
  - 'area:write-path'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:defer'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:2-3d'
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/ContentAddressedTransaction.cpp
  - docs/superpowers/cas/2031-triage.md#cas-116
priority: low
type: chore
ordinal: 32000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Staging a part repeatedly scans its file list.

**Example.** A 3000-file part incurs single-digit milliseconds of path comparisons alongside 3000 blob PUTs.

**Goal.** Index entries by path while preserving manifest order.

**Details.**
- `PartStaging::entries` is a plain vector (`R/ContentAddressedTransaction.h:139`);
  every stage/move upserts with `std::erase_if` over it (`.cpp:766`, `:999`, `:1644`), O(F^2) path compares per part.
  Real but small: a 3000-file part costs single-digit ms of string compares against 3000 blob PUTs.
  Worth doing only if files per part grow by an order of magnitude.
- Provenance: BACKLOG/performance.md#staging-vector-quadratic-path-scans (2031-triage CAS-116).
  Verified 2026-09-26 against aefe80eba98 and 0dbbd797792.
- The source line numbers above are historical;
  see the current code cited in the review report.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Upserts are O(1) or O(log F) by path
- [ ] #2 Manifest entry order in the staged manifest is unchanged (existing gtests pass)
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
First recorded: 2026-08-21 (10bf7f7162f, by 'staging-vector-quadratic-path-scans')

2026-12-22: linked to the umbrella task CAS-654 (CAS disk transaction interface, hard to break across release lines).
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:26
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: ContentAddressedTransaction.h:147 `std::vector<Cas::ManifestEntry> entries`; ContentAddressedTransaction.cpp:257 still upserts with std::erase_if over it. Changes: none. Pointers stale: ContentAddressedTransaction.h:139 is :147; erase_if sites :766/:999/:1644 not re-checked (one seen at :257).
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: XS -> M (label updated). Estimate: 11–17 h + CI.
Assessment: size XS -> M, estimate 11–17 h (bucket 2-3d), complexity medium, risk low -> medium, certainty high.
Recommendation: defer: Profile wide staging and rename first, including mostly-inline workloads where blob upload costs are less dominant.
Finding: Exact-path scans remain in staging, moves and base merge. The encoder and digest already canonicalize output order.
Remaining work: Use a path-keyed ordered map of staged entry plus optional copy proof, with exact membership and updates in O(log F). Keep staged path and proof in the same record. Use prefix bounds and gather old keys before projection rekeying, retaining the whole-prefix collision rule. Materialize vectors at existing publish boundaries and use indexed membership when merging the committed base.
Links: No hard dependency. CAS-15 overlaps the committed-base merge but changes publication ordering and request counts. No known unblock. Keep this outside a stabilization PR.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-26
---
<!-- COMMENTS:END -->
