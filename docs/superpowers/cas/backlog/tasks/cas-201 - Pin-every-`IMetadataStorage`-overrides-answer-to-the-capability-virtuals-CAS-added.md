---
id: CAS-201
title: Test metadata storage capability answers
status: To Do
assignee: []
created_date: '2026-08-04'
updated_date: '2026-11-22 01:00'
labels:
  - 'user-impact:none'
  - 'area:testing'
  - 'area:upstream'
  - 'confidence:plausible'
  - 'origin:review'
  - 'impact:wrong-result'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:2-3d'
milestone: m-4
dependencies: []
references:
  - src/Disks/DiskObjectStorage/MetadataStorages/IMetadataStorage.h
  - src/Disks/MetadataStorageWithPathWrapper.h
priority: low
type: task
ordinal: 258000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Check the capability answers of each metadata storage implementation.

**Why.** A wrapper that fails to forward an answer can change the write path without a test detecting it.

**Goal.** Check the answers for each implementation and wrapped CAS storage.

**Details.**
- CAS originally added capability virtuals with a `false` default to `IMetadataStorage` (`src/Disks/DiskObjectStorage/MetadataStorages/IMetadataStorage.h`): `tryCreateWriteBuffer` (`:125`), `transactionIsStagingOverlay` (`:331`), `supportsAtomicFileWrites` (`:335`), `supportsTransactionalMutableFiles` (`:377`).
  The earlier inventory listed seven classes that override the interface (Plain, ContentAddressed, Local, Cache, PlainRewritable, Web, `MetadataStorageWithPathWrapper`);
  only Local, Plain and PlainRewritable have gtest files.
  A wrapper that forgets to forward a capability silently changes MergeTree's write path for the wrapped disk.
  Pinning the answers is cheaper than unit-testing each override in full, which is upstream scope.

- Provenance: BACKLOG/testing-and-ci.md [imetadatastorage-override-coverage-gap], reframed from 'unit-test every override';
  verified 2026-09-26 against 8b87aa15d21.

- Current correction: `transactionIsStagingOverlay` was removed. `appliesOperationsEagerly` replaced it (`IMetadataStorage.h:340`);
  CAS returns true.
  The current interface also has a memory implementation (`MetadataStorageFromMemory.h:87`);
  re-inventory all implementations.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 One table-driven gtest asserts each override's answer to each CAS-added capability, including wrappers over a CA storage
- [ ] #2 Adding a new capability virtual without extending the table fails the test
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
First recorded: 2026-08-04 (f08734d17df, by 'imetadatastorage-override-coverage-gap')

2026-10-22, on `feature/cas-disk-transactions` @ 7a16106160c (19 commits on PR Altinity/ClickHouse#2579 head e612f2f6c94, antalya-26.8): `transactionIsStagingOverlay` is removed from `IMetadataStorage`; the series adds `appliesOperationsEagerly` (CAS answers true; MergeTree relies on it to commit after `finalize`). Update the virtual list in this task when it starts.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: cas-pr1 IMetadataStorage.h: transactionIsStagingOverlay is gone; appliesOperationsEagerly (:340) replaced it, as the task's 2026-10-22 note says. The table-driven capability test is not shown to exist.. Changes: impact:wrong-result. Pointers stale: Virtual list is out of date: transactionIsStagingOverlay removed, appliesOperationsEagerly added; line numbers :125/:331/:335/:377 moved.. Would settle it: Did not grep gtests for a per-override capability table..
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: Current interfaces split the hooks across storage and transaction, wrapper answers depend on their routing contract, and the gtest alone cannot enforce future inventory completeness.
Size: S -> M (label updated). Estimate: 6–9 h + 0.5–1 d guard.
Assessment: size S -> M, estimate 6–9 h (bucket 2-3d), complexity medium, risk low -> medium, certainty high.
Recommendation: rewrite the task: Specify the current capability and wrapper matrix, plus the scope of any automated inventory check.
Finding: Nine implementations, two interfaces and distinct wrapper policy. A runtime table cannot discover new defaulted virtuals.
Remaining work: Add `CASWiringCapability.MetadataAndTransactionMatrix` using real implementations through their base pointers. Exercise plain and CAS delegates for each wrapper, and memory as an eager non-CAS control. Use a valid writable CAS path for the non-null buffer check, and assert Web transaction refusal separately. Include `isContentAddressed` and both configured `allowsPackedParts` values where the wrapper expectations depend on them.
Links: CAS-129.1 owns positive encrypted-over-CAS behavior. CAS-112 covers earlier config refusal. CAS-200 can supply owned local fixtures. Matrix-only work is a stabilization candidate after expectations are agreed.
Owner questions: 1. Should AC2 require a source check that flags any new virtual in either interface for classification, or should this task require only named coverage for the current capability set?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-201
---
<!-- COMMENTS:END -->
