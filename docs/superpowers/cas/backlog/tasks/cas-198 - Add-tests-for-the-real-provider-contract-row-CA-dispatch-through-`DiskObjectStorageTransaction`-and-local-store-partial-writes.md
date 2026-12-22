---
id: CAS-198
title: Test provider contracts and CAS transaction wiring
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-12-22 12:13'
labels:
  - 'user-impact:none'
  - 'area:testing'
  - 'complexity:medium'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:review'
  - 'origin:2031-triage'
  - 'impact:wrong-result'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'estimate:1w'
milestone: m-8
dependencies: []
references:
  - src/Disks/tests/gtest_ca_wiring.cpp
  - src/Disks/DiskObjectStorage/DiskObjectStorageTransaction.cpp
  - src/Disks/DiskObjectStorage/ObjectStorages/Local/LocalObjectStorage.cpp
  - src/Disks/tests/gtest_cas_backend_contract.cpp
priority: medium
type: task
ordinal: 255000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Cover three gaps in the CAS test suite.

**Why.** The suite does not fully exercise provider behavior, transaction dispatch, or truncated local blobs.

**Goal.** Run the real-provider contract and add focused transaction and corrupt-body tests.

**Details.**
- Three of review 14's highest-risk gaps still have no test. 1.
  No contract row runs the backend contract suite against a real provider (`RealProvider`/`ProviderContract`: zero matches). 2.
  No gtest builds a `DiskObjectStorage` over CA metadata;
  the wiring tests call the metadata storage's `createTransaction`    directly (`T/gtest_ca_wiring.cpp:902`), so the dispatch and operation order of `DiskObjectStorageTransaction` on a CA disk is unpinned. 3.
  Historically, `LocalObjectStorage::writeObject` wrote in place with no temp-plus-rename (`src/Disks/DiskObjectStorage/ObjectStorages/Local/LocalObjectStorage.cpp:284-310`).    A concurrent reader or an interrupted write could see a partial body;
  the blob size check is what must refuse it, and nothing tests that.
  Already covered and not in scope: `Expect: 100-continue` (`IOTestAwsS3Client.ExpectContinueOnlyWhenThresholdPositive`) and the listing TOCTOU (`T/gtest_local_object_storage.cpp`).

- Provenance: BACKLOG/testing-and-ci.md [review-14-coverage-gaps];
  verified 2026-09-26 against 8b87aa15d21 (cas-gc-rebuild) and 8d62c314ec1 (altinity/antalya-26.6).
  The Expect sub-point was stale in the source.

- Current code stages conditional writes and renames them (`LocalObjectStorage.cpp:619`, `:471`).
  Unconditional writes still use the target path (`:632`).
  CAS local blob publication is atomic according to the 2026-11-22 deep study.
  A truncated-body adoption test remains useful.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The backend contract suite has a row that runs against a real S3-compatible store and is wired into an integration or soak lane
- [ ] #2 A gtest drives INSERT-shaped writes, rename and removal through `DiskObjectStorageTransaction` on a CA disk and asserts the CA transaction's publish order
- [ ] #3 A gtest shows a truncated local blob body is refused by the size check and never adopted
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
First recorded: 2026-09-26 (5245fbc7a76, by 'review-14-coverage-gaps')

2031-triage CAS-065: item 1 (no `Mode::Native` contract-suite row) is the audit's remaining residual. Its other half, a GCS-generation lane, is closed by `4c1916e1a89`: `tests/integration/test_cas_gcs` (24 tests against a fake GCS with disjoint generation and ETag domains, OAuth and HMAC disks), present on both branches.

2026-12-22: linked to the umbrella task CAS-654 (CAS disk transaction interface, hard to break across release lines).
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: cas-pr1 src/Disks/tests: grep for RealProvider|ProviderContract returns no gtest file (item 1); the only DiskObjectStorageTransaction mention in gtest_ca*/gtest_cas* is a comment at gtest_ca_wiring.cpp:932 (item 2).. Changes: impact:wrong-result. Would settle it: Item 3 (truncated local blob body refused by the size check) not searched..
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: M (unchanged). Estimate: 2.5–4.5 d.
Assessment: size M, estimate 2.5–4.5 d (bucket 1w), complexity medium, risk low, certainty high.
Recommendation: schedule: Add the two local regressions independently and give the shared RustFS contract cases an explicit lane.
Finding: Native provider row and disk wrapper test remain open. Local CAS publish is atomic, but corrupt-body adoption needs a test.
Remaining work: Supply a Native S3 factory for the existing parameterized contract and a RustFS-backed integration or soak invocation for it. Use a unique disposable prefix per case and explicitly scoped cleanup, with test failure on a missing configured endpoint or capability. Avoid counting the startup probe as the suite and exercise real observed current/stale tokens.
Links: The source audit's CAS-065 is an audit identifier in `docs/superpowers/cas/2031-triage.md:2786`. CAS-172/172.1 cover broader live GCS qualification. CAS-284.4 covers a future batch-delete capability, separate from this suite's single-key delete.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-198
---
<!-- COMMENTS:END -->
