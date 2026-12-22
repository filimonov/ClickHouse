---
id: CAS-206
title: Test three CAS request error classifications
status: Done
assignee: []
created_date: '2026-09-04'
updated_date: '2026-12-22 12:04'
labels:
  - 'user-impact:none'
  - 'area:testing'
  - 'area:backend'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:review'
  - 'impact:wrong-result'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:1d'
milestone: m-8
dependencies: []
references:
  - src/Disks/tests/gtest_cas_requests.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Backend/CasRequests.cpp
priority: low
type: task
ordinal: 263000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Add tests for three request error classifications.

**Why.** The current tests do not directly pin each named classification.

**Goal.** Make each classification fail a focused test if its behavior changes.

**Details.**
- Left by the deletion of `gtest_cas_request_control.cpp`.
  Each shares its path with a tested sibling, so none is a live risk, but none is pinned:
  1. no write-path twin of `CASRequests.AnUnmodeledStoreErrorOnAReadIsReissuedNotSurfaced` (`T/gtest_cas_requests.cpp:2018`) shows an unmodeled or `SlowDown` `S3Exception` falling to ambiguity, not `Refused`; 2. `EntityTooLarge` is not tested by name (`isEntityTooLargeError` in the refusal chain at `CA/Backend/CasRequests.cpp:240`;
  siblings `MalformedXML`/`AccessDenied` are); 3. `makeCasWriteRetryLaterExceptionPtr` (`CA/Backend/CasRequests.h:89`) has its event count pinned in `gtest_cas_part_write.cpp`; its code and message are not pinned against `throwCasWriteRetryLater` (`:83`).

- Provenance: BACKLOG/testing-and-ci.md#request-control-classification-gaps;
  verified 2026-09-26 against 8b87aa15d21.

- Current correction: separate bulk-delete tests now cover `EntityTooLarge` by name (`gtest_cas_s3_bulk_delete_fallback.cpp:469-505`);
  they do not establish this request-classification test.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Three new tests next to their siblings in `gtest_cas_requests.cpp`, the third next to `CASWriteResult.OrThrowMapsEveryAlternative`
- [ ] #2 Each test fails when its classification is changed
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
First recorded: 2026-09-04 (229f9e617e8, by 'request-control-classification-gaps')

2026-12-01: reworded description item 3 (event count is already pinned in `gtest_cas_part_write.cpp`); criteria unchanged.

2026-12-01: done in the stabilization branch work/antalya-26.8/cas-stabilization-small-clean, commit 6306b4263995; not pushed yet. Spec and reviews: tmp/stab/batch-03/.

The change is in draft pull request https://github.com/Altinity/ClickHouse/pull/3167 as commit `6701bc90511e` (source commit `be8f14b910e3` on the local branch `work/antalya-26.8/cas-stabilization-small-2` never reached `antalya-26.8`). Set Done when that pull request merges.

2026-12-19: the history of pull request 3167 was rebuilt into 41 commits (head `0154d3bbd588`); the commit hash above no longer exists on the branch. The change itself is unchanged: find it in the pull request by its subject.

2026-12-22: pull request https://github.com/Altinity/ClickHouse/pull/3167 merged into `antalya-26.8` as `6501593e0a74` (2026-12-22 06:24 UTC). Done.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:24
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: cas-pr1 src/Disks/tests: makeCasWriteRetryLaterExceptionPtr has no hit in any gtest (item 3 open). EntityTooLarge now appears in gtest_cas_s3_bulk_delete_fallback.cpp:469-486 (a bulk-delete refusal test), so item 2 may be partly met; the request-refusal-chain test in gtest_cas_requests.cpp was not shown to exist.. Changes: impact:wrong-result. Pointers stale: gtest_cas_requests.cpp:2018 and CasRequests.cpp:240 line cites not rechecked.. Would settle it: Whether gtest_cas_requests.cpp pins EntityTooLarge through the CasRequests refusal chain and has the write-path unmodeled-error twin (items 1-2)..
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 3–5 h + gates.
Assessment: size S, estimate 3–5 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Add three test-only pins at the request engine's public entry points.
Finding: All three pins remain open. Bulk delete preserves the size error name, while the write-engine refusal is untested.
Remaining work: Add three tests in `src/Disks/tests/gtest_cas_requests.cpp`. Next to the read twin, inject the same `UNKNOWN` / `SomeVendorCode` in a fresh `CountingBackend` write. With the fake clock, assert that `create` performs one exact GET before resending, commits on the second send, performs zero refreshes and records one pause. The existing before-write hook runs after the armed failure throws on the first send, so it can check ordering on the resend.
Links: No prerequisites or unblockers. CAS-248 can share the helper-classification fixture when adding counters. CAS-250 concerns a different multipart copy path, and CAS-325's completed sentinel deadline fix is separate.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-206
---
<!-- COMMENTS:END -->
