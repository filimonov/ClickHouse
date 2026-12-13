---
id: CAS-631
title: Show the class of a store error in the CAS request metrics
status: To Do
assignee: []
created_date: '2026-12-13 21:02'
updated_date: '2026-12-13 21:12'
labels:
  - 'area:observability'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:review'
dependencies: []
priority: medium
type: enhancement
ordinal: 732000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
The metric `cas_requests_total{object, request, outcome}` has one `outcome="error"` for every failure: timeout, connect failure, access refusal, throttling, 5xx. An operator sees that requests fail but not why, and an alert cannot tell an access refusal from a slow store. Today the cause is read from `system.errors` on one server; the server-wide events `S3ReadRequestsErrors`, `S3WriteRequestsErrors`, `S3ReadRequestsThrottling`, `S3WriteRequestsThrottling` are not split by CAS object and include other S3 disks.

Proposed form (not agreed; the owner is not sure this shape is the right one): a separate family `cas_request_errors_total{object, request, class}` with classes timeout, connect, access, throttle, server, other. Existing series stay unchanged. Errors are counted in one place, `countingErrors` in `Backend/CasInstrumentedBackend.cpp`; classifiers exist in `Backend/CasRequests.cpp` (`isRefreshableCredentialError`, `isAccessRefusal`, `isAuthoritativeAbsence`). Estimated 80 lines plus a unit test.

Open points before any code:
- Is a labelled family the right shape at all? The exporter of the Kubernetes operator does not publish labelled CAS families, so users of that format get nothing; profile events per class would reach both formats.
- The classifier must be checked on a real cloud store and on GCS, not only on a local emulator: every unmodelled error falls into `other` (`S3Errors::UNKNOWN`).
- Rejected forms: splitting `outcome` into `error_*` values (breaks every existing `outcome="error"` expression) and adding an `error_class` label to the existing family (changes the identity of every series).
- Whether the error-ratio panels and rules of the observability PR already answer the operator question well enough.

Source: observability signal evaluation, 2026-12-13, discussion question 7; options text in `tmp/obs-eval/discuss/OPTIONS-32662ea5b86b.md` section 6 (tree `32662ea5b86b`).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The shape is decided: labelled family, per-class profile events, or not needed
- [ ] #2 If built: every class is exercised by a test, and the classifier is checked on a real S3 store
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: Claude
created: 2026-12-13 21:12
---
Owner, 2026-12-13: nothing in the observability PR; do this afterwards, in the proposed form (separate labelled family), without particular doubts. The sentence in the description that says the owner is not sure about the shape was a misattribution: that remark was about CAS-632.
---
<!-- COMMENTS:END -->
