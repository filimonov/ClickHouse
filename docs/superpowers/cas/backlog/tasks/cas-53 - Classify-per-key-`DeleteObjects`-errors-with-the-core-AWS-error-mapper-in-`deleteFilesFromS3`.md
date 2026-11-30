---
id: CAS-53
title: Classify S3 batch-delete errors correctly
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-11-30 21:20'
labels:
  - 'user-impact:low'
  - 'area:upstream'
  - 'risk:low'
  - 'touches:upstream-code'
  - 'confidence:solid'
  - 'origin:review'
  - 'upstream:not-found'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'complexity:small'
  - 'difficulty:low'
  - 'estimate:1d'
  - 'stab-20261201:skipped'
milestone: m-5
dependencies: []
references:
  - src/IO/S3/deleteFileFromS3.cpp
  - src/Disks/DiskObjectStorage/ObjectStorages/S3/S3ObjectStorage.cpp
priority: low
type: upstream
ordinal: 63000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** The generic S3 batch-delete path misclassifies some per-key errors.

**Example.** An `AccessDenied` response is classified as `UNKNOWN`.

**Goal.** Use the AWS core mapper when the S3 mapper does not recognize a code.

**Details.**

- `src/IO/S3/deleteFileFromS3.cpp:201` maps each per-key error of a `DeleteObjects` reply with `S3ErrorMapper::GetErrorForName` alone.
  That mapper knows only S3-specific names, so a service-wide name such as `AccessDenied` comes back `UNKNOWN`.
  Message and code text are right; only the `S3Errors` enum callers may match on is wrong.
  The CAS path already does the two-step lookup (S3 mapper, then `Aws::Client::CoreErrorsMapper`, the order `S3ErrorMarshaller::Marshall` uses) in `src/Disks/DiskObjectStorage/ObjectStorages/S3/S3ObjectStorage.cpp:152-162`.
  The generic path is shared upstream code: a separate small PR.
- Provenance: BACKLOG/operability-and-introspection.md#delete-files-from-s3-generic-error-classification (found 2026-09-08); verified 2026-09-26 against 59494ebf366 (cas-gc-rebuild) and 0dbbd797792 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A `DeleteObjects` per-key `AccessDenied` error is classified as `ACCESS_DENIED`, not `UNKNOWN`, on the generic path
- [ ] #2 The fix ships as its own upstream pull request with a test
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
First recorded: 2026-09-26 (2b987d9c55e, by 'delete-files-from-s3-generic-error-classification')

2026-12-01, stabilization: not taken as a small fix. Its acceptance criteria require its own upstream pull request (the fix itself is about 7 lines). Evidence: tmp/stab/batch-01/DOSSIER-C.md.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: src/IO/S3/deleteFileFromS3.cpp:203 still maps per-key errors with S3ErrorMapper::GetErrorForName only; upstream master has the same single-mapper call (deleteFileFromS3.cpp:294), no CoreErrorsMapper. Changes: none. Pointers stale: deleteFileFromS3.cpp:201 is now :203. Upstream: not-found.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: XS -> S (label updated). Estimate: 3–5 h + upstream CI.
Assessment: size XS -> S, estimate 3–5 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: schedule: Submit a standalone upstream mapper fix with a regression that calls the generic batch-delete entry point.
Finding: Generic batch delete throws UNKNOWN for AccessDenied. CAS already maps it, and the local upstream loop still needs the fix.
Remaining work: Add the Core lookup only when the S3 lookup yields `UNKNOWN`, then apply the existing absence and throw logic to the result. Match SDK order and keep unrecognized provider codes as `UNKNOWN` with message and key intact. Add a generic gtest using the existing upstream `MockS3::Client` in `src/IO/tests/gtest_writebuffer_s3.cpp:268–324` with an SDK `DeleteObjects` result override. Use at least two keys and a batch size of two or more.
Links: No prerequisite or unblocker. CAS-284.1 overlaps per-key parsing but needs conditional outcomes and is independent. Keep this as a standalone upstream PR and port the result through normal branch intake.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-53
---
<!-- COMMENTS:END -->
