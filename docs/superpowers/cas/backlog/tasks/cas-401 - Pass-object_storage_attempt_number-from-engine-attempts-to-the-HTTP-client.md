---
id: CAS-401
title: Pass object_storage_attempt_number from engine attempts to the HTTP client
status: To Do
assignee: []
created_date: '2026-10-15 11:41'
updated_date: '2026-11-22 01:01'
labels:
  - 'area:observability'
  - 'area:backend'
  - 'origin:review'
  - 'impact:operability'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:2-3d'
dependencies: []
priority: low
ordinal: 499000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
`object_storage_attempt_number` is not passed, so every engine attempt in `ensureBlobPresent` looks like attempt 1 to the HTTP client.

Source: review of https://github.com/Altinity/ClickHouse/pull/2555 (tmp/pr2555/REPORT.md).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Engine attempt n reaches the HTTP client as attempt n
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
author: grooming-20261121
created: 2026-11-21 08:25
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: cas-pr1: Backend/CasObjectStorageBackend.cpp:623 and :841 pass object_storage_attempt_number for backend requests, but Pool/CasPartWriteTxn.cpp (home of ensureBlobPresent) has no attempt_number / attempt_no reference. Changes: impact:operability. Would settle it: Not traced whether the blob PUT in ensureBlobPresent goes through a backend call that already receives the engine attempt (the :841 path would then cover it)..
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 8–12 h + CI.
Assessment: size S -> M, estimate 8–12 h (bucket 2-3d), complexity medium, risk low -> medium, certainty high.
Recommendation: schedule: Carry the outer publication ordinal to each destination-creating S3 request and verify it with dropped-response tests.
Finding: The outer blob ordinal is dropped. The inner loop restarts at 1, and multipart completion and copy do not serialize a seed.
Remaining work: Add a one-based publication ordinal to `BlobPublishRequest`, defaulting to 1 for one-off calls, and pass `attempt + 1` from `ensureBlobPresent`. Set the seed in `blobPublicationWriteSettings` and carry it through S3 PUT, multipart completion, and the native copy helpers for both single copy and multipart completion. Keep setup, part retries, control-plane numbering and retry strategy independent.
Links: CAS-361 supplied the creation client and the end-to-end fixtures. CAS-398 governs adaptive timeouts on control-plane clones and can proceed independently. CAS-399 shares the S3 copy entry points. No hard dependency or unblocker identified.
Owner questions: 1. Should the acceptance criterion cover creation verbs only, as the review origin implies, or also show the outer publication number separately on HEAD, intent reads and multipart part requests?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-401
---
<!-- COMMENTS:END -->
