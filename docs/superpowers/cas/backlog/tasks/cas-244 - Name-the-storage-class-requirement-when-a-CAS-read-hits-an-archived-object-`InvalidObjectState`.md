---
id: CAS-244
title: Explain archived-object errors on CAS reads
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-11-30 21:20'
labels:
  - 'user-impact:low'
  - 'area:backend'
  - 'area:observability'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - 'impact:operability'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'estimate:1d'
  - 'stab-20261201:skipped'
milestone: m-7
dependencies:
  - CAS-243
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Backend/CasObjectStorageBackend.cpp
documentation:
  - docs/en/antalya/cas/bucket-requirements.md
priority: low
type: enhancement
ordinal: 309000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A read of an archived object fails without explaining the CAS storage-class requirement.

**Example.** An object in Glacier can return `InvalidObjectState` through an `S3Exception`.

**Goal.** Explain that CAS objects must remain directly readable and keep the read fail-closed.

**Details.**
- A blob moved to Glacier fails with a raw `S3Exception`: `isObjectNotFound` (`CA/Backend/CasObjectStorageBackend.cpp:339-346`) classifies only `NO_SUCH_KEY` / `RESOURCE_NOT_FOUND` / `NoSuchKey`, and `InvalidObjectState` appears nowhere in `src/`.
- It fails closed, so this is diagnosability, not correctness.
- Name the requirement in the error (objects must stay in a directly readable storage class) and point at `bucket-requirements.md`.
- No restore-and-retry path is wanted.
- Provenance: BACKLOG/docs-and-cleanup.md#bucket-requirements-lifecycle-worm-glacier (Glacier half, 2031-triage CAS-012); verified 2026-09-26 against 6eb16e1cc56 and 8d62c314ec1.
- Normal SQL reads can bypass the CAS backend. Inspect the shared `ReadBufferFromS3::sendRequest` failure boundary as well.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A CAS read of an object answering `InvalidObjectState` throws an error naming the storage-class requirement
- [ ] #2 A unit test injects `InvalidObjectState` and asserts the message; the read still fails closed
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

Identifier trace: the earliest docs mention of `NoSuchKey` is 2026-06-06 (4df7956ec79); the finding itself has no record before this migration, so the creation date stays 2026-09-26.

2026-12-01, stabilization: not taken as a small fix. The change is in the shared upstream S3 read path and its test fixture is not verified. Evidence: tmp/stab/batch-01/DOSSIER-B.md.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: grep InvalidObjectState over cas-pr1 src and docs/en/antalya returns nothing; no handling or message exists. Changes: impact:operability. Pointers stale: CasObjectStorageBackend.cpp:339-346 not re-checked.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 5–8 h + gates.
Assessment: size S, estimate 5–8 h (bucket 1d), complexity medium, risk low, certainty high.
Recommendation: stabilization PR: Add the exact-error diagnostic at the common S3 GET boundary and land the bucket-policy wording with CAS-243.
Finding: Normal SQL bypasses the CAS backend. Preserve the S3 error identity at lazy range GETs and keep both retry loops from masking it.
Remaining work: At the common `ReadBufferFromS3::sendRequest` failure seam, match exact XML name or modeled enum, preserve the `S3Exception` identity and provider context, and append that this GET needs a directly readable storage class. Keep the shared hint provider-neutral and place the CAS policy and operator link in `bucket-requirements.md` with CAS-243 (:54–58 already allows aborting incomplete multipart uploads).
Links: CAS-243 supplies the policy text and can land together. CAS-119 supplies the abort-only exception. CAS-240 overlaps the credential-classifier audit. No downstream blocker identified.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-244
---
<!-- COMMENTS:END -->
