---
id: CAS-399
title: 'Reject unsupported single-attempt object creation'
status: To Do
assignee: []
created_date: '2026-10-15 11:41'
updated_date: '2026-11-22 01:01'
labels:
  - 'user-impact:none'
  - 'area:backend'
  - 'area:upstream'
  - 'touches:upstream-code'
  - 'risk:low'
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
  - 'estimate:2-3d'
dependencies: []
priority: low
ordinal: 497000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Some object storage paths silently ignore the single-attempt creation flag.

**Why.** A future non-S3 caller can receive a retry despite requesting one attempt.

**Goal.** Enforce the flag or reject unsupported operations.

**Details.**
- The earlier claim that `copyObjectToAnotherObjectStorage` ignores the creation flag and unexpected-write retry override is stale for S3. The 2026-10-24 note below records the S3 fix. Non-S3 object storages ignore the flag silently, and the mount check covers only the retry profile. This is a trap for future callers. Honour the flag or fail loudly with `BAD_ARGUMENTS` or `NOT_IMPLEMENTED`.

- Source: review of https://github.com/Altinity/ClickHouse/pull/2555 (tmp/pr2555/REPORT.md).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A caller passing the flag to an unsupported path gets an error, with a test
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
2026-10-24: half landed in https://github.com/Altinity/ClickHouse/pull/2555 (fc72b78e78d, merged 2026-10-17): `S3ObjectStorage::copyObjectToAnotherObjectStorage` applies the unexpected-write retry override and the single-attempt creation client, requires `NativeOnly` like `copyObject`, and rejects a non-S3 destination under the flag with `NOT_IMPLEMENTED`; test in `gtest_s3_object_creation_requests.cpp`. Remaining: non-S3 object storages (`AzureObjectStorage`, local, web, wrappers) still ignore `object_storage_single_attempt_object_creation` in their own `writeObject`/`copyObject`, and the CAS mount check (`checkConditionalWriteSingleAttemptSupport`) still keys on `supportsRetryProfile` only. Reachable today only outside CAS Native mode, which refuses non-S3 at mount.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: cas-pr1: object_storage_single_attempt_object_creation is referenced only in ObjectStorages/S3/S3ObjectStorage.cpp, so non-S3 storages still ignore it, matching the 2026-10-24 note (remaining scope). Changes: impact:operability. Would settle it: fc72b78e78d (the S3 half) is not an ancestor of the checked branch; whether the S3 half is in this code was not verified, and the mount check checkConditionalWriteSingleAttemptSupport was not re-read.
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 7–10 h + CI.
Assessment: size S -> M, estimate 7–10 h (bucket 2-3d), complexity medium, risk low, certainty high.
Recommendation: schedule: Enforce the creation flag at unsupported entry points before opening a source or destination, and declare the independent capability at writable Native mount admission.
Finding: Both lines have the S3 cross-copy fix. Other writers still ignore the flag, and mount admission checks only the control profile.
Remaining work: Add fail-closed guards to writable non-S3 implementations and the generic cross-storage copy path, with cached delegation preserving the supported contract. Add an explicit creation capability alongside the retry profile at Native writable admission. Keep native-copy availability separate because streaming publication also uses the flag.
Links: CAS-361 provided the flag and the S3 fix. CAS-300 shares the copy API for backup payload transfer and needs ordinary copy behavior preserved. No hard dependency or unblocker identified.
Owner questions: 1. Which lines should get the new guards and capability declaration, active 26.8 only or both Antalya releases?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-399
---
<!-- COMMENTS:END -->
