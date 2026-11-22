---
id: CAS-188
title: >-
  Refuse or bound a CAS disk whose S3 client re-signs region redirects outside
  the CAS budget
status: To Do
assignee: []
created_date: '2026-07-13'
updated_date: '2026-11-22 01:00'
labels:
  - 'area:backend'
  - 'confidence:plausible'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:2-3d'
dependencies: []
references:
  - src/IO/S3/Client.cpp
  - src/IO/S3/PocoHTTPClient.cpp
  - R/Backend/CasRequests.cpp
priority: low
type: task
ordinal: 245000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Every CAS request runs through `CasRequests`/`CasOperation` with `Retry::standard()` (90 s budget); the old `CasRequestController` is gone.
The S3 client's redirect loop (`S3::Client::doRequest`, `src/IO/S3/Client.cpp:730-787`) re-issues a request up to `max_redirects` times outside that budget when `detect_region` is true.
`detect_region` holds for an AWS endpoint whose host names no region (`Client.cpp:334`, `PocoHTTPClient.cpp:198-200`), so a CAS disk can be `aws-global` by configuration today. No guard exists.

Provenance: BACKLOG/ref-protocol.md#ref-protocol-rev6 [timeout-retry RFC residuals]. The source's 'CAS disks are not aws-global today' is a configuration fact, not a code guarantee. Verified 2026-09-26 against b1c34d03479 and 0dbbd797792.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A CAS disk configured with a region-less AWS endpoint is either refused at mount with a message naming the fix, or its redirects count against the CAS request budget (test for the chosen behavior)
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
First recorded: 2026-07-13 (45a6c8ee2b6, by 'timeout-retry RFC residuals')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 Client.cpp:335 detect_region still set for AWS global endpoints and copied to clones (:356, max_redirects :359); grep detect_region under ContentAddressed/ finds no guard. Changes: none. Pointers stale: Client.cpp redirect-loop and detect_region lines moved (now :335, :396 vs task :334, :730-787).
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 1.5–2.5 d.
Assessment: size S -> M, estimate 1.5–2.5 d (bucket 2-3d), complexity medium, risk low -> medium, certainty high.
Recommendation: schedule: Require a resolved regional AWS configuration for writable CAS as an independent mitigation, with complete redirect and deadline enforcement tracked in CAS-343.
Finding: AWS SDK can re-sign despite SingleAttempt. Effective region validation needs a pre-I/O check and reload coverage.
Remaining work: For the narrow AC, validate effective provider and signing region from the already resolved S3 client via `tryGetS3StorageClient`, `getProviderType` and `getRegion`; avoid parsing host strings or rejecting a global-style AWS URL with a correct explicit region. Put the fail-closed check on writable Native open before bootstrap I/O, including the skip-access path, and cover writable admin entry points.
Links: CAS-343 AC3 owns the general deadline and remaining resend paths. CAS-486 shares it and adds the ETag multipart case. CAS-173 covers the controller entry points above this transport.
Owner questions: 1. Require explicit or inferred regional AWS configuration now, or keep auto-region compatibility until CAS-343 can bound it? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-188
---
<!-- COMMENTS:END -->
