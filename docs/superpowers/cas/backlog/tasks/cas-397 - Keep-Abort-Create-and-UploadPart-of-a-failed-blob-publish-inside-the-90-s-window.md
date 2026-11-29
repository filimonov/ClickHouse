---
id: CAS-397
title: "Bound or document multipart work during store failures"
status: To Do
assignee: []
created_date: '2026-10-15 11:41'
updated_date: '2026-11-27 00:30'
labels:
  - 'user-impact:medium'
  - 'area:write-path'
  - 'area:backend'
  - 'complexity:medium'
  - 'risk:medium'
  - 'origin:review'
  - 'confidence:plausible'
  - 'impact:availability'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'difficulty:high'
  - 'estimate:half-day'
dependencies: []
priority: medium
type: bug
ordinal: 495000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A failing object store can keep a blob publication busy for a long time.

**Example.** Multipart creation, part upload, or cleanup may retry during a store outage.

**Goal.** Measure or bound the remaining delay, or document it for operators.

**Details.**
- The old review found that `AbortMultipartUpload`, `CreateMultipartUpload` and `UploadPart` used an SDK client with about 500 retries. It predicted tens of minutes for one `ensureBlobPresent` iteration in an S3 brown-out.
- The former 90 s shared window is gone. Requests now have individual windows, and the loop permits 8 publications.
- Query cancellation and shutdown now cut blob uploads within seconds. Measure any remaining cleanup delay; the older note that a stop cannot interrupt an in-flight publication is stale.
- Source: review of https://github.com/Altinity/ClickHouse/pull/2555 (`tmp/pr2555/REPORT.md`).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A brown-out test or analysis shows an engine iteration is bounded, or the residual is documented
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
2026-11-27: PR https://github.com/Altinity/ClickHouse/pull/2970: the loop has no shared window to stay inside. `PartWriteTxn::ensureBlobPresent` runs at most 8 publications, each one `Retry::once()` request; the `AbortMultipartUpload`, `CreateMultipartUpload` and `UploadPart` retries inside the S3 client are still bounded by nothing in CAS, and a stop does not interrupt a publication in flight. The residual to document is one whole publication call with its cleanup, times 8.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:25
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: CAS publish uses a single-attempt client only for some calls (ContentAddressedMetadataStorage.cpp:849 single_attempt_control_plane, CasPartWriteTxn.cpp:335 asSingleAttempt); nothing found that bounds Abort/Create/UploadPart (IO/S3/Client.h:221 abort uses the ordinary client); no brown-out test or note. Changes: confidence set to plausible; impact:availability; type unset -> bug: unbounded block outside the 90 s window under a brown-out; no type was set. Links: related CAS-396. Would settle it: which client and retry budget the blob multipart Abort/Create/UploadPart actually use on the failure path, shown by a brown-out test (AC1).
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: M (unchanged). Estimate: 2–4 h docs or 3–5 d hardening.
Assessment: size M, estimate 2–4 h (bucket half-day), complexity high, risk medium, certainty high.
Recommendation: schedule: Document the existing availability limit now and use the transport deadline work to enforce a shared bound if the owner wants one.
Finding: Create, parts and synchronous abort share the retrying client. The CAS window stops new iterations only.
Remaining work: AC1 permits documenting the residual. Update the configuration and backend sections to say the window limits further CAS admissions, and name multipart subrequests, outstanding part completion and synchronous abort as ways one iteration can run past it. Add a brown-out counting-server case against streaming and native copy with a deliberately short test budget.
Links: CAS-396 shares measurement infrastructure. CAS-361 deliberately preserved non-creating retries. CAS-343 and its CAS-486 multipart case supply the common transport work if enforcing a deadline. CAS-119 covers bucket lifecycle guidance.
Owner questions: 1. Is documenting the overrun sufficient for this release, or should the upload iteration and synchronous cleanup both be held to the configured window?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-397
---
<!-- COMMENTS:END -->
