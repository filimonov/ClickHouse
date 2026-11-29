---
id: CAS-396
title: "Measure slow multipart completion on RustFS and MinIO"
status: To Do
assignee: []
created_date: '2026-10-15 11:41'
updated_date: '2026-11-27 00:30'
labels:
  - 'user-impact:none'
  - 'area:write-path'
  - 'area:backend'
  - 'needs:measurement'
  - 'origin:review'
  - 'risk:low'
  - 'confidence:plausible'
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
priority: medium
type: task
ordinal: 494000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Measure slow completion of large multipart uploads on RustFS and MinIO.

**Why.** A slow store may delay an insert or make it fail.

**Goal.** Record the outcome and tail latency for completion taking more than 30 s.

**Details.**
- `CompleteMultipartUpload` uses the single-attempt creation client. Previously, retry followed by `NoSuchUpload` and `HEAD` could recover a slow completion.
- The old review predicted up to 8 full reuploads and a retryable error. A landed body can now be adopted on the next pass, so full reuploads are not guaranteed.
- The old review assumed disk `request_timeout_ms` of 30 s. It predicted about 3 stalled attempts would exhaust a 90 s window before the cap of 8. That shared window is gone; each request has its own window.
- `ensureBlobPresent` in `CasPartWriteTxn.cpp` limits publications to 8. Measure current tail latency and outcome.
- Source: review of https://github.com/Altinity/ClickHouse/pull/2555 (`tmp/pr2555/REPORT.md`).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A large-blob Complete slower than 30 s is measured on RustFS and MinIO; outcome and tail latency recorded in the task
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
2026-11-27: PR https://github.com/Altinity/ClickHouse/pull/2970: no window bounds the blob loop any more. `PartWriteTxn::ensureBlobPresent` is capped at `max_publication_attempts` (8) publications, each one `Retry::once()` request with its own window and a `Retry::backoff` pause between them; "about 3 stalled attempts exhaust the 90 s window before the cap of 8" no longer applies. A killed query ends the upload before the next publication with the previous publication's error. AC1 is unchanged.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:24
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: the publication retry loop with per-attempt logging still exists (Pool/CasPartWriteTxn.cpp:114-122); the task has no recorded measurement and no later note. Changes: risk set to low; confidence set to plausible; type unset -> task: a measurement run, no type was set. Links: related CAS-397 (90 s window around the same publish). Would settle it: a run of a large-blob Complete slower than 30 s on RustFS and MinIO with outcome and tail latency (AC1).
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged: The provider measurement is still open. The window and the predicted re-upload behavior need correction.
Size: S -> M (label updated). Estimate: 6–10 h + run time.
Assessment: size S -> M, estimate 6–10 h (bucket 2-3d), complexity medium, risk low, certainty high.
Recommendation: schedule: Run a two-provider multipart transport experiment and record store latency, client outcome, and the cost of CAS reconciliation separately.
Finding: No provider tail measurement found. HEAD defaults to 120 s, and a landed Complete may be adopted without re-upload.
Remaining work: AC1 needs actual provider measurements. Use an isolated RustFS CAS disk for the transaction path and a standalone S3 blob transport fixture for MinIO unless the exact MinIO version passes the Native CAS capability probe. The existing soak assumes RustFS and records why its MinIO was excluded (`utils/ca-soak/scenarios/ASSUMPTIONS.md:9–16`).
Links: CAS-361 shipped the creation split. CAS-397 can use the same instrumentation for occupied iteration time. CAS-343/CAS-486 cover deadline behavior.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-396
---
<!-- COMMENTS:END -->
