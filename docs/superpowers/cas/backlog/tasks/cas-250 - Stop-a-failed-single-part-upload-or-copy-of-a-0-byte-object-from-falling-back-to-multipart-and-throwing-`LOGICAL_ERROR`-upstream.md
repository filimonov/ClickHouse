---
id: CAS-250
title: "Preserve the real error for failed empty-object uploads"
status: To Do
assignee: []
created_date: '2026-09-03'
updated_date: '2026-11-22 10:07'
labels:
  - 'user-impact:low'
  - 'area:upstream'
  - 'area:backend'
  - 'complexity:small'
  - 'touches:upstream-code'
  - 'confidence:solid'
  - 'origin:issue'
  - 'upstream:not-found'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'risk:medium'
  - 'estimate:1d'
  - '26.6:out-by-freeze'
milestone: m-5
dependencies: []
references:
  - src/IO/S3/copyS3File.cpp
  - src/IO/AzureBlobStorage/copyAzureBlobStorageFile.cpp
  - 'https://github.com/Altinity/clickhouse-regression/actions/runs/33560831028'
priority: medium
type: upstream
ordinal: 315000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A failed upload or copy of an empty object can report an unrelated logical exception.

**Example.** An `ATTACH PARTITION FROM` run hit this path in regression run 33560831028.

**Goal.** Return a useful error or safely handle the empty object without attempting multipart upload.

**Details.**
- The fallback paths remain in `src/IO/S3/copyS3File.cpp:470-492,710-812`; the Azure path also needs review.

- Historical report: `src/IO/S3/copyS3File.cpp:526` and `:751` call `performMultipartUpload` / `performMultipartUploadCopy` after `EntityTooLarge`, `InvalidRequest`, `InvalidArgument`, `AccessDenied` or a GCS-rewrite hint without re-checking the size.
  A 0-byte object always takes the single-shot path, so its fallback reaches `calculatePartSize(0)` and throws "Chosen multipart upload for an empty file.
  This must not happen" (`:328`, `LOGICAL_ERROR`: an exception in release, an abort in debug and sanitizer builds).
  Same class in `src/IO/AzureBlobStorage/copyAzureBlobStorageFile.cpp:114`.
  Seen once in clickhouse-regression run 33560831028 on `ATTACH PARTITION FROM`.
  Generic code: identical on both branches, and upstream/master (`f614faa054d`) still falls back unconditionally. Decide the empty-object behavior (plain `PutObject` of an empty body, or an error naming the real cause) and fix it upstream, not under a CAS commit.
  No matching upstream issue was found.

- Historical report: Provenance: BACKLOG/issue-2310.md#open-items [s3-empty-file-multipart-retry]; verified 2026-09-26 against 6eb16e1cc56, 8d62c314ec1 and upstream/master f614faa054d.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 An upstream issue or pull request exists for the S3 and Azure paths
- [ ] #2 A failed single-part upload of a 0-byte object ends in the chosen behavior, never `LOGICAL_ERROR`, covered by a test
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
First recorded: 2026-09-03 (840b86dd228, by 's3-empty-file-multipart-retry')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:25
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: src/IO/S3/copyS3File.cpp:351 still throws the empty-file LOGICAL_ERROR and the fallbacks call performMultipartUpload unconditionally (:515, :537); upstream master has the same (copyS3File.cpp:368, :515, :537); no upstream PR found. Changes: none. Pointers stale: copyS3File.cpp:328, :526, :751 have moved (:351, :515/:537, :898). Upstream: not-found.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: upstream already fixed both providers; the Antalya ports and native-only regression remain.
Size: S (unchanged). Estimate: 4.5–7.5 h + CI.
Assessment: size S, estimate 4.5–7.5 h (bucket 1d), complexity low, risk low -> medium, certainty high.
Recommendation: rewrite the task: Port the upstream zero-byte fixes and adapt the S3 copy guard to Antalya's native-only contract.
Finding: Upstream fixed S3 and Azure. Both Antalya lines still need the ports, including a native-only S3 refusal test.
Remaining work: Port the S3 nonzero PUT guard and Azure inclusive threshold. In `processCopyRequest`, disqualify multipart for zero-size copies and route through the existing `allow_fallback` check. Default mode keeps the upstream empty PUT behavior. Native-only mode must surface the original copy refusal without a buffered write. Preserve the part-sizing invariant and existing nonempty paths.
Links: No task dependency or prerequisite. Shares S3 copy plumbing with CAS-308, whose short-upload and declared-size issues need a separate fix. Separate upstream backports fit better than a CAS stabilization commit.
Owner questions: 1. Which release branches should receive the ports, both 26.6 and 26.8 or 26.8 only?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-250
---

author: freeze-26.6-20261122
created: 2026-11-22 10:07
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences).
Workaround: None needed in release builds.
Consequences: An empty-object write refusal can turn into a multipart sizing exception (abort in debug builds).
Exposure: Endpoints that refuse single empty PUTs.
Fix: Upstream zero-byte fixes, 4-7 h.
Effect on this task: The 26.6 port is dropped; the task continues for 26.8.
---
<!-- COMMENTS:END -->
