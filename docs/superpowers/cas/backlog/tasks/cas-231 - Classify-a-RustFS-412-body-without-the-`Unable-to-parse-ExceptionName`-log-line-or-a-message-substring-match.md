---
id: CAS-231
title: "Classify S3 conflicts without matching message text"
status: To Do
assignee: []
created_date: '2026-07-15'
updated_date: '2026-11-27 00:36'
labels:
  - 'user-impact:low'
  - 'area:backend'
  - 'area:upstream'
  - 'touches:upstream-code'
  - 'confidence:solid'
  - 'origin:review'
  - 'impact:operability'
  - 'upstream:unverified'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:2-3d'
milestone: m-5
dependencies: []
references:
  - src/IO/S3Common.h
  - src/IO/S3/Client.cpp
  - src/IO/S3/tests/gtest_aws_s3_client.cpp
priority: low
type: enhancement
ordinal: 294000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Expected object-store conflicts can produce misleading logs, and unrelated messages can be classified as conflicts.

**Example.** A RustFS `412` can log `Unable to parse ExceptionName`; a message containing `PreconditionFailed` can also match.

**Goal.** Classify both error surfaces by structured status or exact name and remove the misleading diagnostic.

**Details.**
- `S3::isPreconditionFailedError` (`src/IO/S3Common.h:94-99`) decides a 412 by HTTP status first, then `ExceptionName`, then a raw substring of the message.
- The original finding said RustFS leaves the name empty and the SDK logs `Unable to parse ExceptionName: ...` on every expected `PreconditionFailed`.
- The 2026-11-22 deep study reports that the recorded RustFS capture retained the parsed name, while the SDK decorated an unmodeled code.
- The universal empty-name claim was wrong.
- The status arm already classifies the 412 correctly; the substring arm can match unrelated text and the log line is noise on every dedup race in the RustFS CI lanes.
- The predicate is one of the Group G carve-outs, so fix its shape before it goes upstream.
- Provenance: BACKLOG/docs-and-cleanup.md#minor [RUSTFS-ERROR-XML]; narrowed: the HTTP-status arm already decides; verified 2026-09-26 against 6eb16e1cc56 (cas-gc-rebuild) and 8d62c314ec1 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Classify a RustFS-shaped 412 as `PreconditionFailed` by status or exact parsed name, without a message substring. Cover shape-tolerant XML parsing.
- [ ] #2 A gtest in `src/IO/S3/tests/gtest_aws_s3_client.cpp` covers an AWS body, a RustFS body and a non-412 body whose message contains `PreconditionFailed`
- [ ] #3 A RustFS-lane 412 no longer logs `Unable to parse ExceptionName`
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
First recorded: 2026-07-15 (db28579459a, by 'RUSTFS-ERROR-XML')

2026-11-27: The same substring arm sits in `S3Exception::isPreconditionFailed` (`src/IO/S3Common.cpp`), which has no HTTP status to decide by: any `S3Exception` whose message contains `PreconditionFailed` is read as a `412`. PR https://github.com/Altinity/ClickHouse/pull/2970 left it as shared code; after that PR a misread `412` no longer reopens a removal lane, so the consequence is a misclassified conflict. Fix both predicates together.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 src/IO/S3Common.h:103-108 isPreconditionFailedError still has the GetMessage().find("PreconditionFailed") substring arm. Changes: impact:operability. Pointers stale: S3Common.h predicate now at :103-108 (task says :94-99). Upstream: unverified.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: the recorded RustFS reply already has a parsed name, and the writer loses HTTP status when throwing.
Size: S -> M (label updated). Estimate: 1–2 days.
Assessment: size S -> M, estimate 1–2 days (bucket 2-3d), complexity medium, risk low -> medium, certainty high.
Recommendation: rewrite the task: Make both classifier surfaces use structured status or the exact parsed name, and scope the SDK diagnostic to proven 412 responses.
Finding: The RustFS capture kept the parsed name; the SDK decorated an unmodeled code and the PUT exception drops HTTP status.
Remaining work: Replace both message matches, carrying response status across the single PUT and reachable conditional multipart/copy throws. Preserve exact-name handling where a status is absent, separate `NoSuchKey` handling and CAS's exact revalidation. Capture the RustFS body to qualify the fixture. Use the pinned SDK marshalling seam to keep the parsed code, preserve the service message and avoid the misleading prefix for the exact 412 case.
Links: CAS-232 / CAS-232.1 track the generic carve-out. CAS-76 overlaps the same typed PUT boundary. CAS-53 handles a different SDK error-mapping path. CAS-354 covers expected 404 logging.
Owner questions: 1. Should this fork carry a narrow SDK diagnostic fix or track it upstream while shipping structured classification separately?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-231
---
<!-- COMMENTS:END -->
