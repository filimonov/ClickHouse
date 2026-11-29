---
id: CAS-439
title: "Avoid an error log for a retried MinIO PUT"
status: To Do
assignee: []
created_date: '2026-11-06 22:01'
updated_date: '2026-11-22 10:07'
labels:
  - 'user-impact:low'
  - cas
  - ci
  - 'area:write-path'
  - 'theme:ci-stabilization'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:small'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:1d'
  - '26.6:out-by-freeze'
dependencies: []
priority: medium
type: bug
ordinal: 542000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A successful insert can leave an error-level log for a retried MinIO response.

**Example.** A `PUT` returned `404 NoSuchKey`, then a retry succeeded.

**Goal.** Explain the response and avoid a misleading error log when the retry succeeds.

**Details.**
- `03100_lwu_50_subcolumn_skip_index` failed once on PR 2577 @74562b9f124. The job was `Stateless tests (amd_asan_ubsan, cas s3 storage, parallel, 2/2)`. Its reason was `having stderror: <Error> AWSClient: Response status: 404, Not Found`.
- Query `dff55266-dfe9-46d3-a4bc-eecb3ce5d36b` inserted 10000 rows at 03:39:14. Server log thread 3265 used key `cas_s3/blobs/ch128/11/115d957b24ae5d2395d1d2ae954c033f.meta` (82 bytes).
- A `PUT` with `If-None-Match` returned `412`, a dedup hit logged at Debug. The next `PUT` of that key returned `404 NoSuchKey`, logged by `PocoHTTPClient` at Error.
- `WriteBufferFromS3: Single part upload failed with NO_SUCH_KEY error` was logged at Information. A `GET` returned `NoSuchKey` at Debug. The log then said `Retrying S3 request ... clickhouse attempt: 2, kind: Write`. The insert succeeded; 23 reruns passed.
- The log window shows no GC round or deletion of that key. Its only `cas_gc_log` entry at 03:39:10 belongs to the per-test disk `test_l1pu05rw_04279_cas_gc`. The shard logged 961 responses with `412` and 1 Error-level `404`.
- Upstream retries this MinIO behavior in `src/IO/WriteBufferFromS3.cpp`: `For unknown reason, at least MinIO can respond with NO_SUCH_KEY for put requests`. The HTTP client logs the error before the retry loop succeeds, so the test still fails.
- Log: https://altinity-build-artifacts.s3.amazonaws.com/PRs/2577/74562b9f1244f2b7b585c255106316f4ddabb2d6/stateless_tests_amd_asan_ubsan_cas_s3_storage_parallel_2_2/clickhouse-server.log.zst.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Decide and document why MinIO answers 404 to the PUT that follows a 412 on the same key (concurrent identical blobs from one insert are the suspected trigger)
- [ ] #2 A PUT answered with NoSuchKey that the write path retries is not logged at Error; a test pins the level
- [ ] #3 The cas s3 stateless lanes stop failing on this line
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
Grooming 2026-11-21. Verdict: valid (medium). Evidence: cas-pr1 src/IO/S3/PocoHTTPClient.cpp:741 still logs an unexpected 404 at LOG_ERROR irrespective of request kind; WriteBufferFromS3.cpp:832-835 still retries NO_SUCH_KEY on PUT; the task records a single occurrence (23 reruns passed). Changes: none. Links: related to the S3 retry shared code in src/IO/S3 (touches upstream code; no upstream query: no safe search term beyond the file names). Would settle it: whether the failure recurred on later CI runs of the cas s3 lane (one occurrence on PR 2577 only); and whether upstream ClickHouse changed that HTTP-client log level, which would make a CAS-side chan….
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: the archived request hit RustFS on a legacy marker, the CAS layer owned its retry, and the failing PUT's condition determines whether the existing fix covers it.
Size: unset -> S (label updated). Estimate: 4–8 h + CI if CAS-354 covers it.
Assessment: size S, estimate 4–8 h (bucket 1d), complexity medium, risk medium, certainty high.
Recommendation: rewrite the task: Recover the conditional header for the RustFS marker failure and qualify the narrow fix on the affected release line before changing shared HTTP logging.
Finding: Archived 404 hit RustFS on a legacy marker. Its conditional header is unknown. Intent HEAD removed the marker write.
Remaining work: AC1 needs RustFS request-level evidence. Recreate the old marker sequence on the affected build or recover RustFS trace/headers, capturing both conditional forms, exact request IDs and writes/deletes by other callers. If the 404 is a lost `If-Match`, reuse CAS-354 and verify the 26.6 port if that line is in scope. If it is `If-None-Match`, reproduce the store response independently and prefer fixing the provider or its CI deployment.
Links: CAS-354 is the same fix only if the failing request was `If-Match`. CAS-168 concerns different retryable HTTP statuses, and CAS-450 tracks the lane result. A confirmed scope-only port can be one stabilization commit.
Owner questions: 1. Should qualification cover the affected 26.6 marker writer as well as 26.8 with legacy markers, or only the generation-4 rollout?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-439
---

author: freeze-26.6-20261122
created: 2026-11-22 10:07
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences).
Workaround: None needed.
Consequences: An insert that recovered from a failed marker write still surfaced an HTTP error to its client.
Exposure: Marker-era writes on RustFS.
Fix: Unknown until the request is traced.
Effect on this task: The 26.6 qualification is dropped; the task continues for 26.8.
---
<!-- COMMENTS:END -->
