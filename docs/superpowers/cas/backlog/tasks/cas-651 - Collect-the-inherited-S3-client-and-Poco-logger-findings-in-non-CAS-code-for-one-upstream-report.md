---
id: CAS-651
title: >-
  Collect the inherited S3 client and Poco logger findings in non-CAS code for
  one upstream report
status: To Do
assignee: []
created_date: '2026-12-19 00:01'
labels:
  - 'area:upstream'
  - 'area:backend'
  - 'impact:operability'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:review'
dependencies: []
references:
  - src/IO/S3/PocoHTTPClient.cpp
  - src/IO/S3/Client.cpp
  - src/IO/ReadBufferFromS3.cpp
  - base/poco/Foundation/src/Logger.cpp
priority: low
type: task
ordinal: 754000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
This task is a list for a later upstream report, not a fix: this project does not change these upstream surfaces. Each item below was found in a review of the S3 expected-answer work, predates it, and is present in `antalya-26.8` `8d82ccf86e4c` and in `upstream/master` `d8137f941c22`. Reachability is stated per item. No upstream issue or pull request is known for items 1 to 4; item 5 has an open draft.

1. A 2xx answer with an embedded error is missed.
- Where: `src/IO/S3/PocoHTTPClient.cpp:287-306` and `:818-838`; `contrib/aws/src/aws-cpp-sdk-core/source/client/AWSClient.cpp:632`.
- What is wrong: `checkRequestCanReturn2xxAndErrorInBody` admits `CompleteMultipartUpload` only when `uploadId` is the sole query parameter (`:304`). The body check is a literal search for `<Error>` (`:826`), so `<Error xmlns="urn:s3">` does not match. The SDK's own second check is commented out. A missed error reaches `WriteBufferFromS3` as a success. A truncated body without the literal becomes an SDK parse error with no request-error count. Per-key errors in a 200 answer to `DeleteObjects` are in no request counter.
- How it shows: a 200 with `<Error xmlns="urn:s3"><Code>InternalError</Code></Error>` to `CompleteMultipartUpload` counts 0 in `S3WriteRequestsErrors`, `WriteBufferFromS3RequestsErrors` and the exception counters, and the upload is reported as done.
- Reachability: store-dependent; the AWS documentation says a 200 with an error body occurs for these calls.

2. The three error counters count different units.
- Where: `src/IO/S3/PocoHTTPClient.cpp:842-846` (429 and 503 go to `S3*RequestsThrottling` only), `src/IO/S3/Client.cpp:880-885` and `:935-936`, descriptions in `src/Common/ProfileEvents.cpp:790-798`, `:955`, `:960`.
- What is wrong: `S3*RequestsErrors` counts non-throttling HTTP attempts, `S3*RequestsThrottling` counts 429 and 503, `ReadBufferFromS3RequestsErrors` and `WriteBufferFromS3RequestsErrors` count exceptions that reach the buffer after SDK retries. No text says which unit a total uses.
- How it shows: a terminal 503 gives throttling 1, buffer errors 1 and request errors 0; three 500 answers that the SDK retries give request errors 3 and buffer errors 1. This is a documentation gap, not a defect claim.

3. A data race on `client_ptr` in `ReadBufferFromS3::readBigAt`.
- Where: write at `src/IO/ReadBufferFromS3.cpp:427` (inside `processException`, called from `readBigAt` at `:379`); reads at `:698` and `:723`; member `mutable std::shared_ptr<const S3::Client> client_ptr` at `src/IO/ReadBufferFromS3.h:30`.
- What is wrong: `SeekableReadBuffer.h:83-87` allows parallel `readBigAt` calls. One call that gets `ExpiredToken` assigns a new client to the shared pointer while another call dereferences it. A `std::shared_ptr` object is not safe for a concurrent write and read.
- How it shows: a sanitizer report or a torn pointer during a credential refresh under parallel range reads.
- Reachability: needs a token expiry during parallel range reads (Parquet column chunk reads).

4. An SDK retry counted twice when a retry handler throws.
- Where: `src/IO/S3/Client.cpp:878-886` (`net_exception_handler` counts on a caught network exception) and the transport count in `src/IO/S3/PocoHTTPClient.cpp:828-858`.
- What is wrong: with one SDK retry enabled, a 500 is counted by the transport. If a custom `SetRequestRetryHandler` then throws `Poco::TimeoutException` before the resend, the outer handler counts again. Two write errors for one failed send.
- How it shows: `S3WriteRequestsErrors` grows by 2 for one HTTP failure.
- Reachability: no production caller installs a throwing retry handler; only an API user can trigger it. Lowest priority.

5. A self-lock in `Poco::Logger::getShared` at an allocation failure.
- Where: `base/poco/Foundation/src/Logger.cpp:315-318` (takes `getLoggerMutex`), `:88-113` (`unsafeGet` allocates `new Poco::Logger` under that lock), `src/Common/MemoryTracker.cpp:204-227` (the tracker logs through `getLogger("MemoryTracker")`).
- What is wrong: when the memory tracker throws or logs during that allocation, the handler asks for a logger and takes the same non-recursive mutex on the same thread.
- How it shows: the thread hangs in the logger lookup under a memory limit.
- Reachability: not with default settings through the tracker.
- Upstream: draft pull request https://github.com/ClickHouse/ClickHouse/pull/136077, "Do not track memory while looking up loggers", open.

Not listed because they do not stand as upstream findings: a declared `NoSuchKey:other` counted as `NoSuchKey` (the matching is in this project's own `src/IO/S3/ExpectedAnswers.h:35` and follows the SDK-normalised name), and a copyable `Expect404ResponseScope` (merged upstream; the base keeps the plain thread-local).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Each item is re-checked against the then-current `upstream/master` and dropped when it no longer holds
- [ ] #2 One upstream issue per surviving item, or one issue with a checklist, is filed with the where, what and how-it-shows text above; item 5 is linked to the open draft instead
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
