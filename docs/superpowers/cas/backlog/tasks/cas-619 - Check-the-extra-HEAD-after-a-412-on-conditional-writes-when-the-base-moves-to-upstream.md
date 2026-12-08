---
id: CAS-619
title: >-
  Check the extra HEAD after a 412 on conditional writes when the base moves to
  upstream
status: To Do
assignee: []
created_date: '2026-12-08 14:59'
labels:
  - upstream
  - cost
dependencies: []
references:
  - 'https://github.com/ClickHouse/ClickHouse/commit/fdf0d580bab0'
priority: medium
ordinal: 724000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Upstream `fdf0d580bab0` (in `edfd65e7be73`, not in antalya-26.8) makes `S3::Client::PutObject` and `CompleteMultipartUpload` send a HEAD after every `PreconditionFailed` (`Client::isObjectWrittenWithIdempotencyId`, `src/IO/S3/Client.cpp:652`). The HEAD checks whether the object carries this write's idempotency id; if it does, the 412 becomes a success. No HEAD when the id is empty (`:655`).

For CAS every 412 on a conditional write (blob PUT with `if-none-match`, `gc/state` and ref CAS) would then cost one more HEAD. Expected to be rare for blobs (412 only in a race after HEAD-before-PUT), but not measured; `gc/state` and refs may lose races more often.

Do this when the CAS base moves to an upstream that contains `fdf0d580bab0`.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Which CAS conditional writes carry an idempotency id on the new base is listed with code references
- [ ] #2 HEADs per 412 by object kind measured on the soak (`cas_requests_total` + `DiskS3HeadObject`), before vs after the base move
- [ ] #3 A replayed 412 turned into success by the client does not change the CAS outcome classification (`PutOutcome::PreconditionFailed` vs written); test added if it does
- [ ] #4 CAS-76 tests `S3ExpectedAnswers*` pass on the new base (request sequences ignore the probe HEAD)
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
