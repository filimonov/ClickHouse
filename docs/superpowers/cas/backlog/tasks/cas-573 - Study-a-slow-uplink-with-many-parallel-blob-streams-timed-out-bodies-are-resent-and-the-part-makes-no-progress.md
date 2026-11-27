---
id: CAS-573
title: >-
  Study a slow uplink with many parallel blob streams: timed-out bodies are
  resent and the part makes no progress
status: To Do
assignee: []
created_date: '2026-11-27 03:30'
updated_date: '2026-11-27 03:31'
labels:
  - 'area:write-path'
  - 'origin:soak'
  - 'confidence:plausible'
  - 'complexity:medium'
  - 'risk:low'
  - 'needs:measurement'
dependencies: []
references:
  - 'https://github.com/Altinity/ClickHouse/pull/2970'
  - tmp/soak-2970/phase1/REPORT.md
  - tmp/soak-2970/phase1/out/I1a_2MBps_livelock
priority: low
type: research
ordinal: 678000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Observed 2026-11-27 (`tmp/soak-2970/phase1/out/I1a_2MBps_livelock/`): an `INSERT` of a 740 MB part through a 2 MB/s link whose proxy buffered 6 MB per connection published 192 MB in 11 min while sending 1.28 GB. Every `UploadPart` and every large `PUT` timed out after about 4 min and was resent (`Retrying S3 request` 78 times, `CasBlobPublishAttempt ... attempt 4 of 8`). With a 64 KiB proxy buffer the same part committed in 432 s.

Mechanism: up to 64 blob streams share the link, so the per-stream rate times the 30 s receive timeout is less than the bytes already handed to the kernel and the proxy when the client starts to wait for the response. The request times out although the body is still draining, and the resend starts from zero. Nothing gives up for lack of progress: the S3 client allows hundreds of attempts and a blob publication 8.

The deep buffer is a property of the stand. A real slow uplink with a buffering middlebox or a large socket send buffer would behave the same way.

Questions:
- Does the response wait start only after the body is acknowledged, or when the last byte is handed to the socket?
- Should the number of concurrent body uploads follow the measured rate (fewer streams on a slow link) instead of a fixed pool size?
- Which message does the operator get, and does it name the cause?

Not new in PR 2970. Related: the throttling gap for CAS blob uploads (a working throttle makes a slow shared link a supported configuration).
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
