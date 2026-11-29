---
id: CAS-530
title: "Use upstream S3 session release at the next sync"
status: To Do
assignee: []
created_date: '2026-11-23 22:17'
updated_date: '2026-11-24 20:18'
labels:
  - 'user-impact:none'
  - cas
  - upstream
  - 'area:io'
dependencies: []
priority: low
ordinal: 635000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Replace the fork’s S3 session-release change with the upstream implementation at the next sync.

**Why.** The two implementations differ in how they detect complete response bodies.

**Goal.** Adopt upstream files and repeat the wide-table merge measurement.

**Details.**
- Commit 'Return the S3 session when a fixed-length body is fully read' (in PR 2941) adds ReadBufferFromGetObjectResult::isFixedLengthBodyComplete (a typeid_cast to HTTPFixedLengthStreamBuf), an accessor sourceBuf on ReadBufferFromIStream and a second release branch in ReadBufferFromS3::nextImpl.
  Upstream commit 0eff589d24c ('Read and write HTTP bodies through ReadBuffer/WriteBuffer') removed ReadBufferFromIStream.h and makes ReadBufferFromGetObjectResult report end of stream after the last byte (its own dynamic_cast to HTTPResponseReadBuffer, or bytes read >= metadata size); ReadBufferFromS3 already releases on isStreamEof. A smaller upstream-shaped form does not exist at our base: GetContentLength is set from the header whatever the framing and has no 'was set' accessor, so a byte count cannot tell a fixed-length body from a chunked one; upstream accepts early completion for chunked responses with Content-Length and a release on bounded reads, which our tests (ChunkedBodyKeepsTodaysBehaviour, BoundedReadIsNotAffected) forbid.
  At the next upstream sync: take upstream's files, drop ours, and re-run the 2,400-column merge measurement (9,604 sessions before, 125 after).
  Also: the ReadBufferFromFileView hunk is byte-identical to upstream #118483 but upstream changed the same lines twice since (8f6e025eb34, aff22217d22).
  Details: tmp/intents/umbrella-2941/consistency/J-s3.md.
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: Claude
created: 2026-11-24 15:38
---
2026-11-24: the study of ClickHouse#120486 confirms the direction: upstream 0eff589d24c (ClickHouse#116222) tracks body completeness per body (HTTPClientIO.cpp:326-337); our commit 1b0dfe53112 (in PR 2941) is to be dropped for upstream's files at the next sync. Uncovered upstream too: a fixed-length body abandoned while fully in the session buffer still resets the connection.
---

author: Claude
created: 2026-11-24 20:18
---
https://github.com/Altinity/ClickHouse/pull/2941 merged into antalya-26.8 on 2026-11-24 as 5d403850d26: commit 1b0dfe53112 is now on antalya-26.8 and is dropped for upstream's files at the next sync.
---
<!-- COMMENTS:END -->
