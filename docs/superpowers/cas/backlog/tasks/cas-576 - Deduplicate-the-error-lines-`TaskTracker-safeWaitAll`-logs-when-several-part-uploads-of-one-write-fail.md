---
id: CAS-576
title: Reduce repeated upload failure logs
status: To Do
assignee: []
created_date: '2026-11-27 17:36'
labels:
  - 'user-impact:medium'
  - 'area:upstream'
  - 'area:observability'
  - 'origin:soak'
  - 'confidence:solid'
  - 'complexity:small'
  - 'risk:low'
dependencies: []
references:
  - docs/superpowers/specs/2026-11-27-cas-upload-guard-design.md
  - tmp/intents/gaps/STUDY-UPLOAD-STOP.md
priority: low
type: task
ordinal: 681000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** One cancelled upload can flood the server log with repeated errors.

**Example.** The 2026-11-27 upload guard spike logged 26 errors for a write with two multipart blobs.

**Goal.** Show one full error and a concise count of the other failures.

**Details.**
- `TaskTracker::safeWaitAll` (`src/Common/ThreadPoolTaskTracker.cpp`) logs every failed part task of a cancelled `WriteBufferFromS3` at Error level with a stack trace.
  A write that loses all its parts in flight at once prints one such record per part: 26 for one part write with two multipart blobs in the upload guard spike of 2026-11-27.
- Upstream master has the same code (file identical on 2026-11-27) and no issue about it.
  Upstream rarely sees the burst because a cancelled write waits for its parts to finish;
  the CAS upload guard cuts them all.
- Owner decision 2026-11-27: leave it for now.
- Fix direction: print the first failure in full and one line with the count of the rest (about 10 lines), offered upstream.
  Tried in the spike patch `tmp/intents/gaps/SPIKE-UPLOAD-GUARD-2.patch`;
  not checked on a multipart blob.
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
