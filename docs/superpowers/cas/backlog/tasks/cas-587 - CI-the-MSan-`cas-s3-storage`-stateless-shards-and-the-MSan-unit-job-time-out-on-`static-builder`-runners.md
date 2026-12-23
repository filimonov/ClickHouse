---
id: CAS-587
title: Fix MSan CI timeouts on static builder runners
status: To Do
assignee: []
created_date: '2026-11-29 21:59'
updated_date: '2026-12-23 00:24'
labels:
  - 'user-impact:none'
dependencies: []
priority: medium
ordinal: 692000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Fix MSan CI jobs that time out on static builder runners.

**Why.** Several stateless shards and a unit job exceeded their limits.

**Goal.** Make those jobs finish reliably within their limits.

**Details.**
- Jobs that land on `github-runner-static-builder-x86-*` run 1.6 to 2 times slower than on `github-hetzner-runner-*` (median per-test ratio 1.93, uniform, no stall).
- The MSan cas s3 stateless shards then hit the 4 h job limit (PR 2974: shards 2/6 and 6/6 killed at test 2235/2377 and 2148/2316) and the MSan unit job hits its 90 min limit (PR 2970).
- On hetzner the same shards finish with 4500 to 8100 s to spare.
- Evidence: tmp/ci-2974/r3/RCA-msan-shards-timeout.md.
- Options: more shards for the MSan cas lanes, a higher limit, or keeping these jobs off the slow pool.
- Related: CAS-432 (ASan lane).
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->

## Implementation Notes

<!-- SECTION:NOTES:BEGIN -->
2026-11-30, PR 2974 head b5edc12cfc0: two more losses on static-builder runners, not time limits. ASan cas s3 stateless 1/2 was cancelled by GitHub at 7754 s of a 12600 s limit (5349 of 6960 tests OK, none failed, no stall); 2/2 lost communication with the runner at 7345 s (no log, no result JSON). Evidence: tmp/ci-2974/r4/TRIAGE.md. Scope of this task widens to: jobs on static-builder runners are slow AND get cancelled or lost.

2026-12-23, checked at 65159a3eefb0. The same slow runners also time out ASan (CAS-432) and TSan (CAS-223) CAS shards. One decision for all three sanitizers would close those two tasks.
<!-- SECTION:NOTES:END -->
