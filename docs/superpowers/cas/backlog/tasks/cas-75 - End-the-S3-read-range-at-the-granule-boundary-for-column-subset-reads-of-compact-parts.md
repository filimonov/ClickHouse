---
id: CAS-75
title: >-
  End the S3 read range at the granule boundary for column-subset reads of
  compact parts
status: To Do
assignee:
  - '@ilejn'
  - '@filimonov'
created_date: '2026-09-26'
updated_date: '2026-11-22 10:33'
labels:
  - 'area:read-path'
  - 'area:upstream'
  - 'complexity:medium'
  - 'touches:upstream-code'
  - 'confidence:plausible'
  - 'needs:measurement'
  - 'origin:issue'
  - 'theme:parity'
  - 'impact:availability'
  - 'upstream:not-found'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'difficulty:high'
  - 'risk:high'
  - 'estimate:1w'
  - 'ga-20261122:major'
milestone: m-8
dependencies: []
references:
  - 'https://github.com/Altinity/ClickHouse/issues/2332'
  - src/Storages/MergeTree/MergeTreeReaderStream.cpp
  - src/IO/ReadBufferFromS3.cpp
  - 'https://github.com/ClickHouse/ClickHouse/issues/122103'
documentation:
  - docs/superpowers/cas/2026-09-15-s3-drain-remainder-research.md
priority: medium
type: upstream
ordinal: 100000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Issue #2332: concurrent `SELECT FINAL` over compact parts resets S3 connections, exhausts ephemeral ports and costs the mount lease with no store outage. The read stops mid-granule with up to `remote_read_min_bytes_for_seek` = 4 MiB left in the requested range, so the connection cannot be reused. The same happens on plain S3.
The drain-remainder patch (branch `fix/antalya-26.6/s3-drain-buffered-remainder`) recovers at most ~7.8 KiB, and 0 bytes once any body read happened; research ranks it third.
Ranked first: do not create the remainder. Bound the range via `MergeTreeReaderStream::adjustRightMark` (`src/Storages/MergeTree/MergeTreeReaderStream.cpp:246`) and its `setReadUntilPosition` call (`:270`) feeding `ReadBufferFromS3::setReadUntilPosition` (`src/IO/ReadBufferFromS3.cpp:500`). Upstream-portable, no vendored Poco change.
First step: measure where the over-long ranges come from on the 229-part repro (`DiskConnectionsReset` per query).

Provenance: BACKLOG/performance.md#s3-drain-remainder-read-range-fix. Verified 2026-09-26 against 59494ebf366 and 0dbbd797792.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 On the #2332 repro, `DiskConnectionsReset` per query drops to near zero with the fix, with query results unchanged
- [ ] #2 A stateless test or gtest pins the range end at the granule boundary for a column-subset read of a compact part
- [ ] #3 The patch is shaped as an upstream PR (motivation outside CAS stated)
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
First recorded: 2026-09-26 (597753102a9, by 's3-drain-remainder-read-range-fix')

Issue #2332 is assigned to ilejn and filimonov. Upstream issue https://github.com/ClickHouse/ClickHouse/issues/122103. Candidate patch by filimonov: https://github.com/filimonov/ClickHouse/commit/3e0dd5e279dd29ccfbb242e71787e3cd25bef17d. Regression-suite workaround: `net.ipv4.tcp_tw_reuse=1` on the ClickHouse containers.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:26
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 src/Storages/MergeTree/MergeTreeReaderStream.cpp:246-270 adjustRightMark unchanged in shape (setReadUntilEnd / setReadUntilPosition(right_offset)); upstream issue 122103 is open and no upstream PR matches (two searches empty). Changes: impact:availability; upstream reference added. Links: upstream issue 122103 open; Altinity issue 2332. Pointers stale: MergeTreeReaderStream.cpp:246 and :270 are within a few lines of the current adjustRightMark; not exact. Upstream: not-found (https://github.com/ClickHouse/ClickHouse/issues/122103).
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged: the current compact reader still budgets through the last physical column of the assigned range.
Size: M (unchanged). Estimate: 3.5–5 days + CI.
Assessment: size M, estimate 3.5–5 days (bucket 1w), complexity high, risk medium -> high, certainty high.
Recommendation: schedule: Trace the current 229-part workload and narrow the bound at the compact reader if incomplete responses still dominate.
Finding: Compact projection still bounds through the last physical column. New pressure cuts can mask the historical reset rate.
Remaining work: Trace data-file GET ranges, compressed mark/stripe coordinates, bytes delivered, completion/reset reason, request cuts, GET count and result checksum on the same 229-part baseline and candidate. Compare CAS and plain S3 with matched cache, projection, concurrency and connection limits. If the observed tail is the broad compact bound, add a scoped bound for the next physical span at the compact caller, before seek/prefix read.
Links: No formal dependency. Shares connection attribution with CAS-74 and feeds CAS-104 and umbrella CAS-321. One small stabilization commit is premature before attribution and regression evidence.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-75
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: MAJOR for moving CAS from Experimental to GA (item М9, gate G6: writes survive storage stalls).
What a user meets: A parallel `SELECT ... FINAL` exhausts ports and the mount loses its lease for 35 s.
Trigger and evidence: Issue #2332.
Workaround today: Raise `http_keep_alive_timeout`.
This task's part: Ends the S3 read range at the granule boundary for column-subset reads of Compact parts; with CAS-162 about 1 week.
Needs: Just the work: medium, 1 week.
---
<!-- COMMENTS:END -->
