---
id: CAS-556
title: Avoid counting a cancelled retry as a sent request
status: Done
assignee: []
created_date: '2026-11-27 00:34'
updated_date: '2026-12-19 00:15'
labels:
  - 'user-impact:low'
  - 'area:observability'
  - 'origin:review'
  - 'confidence:solid'
  - 'complexity:trivial'
  - 'risk:low'
dependencies: []
references:
  - 'https://github.com/Altinity/ClickHouse/pull/2970'
  - tmp/intents/gaps/AB-FINAL-REVIEW-r3-astra.md
priority: low
type: bug
ordinal: 661000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A retry counter can report a request that was never sent. This misleads operators investigating object-store failures.

**Example.** Kill a query during the first backoff after one failed `GET`. The transport sees one `GET`, but `CASRequestReissue` reports one reissue.

**Goal.** Count actual resends, or clearly document that the event counts admitted retries.

**Details.**
- The read loop in `Backend/CasRequests.h` increments `CASRequestReissue` before its pause. A query stop can end that pause through `sleepUnlessQueryStops` before the resend.
- Counting before the pause predates PR 2970; the query veto exposing it is new in https://github.com/Altinity/ClickHouse/pull/2970.
- Count at the actual resend, or describe the event as an admitted retry in `src/Common/ProfileEvents.cpp`.
- Reported in `tmp/intents/gaps/AB-FINAL-REVIEW-r3-astra.md` (backlog, `CASRequestReissue`).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A query killed during the pause after one failed `GET` leaves `CASRequestReissue` unchanged, or the event description states it counts admitted retries. Verify by gtest or doc change.
<!-- AC:END -->

## Implementation Notes

<!-- SECTION:NOTES:BEGIN -->
2026-12-01: done in the stabilization branch work/antalya-26.8/cas-stabilization-small-clean, commit e0737ab4cba7; not pushed yet. Spec and reviews: tmp/stab/batch-06/.

The base already describes `CASRequestReissue` as a count of admitted retries (`ProfileEvents.cpp:896`). Source commit `23d1803e46be` on the local branch `work/antalya-26.8/cas-stabilization-small-2` was not taken into https://github.com/Altinity/ClickHouse/pull/3167.
<!-- SECTION:NOTES:END -->
