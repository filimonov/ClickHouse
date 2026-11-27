---
id: CAS-556
title: '`CASRequestReissue` counts a retry that a query stop then cancelled'
status: To Do
assignee: []
created_date: '2026-11-27 00:34'
labels:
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
The read loop in `Backend/CasRequests.h` increments `CASRequestReissue` before its pause; when a query stop ends that pause (`sleepUnlessQueryStops`), no request is resent but the counter already moved. Example: kill a query during the first backoff after one failed `GET`: the transport sees one `GET`, the counter says one reissue.

Consequence: the counter overstates physical retries under kills.

Counting before the pause exists before PR 2970; the query veto that exposes it is new in it.

Fix direction: count at the actual resend, or document the event as an admitted retry in `src/Common/ProfileEvents.cpp`.

Reported in `tmp/intents/gaps/AB-FINAL-REVIEW-r3-astra.md` (backlog, `CASRequestReissue`).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A query killed during the pause after one failed `GET` leaves `CASRequestReissue` unchanged, or the event description says it counts admitted retries (gtest or doc change)
<!-- AC:END -->
