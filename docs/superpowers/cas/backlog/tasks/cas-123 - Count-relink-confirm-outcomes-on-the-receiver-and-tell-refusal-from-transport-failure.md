---
id: CAS-123
title: Show relink confirmation outcomes on the receiver
status: To Do
assignee: []
created_date: '2026-07-29'
updated_date: '2026-11-30 21:53'
labels:
  - 'user-impact:medium'
  - 'area:replication'
  - 'area:observability'
  - 'complexity:small'
  - 'risk:low'
  - 'touches:upstream-code'
  - 'confidence:solid'
  - 'origin:issue'
  - 'impact:operability'
  - quick-win
  - groomed-20261121
  - grooming-20261121-changed
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:1d'
  - 'stab-20261201:skipped'
milestone: m-7
dependencies: []
references:
  - src/Storages/MergeTree/DataPartsExchange.cpp
  - src/Common/ProfileEvents.cpp
  - 'https://github.com/Altinity/ClickHouse/issues/2233'
priority: medium
type: enhancement
ordinal: 161000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** An operator cannot tell a refused confirmation from a transport failure at the receiver.

**Example.** Both can surface as `NO_REPLICA_HAS_PART`; the sender logs refusal details at Debug.

**Goal.** Count outcomes and report whether the confirmation was refused or undelivered.

**Details.**
- The receiver now logs transport exceptions at information level in `DataPartsExchange.cpp:1769`; the final error still combines the outcomes.

- The sender now counts refusals per reason (`CASRelinkConfirmRefused*`, `src/Common/ProfileEvents.cpp:817-821`, `5740d2a2953`),
but there is no counter for proven confirms, and the receiver collapses a refusal, a transport failure and a timeout into one
`NO_REPLICA_HAS_PART` (`src/Storages/MergeTree/DataPartsExchange.cpp:1611-1633`); the sender logs the reason at Debug
(`:294`, `:308`). Issue #2233's logs could not distinguish them even in principle; with these counters its adjudication would
have taken minutes. Keep `DataPartsExchange.cpp` changes minimal (shared file).

- Provenance: BACKLOG/operability-and-introspection.md#issue-2233-followups item (4), carrying [relink-confirm-busy-lane] (b)/(c); verified 2026-09-26 against dd0ed2f263a and 0dbbd797792.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Receiver-side ProfileEvents count proven, refused and undelivered confirms separately
- [ ] #2 The receiver's `NO_REPLICA_HAS_PART` message says whether the source refused or the confirm was not delivered
- [ ] #3 `operations/monitoring.md` lists the new events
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
First recorded: 2026-07-29 (a7bb8510f36, by 'relink-confirm-busy-lane')

2026-12-01, stabilization batch 1: dropped after two spec review rounds. The change is small (about 35 lines, one upstream file), but it can only be shown by integration tests, and those do not come out deterministic and fast: the happy path goes through the replication queue and a concurrent mount renewal can cause an explicit refusal before the successful relink, so exact counter deltas can fail on a healthy run; the refusal test waits for outdated-part cleanup and a replica sync; the missing-reply arm races receiver shutdown. A way forward noted by the review: the asynchronous ALTER TABLE ... FETCH PART path with the parked-confirm failpoint gives a single controlled attempt. Draft design kept in tmp/stab/batch-01/SPEC.md history (draft 2) and SPEC-REVIEW-r2-sol.md.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:09
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: src/Common/ProfileEvents.cpp:854-860 holds only the sender-side CASRelinkConfirmRefused* events; no receiver-side proven or undelivered event exists. Changes: impact:operability; label quick-win. Size: S. Pointers stale: ProfileEvents.cpp:817-821 is now :854-860; DataPartsExchange.cpp:1611-1633, :294, :308 not rechecked..
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 6–8 h + CI.
Assessment: size S, estimate 6–8 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Count each receiver confirmation once and distinguish an explicit refusal from the absence of a usable reply while preserving queue behavior.
Finding: Only literal unproven proves an explicit refusal. Missing or invalid replies share the current retry-later exception.
Remaining work: Use a small local outcome at the T2 receiver boundary. After validating EOF, classify literal `yes` as proven and literal `unproven` as explicit refusal. Classify missing/unknown cookies, nonempty replies and request exceptions as no usable confirmation. Increment one receiver event per logical confirm, before promotion, and emit distinct retry-later messages that preserve the source and part plus existing exception logging.
Links: No prerequisite. CAS-249 and CAS-170.3 own sender reason coverage and naming. Coordinate the event names with CAS-2 and the receiver view on the dashboard in CAS-289.1. One stabilization commit.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-123
---
<!-- COMMENTS:END -->
