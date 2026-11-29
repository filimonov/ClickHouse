---
id: CAS-571
title: "Measure drop and shutdown time on a slow object store"
status: To Do
assignee: []
created_date: '2026-11-27 00:36'
labels:
  - 'user-impact:none'
  - 'area:write-path'
  - 'area:mounts'
  - 'origin:review'
  - 'confidence:speculative'
  - 'complexity:small'
  - 'risk:low'
  - 'needs:measurement'
dependencies: []
references:
  - 'https://github.com/Altinity/ClickHouse/pull/2970'
  - tmp/intents/gaps/SPEC-STOP.md
priority: low
type: research
ordinal: 676000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Measure table drop and shutdown during a drop on a slow or failing store.

**Why.** Their duration for many parts is unknown.

**Goal.** Record the measurements and decide whether part removal needs cancellation.

**Details.**
- PR 2970 lets shutdown stop the catalog drop worker's namespace removal for an `Atomic` table, in `ContentAddressedTransaction::removeRecursive`.
- Earlier part removals and a query's full `DROP TABLE` run to their own request bounds. The old review stated that an in-flight request is never interrupted; blob uploads now support cancellation, while this task concerns part removals.
- No one has measured a many-part `DROP TABLE`, or shutdown during it, on a slow or failing store.
- Use the fault proxy in `tests/integration/test_cas_request_window`. Measure both slow and failing stores, then decide whether part removals need a stop.
- The gap is listed in `#not-in-b` of `tmp/intents/gaps/SPEC-STOP.md`.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `DROP TABLE` duration and server shutdown duration during a drop are measured for a table with many parts, on a slowed and on a failing store; numbers recorded here
- [ ] #2 The decision whether part removals need a stop is recorded
<!-- AC:END -->
