---
id: CAS-571
title: >-
  Measure how long `DROP TABLE` and server shutdown take on a slow store, and
  decide whether part removals need a stop
status: To Do
assignee: []
created_date: '2026-11-27 00:36'
labels:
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
PR 2970 lets server shutdown stop only one piece of a table drop: the namespace removal of an `Atomic` table by the catalog's drop worker (`ContentAddressedTransaction::removeRecursive`). Part removals before it, and the whole `DROP TABLE` of a query, run to their own request bounds, and a request in flight is never interrupted. Nobody has measured how long a `DROP TABLE` of a table with many parts, or a server shutdown during one, takes on a store that answers slowly or fails.

Fix direction: measure on the fault-proxy stand (`tests/integration/test_cas_request_window` has the proxy) with a slowed and a failing store; decide from the numbers whether part removals need a stop.

Listed as not covered in section `#not-in-b` of `tmp/intents/gaps/SPEC-STOP.md`.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `DROP TABLE` duration and server shutdown duration during a drop are measured for a table with many parts, on a slowed and on a failing store; numbers recorded here
- [ ] #2 The decision whether part removals need a stop is recorded
<!-- AC:END -->
