---
id: CAS-547
title: "Preserve store errors when GC rebuild reads a fold seal"
status: To Do
assignee: []
created_date: '2026-11-27 00:33'
labels:
  - 'user-impact:low'
  - 'area:gc'
  - 'origin:review'
  - 'confidence:solid'
  - 'complexity:small'
  - 'risk:low'
dependencies: []
references:
  - 'https://github.com/Altinity/ClickHouse/pull/2970'
  - tmp/intents/gaps/SPEC-STOP.md
priority: medium
type: bug
ordinal: 652000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** GC rebuild can tell an operator to recreate a pool after a temporary store error.

**Example.** A transport failure reading a fold seal is reported as `UNDECODABLE`.

**Goal.** Report decode errors and transport errors separately.

**Details.**
- Evidence and scope: The two catches around the prior fold-seal reads in `Gc::rebuildBaseline` turn every `Exception` into "the prior fold seal ... is UNDECODABLE ... recreate the pool". A transport failure or a retry-later give-up (210) gets the same text. PR 2970 added `rethrowIfStoppedOwnersFailure` there, so a stopped owner's failure now propagates; a live owner's transport failure still does not.
- Consequence: a transient store failure tells the operator to recreate the pool.
- Exists before PR 2970.
- Fix direction: convert only decode failures; let transport failures and give-ups propagate with their own code.
- Specified in section `#sep-seal` of `tmp/intents/gaps/SPEC-STOP.md`.

Related: CAS-506 (moving the rebuild to `clickhouse-disks`), CAS-32 (repair path for an undecodable body).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A transport failure while reading the prior fold seal propagates with its own code and does not say UNDECODABLE (gtest, red before the fix)
- [ ] #2 A seal body that fails to decode still reports UNDECODABLE
<!-- AC:END -->
