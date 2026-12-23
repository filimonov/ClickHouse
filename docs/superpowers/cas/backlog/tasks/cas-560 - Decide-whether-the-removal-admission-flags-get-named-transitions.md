---
id: CAS-560
title: Decide whether to name removal-admission transitions
status: Done
assignee: []
created_date: '2026-11-27 00:34'
updated_date: '2026-12-23 00:10'
labels:
  - 'user-impact:none'
  - 'area:ref-ledger'
  - 'origin:review'
  - 'confidence:solid'
  - 'complexity:small'
  - 'risk:low'
  - 'needs:decision'
dependencies: []
references:
  - 'https://github.com/Altinity/ClickHouse/pull/2970'
  - >-
    /home/mfilimonov/workspace/ClickHouse/cas-pr1/.superpowers/sdd/PLAN-STOP-WL/r5rest-report.md
  - >-
    /home/mfilimonov/workspace/ClickHouse/cas-pr1/.superpowers/sdd/PLAN-STOP-WL/r5fix-brief.md
priority: low
type: chore
ordinal: 665000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** The removal-admission state uses four flags with separate write sites.

**Why.** A proposed wrapper would name each transition, but some wrappers would have one call site.

**Goal.** Record whether to introduce named transitions when related code changes.

**Details.**
- `RefTableRuntime` in `Pool/CasRefLedger.h` carries four removal-admission flags (`removal_admission_closed`, `removing_observed`, `removal_write_may_land`, `removal_attempt_active`) written in `CasRefLedger::dropNamespaceImpl`, `CasRefLedger::namespaceLife` and `CasRefLedger::latchRemovingLocked`. A proposal is to put each transition (close for removal, latch may-land, reopen after a proven `Live`) behind a named function so each flag has one writer.

- It was not done in PR 2970: each transition needs its own write, so named wrappers would add one-use members without reducing the write sites. Record the decision; do it only together with a change that touches these flags (CAS-544, CAS-542, CAS-454).

- Reported in `/home/mfilimonov/workspace/ClickHouse/cas-pr1/.superpowers/sdd/PLAN-STOP-WL/r5rest-report.md` (item C1, reverted).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [x] #1 The decision is recorded in this task; if taken, each removal-admission flag is written by one named transition and existing removal tests pass unchanged
<!-- AC:END -->

## Implementation Notes

<!-- SECTION:NOTES:BEGIN -->
2026-12-23, checked at 65159a3eefb0. Decision: no named transitions now, because each would have one use and the number of write sites would not fall. Reconsider only with a change to these flags (CAS-544, CAS-542, CAS-454).
<!-- SECTION:NOTES:END -->
