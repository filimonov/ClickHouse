---
id: CAS-549
title: Report a refused recovery tombstone without retrying
status: To Do
assignee: []
created_date: '2026-11-27 00:33'
labels:
  - 'user-impact:medium'
  - 'area:ref-ledger'
  - 'origin:review'
  - 'confidence:solid'
  - 'complexity:small'
  - 'risk:low'
dependencies: []
references:
  - 'https://github.com/Altinity/ClickHouse/pull/2970'
  - tmp/intents/gaps/SPEC-STOP.md
priority: low
type: bug
ordinal: 654000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Recovery treats a definitive store refusal as a temporary network error.

**Example.** An access refusal can trigger up to 8 walks and surface as `NETWORK_ERROR` (210).

**Goal.** Stop after the first refusal and report the store error.

**Details.**
- In `CasRefLedger::runRecoveryWalkOnce` a tombstone write that the store answers with `Refused` is thrown as retry-later `NETWORK_ERROR` (210) through `throwCasRequestRetryLater`, and `ensureRefTableRecovered` retries it as transient, up to `kCasMaxRecoveryWalks` (8) walks.

- Consequence: a definitive store refusal (for example an access or a malformed-request error) costs up to 8 walks of a table-sized history and then surfaces as a network error, not as the store's code.

- Exists before PR 2970. PR 2970 caps recovery at 8 walks (before, a time budget), which bounds but does not remove the waste.

- Fix direction: latch a refused tombstone as terminal for the recovery and rethrow it with the store's code and message.

- Specified in section `#sep-tombstone` of `tmp/intents/gaps/SPEC-STOP.md`.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A definitive refusal of the recovery tombstone ends the first walk with the store's code and message (gtest, red before the fix)
- [ ] #2 A transient tombstone failure is still retried as today
<!-- AC:END -->
