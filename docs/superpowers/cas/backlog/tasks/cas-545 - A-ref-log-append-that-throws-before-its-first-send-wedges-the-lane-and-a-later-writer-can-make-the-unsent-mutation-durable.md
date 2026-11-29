---
id: CAS-545
title: Do not publish an append that failed before its first send
status: To Do
assignee: []
created_date: '2026-11-27 00:33'
labels:
  - 'user-impact:medium'
  - 'area:ref-ledger'
  - 'origin:review'
  - 'confidence:solid'
  - 'complexity:medium'
  - 'risk:medium'
dependencies: []
references:
  - 'https://github.com/Altinity/ClickHouse/pull/2970'
  - tmp/intents/gaps/SPEC-STOP.md
priority: medium
type: bug
ordinal: 650000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** An exception before a ref-log write is sent can wedge the lane. A later writer can publish that unsent change.

**Example.** A query memory limit can produce `outcome is unknown`, then a later writer can make the failed mutation durable.

**Goal.** Restore the lane after a proven zero-send failure and preserve genuinely uncertain writes.

**Details.**
- `CasRefLedger::commitRefChunk` arms the lane `Writing` and its catch around `op.create` wedges the lane on any exception, on the assumption that an attempt may have been sent. `CasRefLedger::ensureEpochOpenForAppend` arms `Writing` for the lazy epoch seal before it builds the operation. An exception before the first send (a query memory limit, an injected fault) therefore wedges the lane, and a later writer's wedge resolution resends the saved bytes: a mutation that provably was never sent can become durable after its caller got "outcome is unknown".

- Consequence: a lane wedged for no reason, and a failed insert's mutation appearing later.

- Exists before PR 2970; the PR does not touch it.

- Fix direction: latch `RequestObserver::on_write_attempt` before `create`, as the removal write does in `dropNamespaceImpl`. Catch with the latch clear: clear the exact attempt, restore `Ready`, complete the items with the original exception. Latch set: wedge, as today. The seal builds its operation before arming. A zero-send failure while resolving an older wedge leaves that wedge intact.

- Specified in section `#sep-wedge` of `tmp/intents/gaps/SPEC-STOP.md`.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A throw before the first send of a ref-log append leaves the lane `Ready` and completes its items with the original exception; the next writer does not publish the failed append (gtest, red before the fix)
- [ ] #2 The same holds for the lazy epoch seal, and a seal setup throw cannot leave the lane `Writing`
- [ ] #3 Control: a backend that stores the bytes and then throws still wedges the lane, keeps key and bytes, and the append is adopted once
<!-- AC:END -->
