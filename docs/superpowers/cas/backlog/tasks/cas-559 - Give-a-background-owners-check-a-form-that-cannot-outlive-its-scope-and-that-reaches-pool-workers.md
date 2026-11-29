---
id: CAS-559
title: "Keep background stop checks safe across scopes and workers"
status: To Do
assignee: []
created_date: '2026-11-27 00:34'
updated_date: '2026-11-27 00:35'
labels:
  - 'user-impact:none'
  - 'area:backend'
  - 'origin:review'
  - 'confidence:solid'
  - 'complexity:small'
  - 'risk:low'
dependencies: []
references:
  - 'https://github.com/Altinity/ClickHouse/pull/2970'
  - >-
    /home/mfilimonov/workspace/ClickHouse/cas-pr1/.superpowers/sdd/PLAN-STOP-WL/r5fix-brief.md
  - /home/mfilimonov/workspace/ClickHouse/cas-pr1/tmp/final-review4/UMBRELLA.md
priority: low
type: chore
ordinal: 664000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Make the background owner stop check safe to pass across its lifetime and worker threads.

**Why.** The current API could let a future caller retain a borrowed check or miss cancellation in a worker. No current defect is known.

**Goal.** Tie checks to their owners and define how submitted workers receive them.

**Details.**
- `OwnerScope::effectiveCheck` (`Backend/CasOwner.h`) returns a `std::function` that borrows from the scope that installed it; it is valid only while that scope lives. `waitStoppable` calls it only to test whether a background owner is in effect, and `CasRefLedger::runRefQueueLeader` is the only caller that invokes it, after switching into the flush group. Separately, a background owner installed on one thread does not reach pool workers that thread submits: GC read-ahead, janitor and delete workers and `runBounded` workers check their thread group (`throwUnlessInThreadGroup`), not the submitter's background owner. No current defect is known; a future background owner that submits workers would not stop them.
- Consequence: a lifetime hazard for a future caller that keeps the returned check, and a silent gap for a future background owner with workers.
- New in PR 2970 (the owner API is added there).
- Fix direction: give `waitStoppable` a boolean presence check; hand the flush leader the enclosing owner's check in a form tied to the live `OwnerScope::shared` guard; decide how a background owner reaches workers it submits (capture at submission, as the thread group is). `CASOwnerScope.EffectiveCheckIsEmptyInsideOwedAndShared` and `CASOwnerScope.EffectiveCheckCapturesOnlyTheBackgroundOwner` pin the current shape and change with it.
- Reported in `/home/mfilimonov/workspace/ClickHouse/cas-pr1/.superpowers/sdd/PLAN-STOP-WL/r5fix-brief.md` (item C2, skipped) and `/home/mfilimonov/workspace/ClickHouse/cas-pr1/tmp/final-review4/UMBRELLA.md` (backlog, a background owner not reaching pool workers).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 No API of `OwnerScope` returns a callable that borrows from the scope that installed it
- [ ] #2 A background owner installed on a thread that submits pool work is checked by those workers, or the header states that it is not and why (gtest for the chosen behaviour)
<!-- AC:END -->
