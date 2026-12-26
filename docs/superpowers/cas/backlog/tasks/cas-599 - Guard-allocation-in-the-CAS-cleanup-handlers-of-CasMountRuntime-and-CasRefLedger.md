---
id: CAS-599
title: >-
  Guard allocation in the CAS cleanup handlers of CasMountRuntime and
  CasRefLedger
status: Done
assignee: []
created_date: '2026-11-30 23:09'
updated_date: '2026-12-26 13:28'
labels:
  - 'user-impact:none'
  - 'area:gc'
  - 'area:ref-ledger'
  - 'risk:low'
dependencies:
  - CAS-193
priority: low
ordinal: 704000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Check five cleanup sites that may allocate outside a guard.

**Why.** CAS-193 moved the work of `~GcPhaseTimer` inside its `try`. Sibling sites still allocate outside a guard or were never checked: the `tryLogCurrentException` calls in the renewal loop, the remount loop and `finishTeardown` of `CasMountRuntime.cpp`, and the `CASRefNeedsRecovery` increments in `requireRecoveryForTakenTombstoneSlot` and `requireRecovery` of `CasRefLedger.cpp`. `removeIfPresent` in `CasProbe.cpp` already guards its work.

**Goal.** Check each site against its calling context and move the allocating statement into a `try` where needed.

**Details.**
- Split from CAS-193 on 2026-12-01 (that task keeps: `~GcPhaseTimer` builds its record and calls the sink inside one `try`).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Each of the three `CasMountRuntime.cpp` sites is shown to run where an allocation failure cannot escape, or is moved inside a `try`
- [ ] #2 The `CASRefNeedsRecovery` increment in both `CasRefLedger.cpp` handlers is inside the existing `try` or shown unable to throw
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
2026-12-23: code is on the local branch `fix/antalya-26.8/cas-backlog-tails` (6469b1d81740, 388ef77e8798, 88cdde0aa2f3). The CAS cleanup handlers log through `logCurrentExceptionNoThrow`, which builds the text under the memory lock. No test covers the call sites. The `CAS*` unit gate is green on 88cdde0aa2f3, release and ASan. Set Done after the merge.

2026-12-26: the code is in `antalya-26.8` since 2026-12-24: PR 3188 (https://github.com/Altinity/ClickHouse/pull/3188), merge commit `a92b39a03c1f`.
<!-- SECTION:NOTES:END -->
