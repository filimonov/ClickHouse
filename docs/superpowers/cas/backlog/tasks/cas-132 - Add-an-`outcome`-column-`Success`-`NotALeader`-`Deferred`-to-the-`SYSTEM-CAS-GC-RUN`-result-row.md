---
id: CAS-132
title: Show the GC outcome in manual run results
status: Done
assignee:
  - '@k-morozov'
created_date: '2026-08-21'
updated_date: '2026-12-19 00:14'
labels:
  - 'user-impact:medium'
  - 'area:observability'
  - 'area:gc'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:issue'
  - 'impact:operability'
  - 'impact:ux'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:1d'
  - 'ga-20261122:major'
milestone: m-7
dependencies: []
references:
  - src/Interpreters/InterpreterSystemQuery.cpp
  - src/Interpreters/ContentAddressedGarbageCollectionLog.cpp
  - 'https://github.com/Altinity/ClickHouse/issues/2211'
documentation:
  - docs/en/antalya/cas/operations/debugging.md
priority: high
type: enhancement
ordinal: 171000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A manual GC request on a follower returns a success row without saying it did no work.

**Example.** The row has `acquired_lease=0` and zero counts.

**Goal.** Return an explicit outcome and document follower behavior.

**Details.**

Historical evidence and implementation context:

`SYSTEM CAS GC RUN` on a follower returns a success row with `acquired_lease=0` and zeros; the operator must infer
"not the leader" (issue #2211). The result schema (`contentAddressedGcRoundColumns`, `src/Interpreters/InterpreterSystemQuery.cpp:2358-2383`)
has `acquired_lease`/`deferred` but no outcome word, while `system.cas_gc_log` already has `outcome` with exactly
this vocabulary (`src/Interpreters/ContentAddressedGarbageCollectionLog.cpp:23,42`).
Decided 2026-08-21 (user): keep the quiet idempotent OK, no exception. A throwing follower would fail every
`ON CLUSTER` run under `distributed_ddl_output_mode=throw`, and a node cannot tell it is inside the DDL fan-out.
No-steal on manual runs stays (`74d67b85021`: two manual calls microseconds apart could fake a frozen incumbent).
The docs section `{#sql-gc-run}` (`docs/en/antalya/cas/operations/debugging.md:184`) never mentions the follower case.

Provenance: BACKLOG/gc.md#issue-2211-gc-run-follower-noop (fix bullet 1 and the docs bullet); decision record 2026-08-21 in the same section. The source calls the column `finish`; the log's column is `outcome`, reuse that name. Verified 2026-09-26 against d4be7f7045a and 0dbbd797792; issue #2211 still OPEN.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `SYSTEM CAS GC RUN` on a follower returns `outcome = 'NotALeader'`; on the leader `Success` or `Deferred`, using the same words as `cas_gc_log.outcome`
- [ ] #2 A stateless or integration test runs `GC RUN` on two replicas and checks both outcome words
- [ ] #3 `{#sql-gc-run}` states the leadership model in one sentence and lists the new column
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
First recorded: 2026-08-21 (50fa0d52a9f, by 'issue-2211-gc-run-follower-noop')

Issue #2211 is assigned to k-morozov (2026-09-26).

2026-10-16: raised. Soak CAS-213 (S47) hit it: SYSTEM CAS GC RUN sent to a non-leader silently did nothing and the harness waited in vain; operators are told to run it in the rejoin / decommission rerun guidance (PR #2574 docs now say: run it on the leader, is_leader = 1).

2026-12-01: done in the stabilization branch work/antalya-26.8/cas-stabilization-small-clean, commit e991ac44cb39 ("Return outcome in the SYSTEM CAS GC RUN result row"); not pushed yet. Spec and reviews: tmp/stab/batch-01/.

Delivered by the typed result row of PR 3122: `status` is `Ok`, `NotLeader` or `TooFewChanges`. Source commit `80144b0787bd` on the local branch `work/antalya-26.8/cas-stabilization-small-2` was not taken into https://github.com/Altinity/ClickHouse/pull/3167.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 src/Interpreters/InterpreterSystemQuery.cpp:2543-2544 result schema still has acquired_lease and deferred and no outcome column. Changes: impact:operability; impact:ux. Pointers stale: InterpreterSystemQuery.cpp:2358-2383 is now ~:2540-2560.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 4.5–7.5 h + CI.
Assessment: size S, estimate 4.5–7.5 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Append the outcome to the existing SQL row and pin its three values with a controlled two-mounter regression.
Finding: The log already classifies all three outcomes. SQL still omits the field, and 05020 reads the wrong tail columns.
Remaining work: Append a named `outcome` field after the compatibility columns and share the normal-return classification and its spelling with the log. Preserve the old column positions and log enum values. Handle both SQL entry paths through the common row writer.
Links: No prerequisite. Unblocks CAS-133's separate advisory leader identity work. CAS-296 tracks the command surface and CAS-213/S47 is the operational reproduction. Suitable for one stabilization commit.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-132
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: MAJOR for moving CAS from Experimental to GA (item М10, gate G4: pool is operable and verifiable).
What a user meets: Errors are masked: `MEMORY_LIMIT_EXCEEDED` is retried until the end of the window and turned into code 210; `GC RUN` on a non-leader silently does nothing.
Trigger and evidence: Issue #2211 for the `GC RUN` case; the rest from the task study.
Workaround today: None recorded.
This task's part: Adds an `outcome` column (`Success`, `NotALeader`, `Deferred`) to the `SYSTEM CAS GC RUN` result row (issue #2211); 1 d. Other tasks of the item: CAS-341, CAS-133.
Needs: Just the work.
---
<!-- COMMENTS:END -->
