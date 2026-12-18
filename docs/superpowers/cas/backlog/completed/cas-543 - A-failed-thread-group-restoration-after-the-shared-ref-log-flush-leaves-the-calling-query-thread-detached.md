---
id: CAS-543
title: >-
  A failed thread-group restoration after the shared ref-log flush leaves the
  calling query thread detached
status: Done
assignee: []
created_date: '2026-11-27 00:32'
updated_date: '2026-11-27 03:29'
labels:
  - 'area:ref-ledger'
  - 'area:write-path'
  - 'origin:review'
  - 'confidence:plausible'
  - 'complexity:medium'
  - 'risk:medium'
  - 'needs:spec'
dependencies: []
references:
  - 'https://github.com/Altinity/ClickHouse/pull/2970'
  - tmp/intents/gaps/AB-FINAL-REVIEW-r3-astra.md
  - tmp/intents/gaps/AB-FINAL-REVIEW-r4-astra.md
priority: high
type: bug
ordinal: 648000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
`CasRefLedger::runRefQueueLeader` switches the leader's thread into a per-tenure flush group with `ThreadGroupSwitcher` (`ThreadName::CAS_REF_FLUSH`). On return the switcher detaches from the flush group and reattaches the caller's group; if that reattach fails, `ThreadGroupSwitcher` logs and swallows the failure.

Consequence: the append succeeds, but the `INSERT` thread returns with no query group: no cancellation predicate and no query memory accounting. A later blob publication on that thread, or on a worker it submits, passes the stop check. If the leader runs inside an outer `ThreadGroupSwitcher` (a pipeline worker, `PipelineExecutor`), the outer switcher later finds the wrong group and throws `LOGICAL_ERROR`: an exception in a release build, an abort in debug and sanitizer builds or with `abort_on_logical_error`. Trigger: an attach failure on the way back (failpoint `attach_to_group_failure`); the existing test injects the failure on entry only.

New in PR 2970 (the flush group is added there).

Fix direction, needs a design: run the shared flush in a neutral context without detaching the calling query thread, or handle a failed restoration explicitly while keeping the outcome of every item already committed.

Reported in `tmp/intents/gaps/AB-FINAL-REVIEW-r3-astra.md` (finding 3) and `AB-FINAL-REVIEW-r4-astra.md` (finding 1).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A design is recorded: where the shared flush runs and what a failed restoration does
- [ ] #2 A test enables `attach_to_group_failure` after the leader entered the flush group and before it returns: the caller is attached to its query group afterwards, or the failure surfaces to it, and every committed item keeps its outcome
- [ ] #3 The same test under an outer `ThreadGroupSwitcher` produces no `LOGICAL_ERROR`
<!-- AC:END -->

## Implementation Notes

<!-- SECTION:NOTES:BEGIN -->
2026-11-27: obsolete. The separate flush thread group was removed from PR 2970 before merge (working-branch commits 9ba4e922c80, cadbd0a5251): the leader flushes in its caller's thread group again, so there is no detach or restoration on the flush path. Reason for the removal: each flush wrote a system.query_thread_log row on detach and stateless test 05023_query_thread_log_progress_per_query failed on the CAS lanes. What the group was meant to give (one query's kill does not fail other queries' items in a batch) is the upstream finalizer or cancellation mask task CAS-565.
<!-- SECTION:NOTES:END -->
