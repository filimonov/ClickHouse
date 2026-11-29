---
id: CAS-582
title: "Upstream fetch and move cancellation changes"
status: To Do
assignee: []
created_date: '2026-11-28 23:01'
updated_date: '2026-11-28 23:38'
labels:
  - 'user-impact:none'
dependencies: []
priority: medium
ordinal: 687000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Submit the shared fetch and move cancellation change upstream.

**Why.** The fork currently carries its own version of the change.

**Goal.** Carry the upstream commit after it merges and preserve its tests.

**Details.**
- The change of docs/superpowers/specs/2026-11-28-cas-merge-upload-stop-design.md (#fetch-move-commit) adds one commit of our own in shared code: a thread group and cancellation predicates for a replication fetch and a part move, plus `MovesList::cancelAll` at shutdown.
- It was written to go upstream as it is: it names nothing of CAS and its tests run on a plain S3 disk.
- Requirement: open a pull request to `ClickHouse/ClickHouse` with that commit (title on the model of 'Cancel replication fetches and part moves during S3 retries'), carry review changes back, and when it merges replace our commit by a cherry-pick -x of the upstream one.
- Follow-up upstream change, separate: worker-thread counters of `DownloadPart` and `MovePart` in `system.part_log` (model: upstream 6f270efd196).
- Origin: owner request 2026-11-29; consult docs master/tmp/intents/gaps/FETCH-MOVE-STOP-CONSULT-2-astra.md.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Upstream pull request is open with the commit and its non-CAS tests
- [ ] #2 After the upstream merge the fork carries the upstream commit, not its own copy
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
Conditions of the upstream submission, from the spec's limits: (1) a stopped byte fetch onto a plain S3 disk leaves the objects it already wrote (the ABORTED handler removes metadata and commits); upstream has `undoTransaction` for this (adf65afb314): the upstream version of the commit must use it and test that a previously successful PUT leaves no object; (2) objects left by a cancelled merge or mutation on a plain S3 disk are fixed upstream by PR 127813 (f76039cd11e) and ea9f08e4dee, not ported here; (3) the repeated Keeper wait of a zero-copy move reads none of the new predicates; (4) a poll inside a plain S3 body that is being sent with no retry is a separate upstream change; (5) follow-up: worker-thread counters in `system.part_log` rows of `DownloadPart` and `MovePart`.
<!-- SECTION:NOTES:END -->
