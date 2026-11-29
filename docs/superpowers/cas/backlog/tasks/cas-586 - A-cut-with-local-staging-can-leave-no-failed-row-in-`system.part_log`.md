---
id: CAS-586
title: "Record a failed part log row when a staged upload stops"
status: To Do
assignee: []
created_date: '2026-11-29 21:59'
labels:
  - 'user-impact:medium'
dependencies: []
priority: low
ordinal: 691000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A stopped merge or mutation upload can leave no failed part log row.

**Example.** With local staging, stand runs found no row for the stopped task.

**Goal.** Record the failure so operators can see it in `system.part_log`.

**Details.**
- When the upload of a merge or mutation is cut at the disk commit with local staging, `MergePlainMergeTreeTask::finish` writes no error row, so an operator cannot see from `system.part_log` that the task was stopped (the server log has the line).
- Observed in the stand runs of 2026-11-28 (tmp/soak-2970/spike-port-2/REPORT.md: S1, S2 and the replicated S3 leave no part_log row with local staging).
- Upstream code path; check `MutatePlainMergeTreeTask` and the replicated tasks too.
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
