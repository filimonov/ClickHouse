---
id: CAS-601
title: Verify that no cas_unit_* directory remains after a full CAS gate run
status: To Do
assignee: []
created_date: '2026-11-30 23:09'
updated_date: '2026-12-26 13:28'
labels:
  - 'user-impact:none'
  - 'area:testing'
  - 'risk:low'
  - 'needs:measurement'
dependencies:
  - CAS-349
priority: low
ordinal: 706000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Run the full `CAS*` gate and list leftover `cas_unit_*` directories.

**Why.** Leftover `cas_unit_*` directories exhausted the inodes of the host tmpfs on 2026-10-08. The fixtures now remove their directories through `ownedByDirectory`, and the guard reports a failed removal.

**Goal.** Confirm the effect in a release and an ASan build with `TMPDIR` set to a fresh directory.

**Details.**
- Split from CAS-349 on 2026-12-01 (that task keeps: the guard reports a failed removal on `stderr` and the four helper sites use it).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 No `cas_unit_*` directory remains under `TMPDIR` after a full `CAS*` gate run, release and ASan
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
2026-12-23: code is on the local branch `fix/antalya-26.8/cas-backlog-tails` (b67610b4303b). Release: 0 directories left. ASan: 46 left, from death-test children that end without destructors. Keep open for ASan. The `CAS*` unit gate is green on 88cdde0aa2f3, release and ASan.

2026-12-26: the code is in `antalya-26.8` since 2026-12-24: PR 3188 (https://github.com/Altinity/ClickHouse/pull/3188), merge commit `a92b39a03c1f`. The task stays open for the part named in the note above.
<!-- SECTION:NOTES:END -->
