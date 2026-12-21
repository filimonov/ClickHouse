---
id: CAS-636
title: Show and control a queued GC rebuild
status: In Progress
assignee: []
created_date: '2026-12-16 17:17'
updated_date: '2026-12-21 17:21'
labels:
  - 'area:gc'
dependencies: []
priority: medium
ordinal: 737000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
`SYSTEM CAS GC REBUILD` answers `Queued`; a failed round, `STOP` or a restart drops the request and only the server log says so. `system.cas_gc` has no field for a waiting request. `STOP`, `START` and a second `REBUILD` wait behind a manual `RUN` that waits behind the rebuild. Tables counted at the end of the ref chain are reported only by a WARNING. A provably dead precommit without a body is skipped by the fold and refused by the rebuild. Findings D1, D3, D5, D17.

Source: review of pull requests 3121-3144 (2026-12-16), list `tmp/intro/recheck/OPEN-FINDINGS.md` and reports beside it. Owner rule of 2026-12-16: only defects that can hit a user are fixed in the pull requests; refactoring and rare corner cases wait here.
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->

## Implementation Notes

<!-- SECTION:NOTES:BEGIN -->
PR 3144 merged 2026-12-21 (`0907c6aae2a5`) with this limitation open. Review item 3 of https://github.com/Altinity/ClickHouse/pull/3144#pullrequestreview-6437096170: `gcStop` takes `lifecycle_mutex` before `requestStop`, and `gcStart` holds `lifecycle_mutex` while it waits for `gc_scheduler_mutex`, so `STOP` cannot signal a round queued behind a rebuild. Review item 2 (condemned rows without a deletion intent are dropped by a planned `REBUILD`; no warning) goes into the follow-up PR of the owner.

2026-12-21: PR 3144 merged (0907c6aae2a5) without this. Taken into the review follow-up (spec in preparation, branch from the head of PR 3167): review item 3 (STOP behind START) and item 5 (coalesced requests, silent drop on STOP, is_leader as a local hint).
<!-- SECTION:NOTES:END -->
