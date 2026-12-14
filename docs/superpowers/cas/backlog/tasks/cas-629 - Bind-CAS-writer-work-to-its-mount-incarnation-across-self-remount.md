---
id: CAS-629
title: Bind CAS writer work to its mount incarnation across self-remount
status: To Do
assignee: []
created_date: '2026-12-12 20:17'
updated_date: '2026-12-14 16:55'
labels:
  - 'area:mounts'
  - 'area:write-path'
  - 'complexity:large'
  - 'risk:high'
  - 'confidence:solid'
  - 'origin:review'
dependencies: []
references:
  - docs/superpowers/reports/2026-12-12-cas-writer-admission-paused/STATUS.md
priority: high
type: bug
ordinal: 730000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Work admitted before a self-remount can still act after it: grant a manifest, start a namespace birth, install a reply into the successor's runtime, or delete with the successor's authority. This is the writer defect found under PR 3011 (https://github.com/Altinity/ClickHouse/pull/3011, closed 2026-12-12).

Fix by spec docs/superpowers/specs/2026-12-12-cas-writer-admission-across-remount-design.md (commit 6855c0447304, review converged): every transaction, build, ledger operation, duty and callback binds one immutable MountIncarnation (per-open domain, fence generation, live epoch pair) and acts only under it. Late requests equal a fenced zombie's. Plan: docs/superpowers/plans/2026-12-12-cas-writer-admission-across-remount.md (53 tasks, 9 phases).

PAUSED 2026-12-12 at Task 4 of 53 (owner). Branch fix/antalya-26.8/cas-writer-admission in worktree cas-pr1, from PR 3076 tip 7e36707c88cb plus the 44 stage-1 commits; Tasks 1-4 committed and reviewed (tip 64aa19205576), Phase 1 gates green. Full status, open items and resume steps: docs/superpowers/reports/2026-12-12-cas-writer-admission-paused/STATUS.md (with ledgers, task reviews and spec reviews in the same directory).

The PR waits for PR 3000 and PR 3076 to merge and is opened as a new PR (PR 3011 is closed).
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
2026-12-14: PR 3076 (https://github.com/Altinity/ClickHouse/pull/3076) merged into `antalya-26.8` as merge commit `328204eef0b9`. It carries the commits of PR 3000 and PR 2534, which GitHub marked merged at the same time. The wait named above ("waits for PR 3000 and PR 3076 to merge") is over. The story stays paused by the owner.
<!-- SECTION:NOTES:END -->
