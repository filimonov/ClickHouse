---
id: CAS-637
title: Classify read outcomes once for GC rebuild and fsck
status: To Do
assignee: []
created_date: '2026-12-16 17:17'
updated_date: '2026-12-22 12:04'
labels:
  - 'area:gc'
dependencies: []
priority: medium
ordinal: 738000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
The ref-log walk of the rebuild and the late recheck of fsck each classify a failed read on their own: a transient `CORRUPTED_DATA` is taken for a broken record, `UNKNOWN_FORMAT_VERSION` becomes a hold, a lagging manifest `GET` becomes "body absent". fsck counts an object as missing when its late recheck could not finish; design with three answers in `tmp/intro/recheck/M3-DESIGN.md`. Also the cursor below the adopted one after a lost folded log (D8) and a second manifest grant through one `PartWriteTxn` after promote (D9, no SQL path). Findings D4, D8, D9.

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
PR 3144 merged 2026-12-21 (`0907c6aae2a5`) with this limitation open. The external review of PR 3144 (https://github.com/Altinity/ClickHouse/pull/3144#pullrequestreview-6437096170, items 1a and 1b) names two cases: a store read that throws `CORRUPTED_DATA` (for example `CasRequests::mint` on an invalid ETag) inside `walkRefChain` is caught by `ownerChangesAbove` as a malformed record and ends the chain, so the rebuild commits a cursor past removal records; `resolveRefCursorSuccessor` turns `UNKNOWN_FORMAT_VERSION` into Hold, which `ownerChangesAbove` maps to the same chain end. Result: unaccounted space, no data loss. The owner prepares the follow-up PR.

2026-12-21: PR 3144 merged (0907c6aae2a5) without this. Taken into the review follow-up (spec in preparation, branch from the head of PR 3167): review items 1a and 1b (a store read error and UNKNOWN_FORMAT_VERSION at cursor resolution must fail the rebuild).

2026-12-21: a worked design for the rest of this task exists as section A1 of docs/superpowers/specs/2026-12-21-cas-review-findings-followup-design.md (read-boundary conversion to a new error code for an invalid store answer, narrow chain-end causes, unknown enum handling), reviewed three times against 87a4515908ab; cause census and test inventory in docs/superpowers/specs/2026-12-21-cas-review-findings-followup-evidence.md. Owner decision 2026-12-21: not taken into a follow-up PR now, the case is exotic; pick the design up from there when this task is scheduled.

OWNER 2026-12-21: deferred. The A1 design converged in three review rounds but is large for a narrow trigger: a new error code in the shared ErrorCodes.cpp, conversion at five read points, 69 test sites that inject CORRUPTED_DATA, open decisions 1, 2 and 6 of the main spec. Record, reviews and ledgers: docs/superpowers/cas/reports/2026-12-21-review-followup/README.md and the files it lists.

2026-12-22: pull requests https://github.com/Altinity/ClickHouse/pull/3167 (`6501593e0a74`) and https://github.com/Altinity/ClickHouse/pull/3178 (`f01c900fadda`) merged into `antalya-26.8`; neither carries this task. The whole A1 design is still to do (deferred by the owner on 2026-12-21): read-boundary conversion to a new error code, narrow chain-end causes. Record: `docs/superpowers/cas/reports/2026-12-21-review-followup/`. Back to To Do.
<!-- SECTION:NOTES:END -->
