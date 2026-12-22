---
id: CAS-612
title: Correct two stale comments in S3Common.h
status: Done
assignee: []
created_date: '2026-12-01 04:06'
updated_date: '2026-12-22 12:04'
labels:
  - 'area:upstream'
  - 'risk:low'
  - 'difficulty:low'
  - 'stab-20261201:batch-5'
dependencies: []
priority: low
type: docs
ordinal: 717000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
The comment above `S3::isPreconditionFailedError` says the policy is shared by "the CA conditional delete/copy paths". No copy path calls it; the callers are the retry strategy, the failure logging of `WriteBufferFromS3` and the conditional remove in `S3ObjectStorage`. It also says over-matching only forces a revalidation, but a caller may skip a retry or change a log level. The comment above the error-name classifiers cites `CasRequestControl.cpp`, which no longer exists; their users are `classifyConditionalWriteResult` and `isDefinitelyRefusedWrite`. Rewrite both comments.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `git grep -n CasRequestControl -- src/IO` finds nothing.
- [ ] #2 The first comment names the three real callers and no copy path.
- [ ] #3 The second comment names both CAS callers, `classifyConditionalWriteResult` and `isDefinitelyRefusedWrite`, and says the classifiers are defined in `S3Common.cpp`.
- [ ] #4 The commit diff is comment lines of `S3Common.h` only.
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
Split from CAS-236.

2026-12-01: done in the stabilization branch work/antalya-26.8/cas-stabilization-small-clean, commit 03b9f9f0f381; not pushed yet. Spec and reviews: tmp/stab/batch-05/.

The change is in draft pull request https://github.com/Altinity/ClickHouse/pull/3167 as commit `bc71e3cf5386` (source commit `bfedbdecee4f` on the local branch `work/antalya-26.8/cas-stabilization-small-2` never reached `antalya-26.8`). Set Done when that pull request merges.

2026-12-19: the history of pull request 3167 was rebuilt into 41 commits (head `0154d3bbd588`); the commit hash above no longer exists on the branch. The change itself is unchanged: find it in the pull request by its subject.

2026-12-22: pull request https://github.com/Altinity/ClickHouse/pull/3167 merged into `antalya-26.8` as `6501593e0a74` (2026-12-22 06:24 UTC). Done.
<!-- SECTION:NOTES:END -->
