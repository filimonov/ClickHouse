---
id: CAS-577
title: >-
  Upload guard after the move to a newer base: respect the cancellation blocker
  and enable the merge upload stop
status: Done
assignee: []
created_date: '2026-11-27 18:31'
updated_date: '2026-11-29 21:58'
labels:
  - 'area:write-path'
  - 'area:upstream'
  - 'origin:review'
  - 'confidence:solid'
  - 'complexity:small'
  - 'risk:low'
dependencies: []
references:
  - docs/superpowers/specs/2026-11-27-cas-upload-guard-design.md
  - tmp/intents/gaps/B-UPLOAD-GUARD-astra.md
priority: medium
type: task
ordinal: 682000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
The CAS upload guard (design `docs/superpowers/specs/2026-11-27-cas-upload-guard-design.md`) is built on a base without upstream's merge cancellation predicate (`ThreadGroup::setQueryCancellationPredicates`, https://github.com/ClickHouse/ClickHouse/pull/113939) and without `ThreadStatus::QueryCancellationBlocker` (https://github.com/ClickHouse/ClickHouse/pull/130818). A base that has them needs two additions and nothing redone.

Two checks fire by themselves on such a base: `static_assert`s in `CA/Backend/CasOwner.cpp` stop the build, and the strict `xfail` test `test_sigterm_during_merge_upload_exits_fast` in `tests/integration/test_cas_upload_guard` starts to pass and fails the run.

Work:
- Omit the stop check of the upload guard when a cancellation blocker is active on the publishing thread before the fan-out; add a unit test.
- Remove the `xfail` mark; add the same test for `SYSTEM STOP MERGES`.
- Remove the two `static_assert`s.
- Remove from `docs/en/antalya/cas/operations/troubleshooting.md` the sentence that a merge's or a mutation's upload is not stopped.

Dependency of the task that moves CAS to a newer upstream base.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The build has no base-move static_assert left
- [ ] #2 A cancelled merge's upload is cut at shutdown and at SYSTEM STOP MERGES
- [ ] #3 A body upload inside an active cancellation blocker is not cut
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
Done in https://github.com/Altinity/ClickHouse/pull/2974 (head b5edc12cfc0, 2026-11-29): uploadStopCheck returns an empty stop under QueryCancellationBlocker (isActive), the two compile-time tripwires are removed, and a merge's and a mutation's upload is cut (integration tests in test_cas_request_window; body cut about 0.1 s after SYSTEM STOP MERGES).
<!-- SECTION:NOTES:END -->
