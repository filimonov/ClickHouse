---
id: CAS-605
title: Fix the cas_log comment that says the log is off by default
status: Done
assignee: []
created_date: '2026-12-01 04:06'
updated_date: '2026-12-19 00:15'
labels:
  - 'area:docs'
  - 'risk:low'
  - 'difficulty:low'
  - 'stab-20261201:batch-5'
dependencies: []
priority: low
type: docs
ordinal: 710000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
The comment above `ContentAddressedLogElement` says the log is off by default and enabled for soak and CI, and that the set of events is exhaustive. The shipped `programs/server/config.xml` has an uncommented `<cas_log>` section, and the `SystemLog` description says "Enabled by default". Delivery is best effort: the sink skips a row when the context has expired or the log is absent, and the queue drops rows when it is full. Rewrite the comment to say what the code does.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `git grep -n "off by default\|B170\|exhaustive\|POD" -- src/Interpreters/ContentAddressedLog.h` finds nothing.
- [ ] #2 The comment names the `<cas_log>` section of `programs/server/config.xml` and calls the log best effort.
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
2026-12-01: done in the stabilization branch work/antalya-26.8/cas-stabilization-small-clean, commit 1ccd9d4bd5c6; not pushed yet. Spec and reviews: tmp/stab/batch-05/.

The "off by default" comment is gone from `src/Interpreters/ContentAddressedLog.h`. Source commit `cfbddfffff74` on the local branch `work/antalya-26.8/cas-stabilization-small-2` was not taken into https://github.com/Altinity/ClickHouse/pull/3167.
<!-- SECTION:NOTES:END -->
