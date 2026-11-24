---
id: CAS-534
title: >-
  GC walk: a mid-log ManifestBodyMissing hold in pass 1 leaves the life to be
  walked again in pass 2 of the same round
status: To Do
assignee: []
created_date: '2026-11-24 09:29'
labels: []
dependencies: []
ordinal: 639000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Found while implementing manifest read-ahead (2026-11-24, cas-pr1 at 1f844e18a12, before that change). A hold raised in the middle of a ref log's edges (ManifestBodyMissing) during pass 1 leaves the namespace's expected key set, so pass 2 of the same round walks the same life again. Seen at gc_io_concurrency 16: a duplicate anomaly, one extra ref-log take, one extra manifest take and a third GET of the held manifest. Not checked: what the round records if the missing body appears between the two walks (the first walk held, the second applies). The new read-ahead tests place their holds in pass 2 to stay independent of this.

To do: reproduce in a unit test at widths 1 and 16; decide whether a held life must be final for the round; check the appearing-body case for consistency of staged deltas.
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
