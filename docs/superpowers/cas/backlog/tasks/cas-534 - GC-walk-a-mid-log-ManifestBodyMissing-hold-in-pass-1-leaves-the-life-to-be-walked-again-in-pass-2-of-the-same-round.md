---
id: CAS-534
title: Avoid walking a held namespace twice in one GC round
status: To Do
assignee: []
created_date: '2026-11-24 09:29'
labels:
  - 'user-impact:low'
dependencies: []
ordinal: 639000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Garbage collection can walk a held namespace twice in one round. This repeats requests and reports the same anomaly twice.

**Example.** At `gc_io_concurrency` 16, a missing manifest caused one extra ref-log take, one extra manifest take and a third `GET` of the manifest.

**Goal.** Decide whether a hold must end the namespace walk for the round. Verify staged changes remain consistent if the missing body appears between walks.

**Details.**
- Found on 2026-11-24 while implementing manifest read-ahead, at `cas-pr1` commit `1f844e18a12`, before that change.
- A mid-log `ManifestBodyMissing` hold in pass 1 leaves the namespace's expected key set. Pass 2 walks that life again in the same round. `Gc/CasGc.cpp:3712` sets the hold; `:3927-3937` selects unfinished walks by expected key.
- It was not checked what the round records when the first walk holds and the second applies after the body appears. New read-ahead tests place holds in pass 2 to stay independent of this behavior.
- Reproduce at widths 1 and 16 and test the appearing-body case.
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
