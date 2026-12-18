---
id: CAS-646
title: >-
  GC blob decisions go through one merge path and the GC I/O pool layout is
  chosen by measurement
status: To Do
assignee: []
created_date: '2026-12-18 20:15'
labels:
  - 'area:gc'
  - 'complexity:large'
  - 'risk:medium'
  - 'confidence:solid'
  - 'needs:measurement'
  - 'origin:review'
dependencies: []
priority: low
type: task
ordinal: 749000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
The umbrella review of PR 3000 (parallel `HEAD` for garbage blobs, merged 2026-12-14 together with PR 3076) left four groups of findings for later (`tmp/pr3000-rework/umbrella-review/DISPOSITION.md`, last lines and rows 6, 18-26, 66). CAS-627 covers groups 11, 13-15. The observability groups 9, 10, 12 are out of scope here.

Open groups, checked at `antalya-26.8` `8d82ccf86e4c`:
- Merge refactor (groups 18-21, 66): one resolver in `HeldRecord`, an `OrderedRunEmitter`, one `applyDecision` for `settleBlob` and `resolveFresh`, trail events through an explicit callback. `OrderedRunEmitter` and `applyDecision` do not exist yet; the two callers keep their own copies.
- Pool scheduling (groups 22, 24): today one GC I/O pool, `io_pool` (`Gc/CasGc.cpp:452`), sized by `cas_gc_io_concurrency` (default 48, `ContentAddressedSettings.cpp:91`). Options: keep one pool with an in-flight counter, or split read-ahead (self-throttled) from jobs (bounded queue). Open question: what `cas_gc_io_concurrency` means with two pools. A slow oldest job idling the pool under `SlowDown` (group 24) is unmeasured.
- Inline `HEAD`s into jobs (groups 25, 26): reuse the job's `HEAD` for adoption; measure how often inline `HEAD`s happen first.
- Outage unwind (group 6): how long GC takes to drain after a store outage.

Related: CAS-627, CAS-635 (one round implementation for rebuild).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The merge refactor lands with the GC goldens unchanged
- [ ] #2 One pool against two pools is decided by an A/B at equal total concurrency on the yardstick, with the meaning of `cas_gc_io_concurrency` written down
- [ ] #3 Inline `HEAD` frequency is measured; the `HEAD`s move into jobs only if the measurement shows a gain
- [ ] #4 Outage unwind time is measured and recorded in `docs/en/antalya/cas/architecture/garbage-collection.md`
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
