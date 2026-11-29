---
id: CAS-120
title: "Account for probe objects left by interrupted mounts"
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-11-22 01:00'
labels:
  - 'user-impact:low'
  - 'area:fsck'
  - 'area:mounts'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'estimate:2-3d'
milestone: m-7
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Backend/CasSentinelProbe.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Backend/CasProbe.cpp
priority: low
type: enhancement
ordinal: 158000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** An interrupted mount can leave small probe objects in the pool.

**Example.** A hard kill during the capability probe can leave objects under `<pool>/_probe/<u128hex>/`.

**Goal.** Count or safely remove stale probe objects.

**Details.**
- Historical task detail and provenance follow:

`runCapabilityProbe` deletes its two keys on every exit path, so debris appears only after a hard kill mid-probe: two tiny
objects under `<pool>/_probe/<u128hex>/`, bounded by crashed mounts. Nothing reclaims or reports them: the bootstrap
residual scan skips `_probe/` on purpose (`CA/Backend/CasSentinelProbe.cpp:17-37`; `CA/Pool/CasPool.cpp:408-409`), and fsck
classifies only blob-plane keys. Bytes are negligible; the class is simply invisible.

Provenance: BACKLOG/operability-and-introspection.md#mpu-and-probe-debris-unaccounted (probe half; 2031-triage CAS-082); verified 2026-09-26 against dd0ed2f263a and 0dbbd797792.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 fsck reports a `probe_debris` count, or `Pool::open` deletes `_probe/` entries older than a fixed threshold
- [ ] #2 A test kills a probe midway and shows the leftover is counted or removed on the next mount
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
First recorded: 2026-09-26 (filed during the Backlog.md migration; no earlier trace in docs/superpowers history)

Identifier trace: the earliest docs mention of `runCapabilityProbe` is 2026-07-12 (e1e76106f40); the finding itself has no record before this migration, so the creation date stays 2026-09-26.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: cas-pr1 Tools/CasFsck.cpp has no _probe or probe_debris reference. Changes: none. Would settle it: whether Pool::open now sweeps _probe/ (second alternative of AC #1).
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 11–17 h.
Assessment: size S -> M, estimate 11–17 h (bucket 2-3d), complexity medium, risk low, certainty high.
Recommendation: schedule: Report observed probe scratch in read-only fsck and describe how to interpret the count on an active pool.
Finding: The current battery uses one token key. Intent-rights scratch is also skipped. Count observations without deleting.
Remaining work: Add an advisory `probe_debris` count to the whole-pool fsck summary and SQL descriptor table. Count keys inside the slash-delimited reserved prefixes, including legacy scratch shapes. Reuse a shared generic probe-prefix accessor in `Layout`, bootstrap, mount and migration. Use the existing deadline-bound paged walk for the generic prefix and count intent scratch at the two existing skip points, without an extra intent LIST.
Links: CAS-11 can reuse this class for byte inventory. CAS-119 covers incomplete multipart parts, which are a separate inventory gap. CAS-371 concerns the unrelated `roots/<srid>/` disk access probe. No prerequisite.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-120
---
<!-- COMMENTS:END -->
