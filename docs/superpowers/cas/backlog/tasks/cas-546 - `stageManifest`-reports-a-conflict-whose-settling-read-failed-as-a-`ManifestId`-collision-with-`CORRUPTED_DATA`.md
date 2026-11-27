---
id: CAS-546
title: >-
  `stageManifest` reports a conflict whose settling read failed as a
  `ManifestId` collision with `CORRUPTED_DATA`
status: To Do
assignee: []
created_date: '2026-11-27 00:33'
labels:
  - 'area:write-path'
  - 'origin:review'
  - 'confidence:solid'
  - 'complexity:small'
  - 'risk:low'
dependencies: []
references:
  - 'https://github.com/Altinity/ClickHouse/pull/2970'
  - tmp/intents/gaps/SPEC-STOP.md
priority: medium
type: bug
ordinal: 651000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
In `PartWriteTxn::stageManifest` a clean `412` whose settling read fails comes back as `Conflict` with nothing observed; the conflict arm treats every object that is not this manifest's body as a `ManifestId` collision and throws `CORRUPTED_DATA`.

Consequence: a transient read failure is reported as data corruption and the insert fails with a non-retryable code.

Exists before PR 2970; the PR does not touch it.

Fix direction: a `Conflict` with no observed object is a retry-later `NETWORK_ERROR` (210); only an observed different object is a collision.

Specified in section `#sep-stage` of `tmp/intents/gaps/SPEC-STOP.md`. CAS-238 fixes comments on the same arm.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A staged-manifest conflict whose settling read fails ends as retry-later `NETWORK_ERROR` (210), not `CORRUPTED_DATA` (gtest, red before the fix)
- [ ] #2 An observed object with different bytes under the same `ManifestId` is still `CORRUPTED_DATA`
<!-- AC:END -->
