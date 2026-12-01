---
id: CAS-546
title: Report an unreadable manifest conflict as a network error
status: To Do
assignee: []
created_date: '2026-11-27 00:33'
updated_date: '2026-12-01 06:06'
labels:
  - 'user-impact:low'
  - 'area:write-path'
  - 'origin:review'
  - 'confidence:solid'
  - 'complexity:small'
  - 'risk:low'
  - 'stab-20261201:skipped'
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
**Problem.** A failed read after a manifest conflict can be reported as data corruption.

**Example.** A `412` followed by a failed settling read can produce `CORRUPTED_DATA`.

**Goal.** Report a retryable network error unless a different object was actually observed.

**Details.**
- `PartWriteTxn::stageManifest` handles a clean `412` whose settling read fails as `Conflict` with no observation. Its conflict arm treats anything other than this manifest's body as a `ManifestId` collision and throws `CORRUPTED_DATA`.
- A transient read failure therefore gets a non-retryable corruption code. This predates PR 2970; the PR did not change it.
- Return retry-later `NETWORK_ERROR` (210) when `Conflict` has no observed object. Keep the collision error for an observed different object.
- See `#sep-stage` in `tmp/intents/gaps/SPEC-STOP.md`. CAS-238 fixes comments on the same arm.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A staged-manifest conflict whose settling read fails ends as retry-later `NETWORK_ERROR` (210), not `CORRUPTED_DATA` (gtest, red before the fix)
- [ ] #2 An observed object with different bytes under the same `ManifestId` is still `CORRUPTED_DATA`
<!-- AC:END -->

## Implementation Notes

<!-- SECTION:NOTES:BEGIN -->
2026-12-01: implemented in the stabilization batch 6 and removed at the final code review. Turning a manifest conflict with no observed object into a retry-later NETWORK_ERROR changes outcomes the task does not name: a CHECK TABLE that regenerates checksums.txt fails the query where it returned a failed check row; part loading enters its retry loop where it marked the part broken; a replicated ATTACH rolls a detached part back differently; a cancelled relink fetch logs at Information instead of Error. Next attempt needs a decision for each of these callers first. Review: tmp/stab/batch-06/final/FINAL-REVIEW-sol.md.
<!-- SECTION:NOTES:END -->
