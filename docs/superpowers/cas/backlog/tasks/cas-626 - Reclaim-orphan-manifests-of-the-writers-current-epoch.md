---
id: CAS-626
title: Reclaim orphan manifests of the writer's current epoch
status: To Do
assignee: []
created_date: '2026-12-09 12:15'
updated_date: '2026-12-09 12:15'
labels:
  - 'area:gc'
  - 'origin:soak'
  - 'complexity:large'
  - 'risk:high'
  - 'confidence:solid'
  - 'needs:spec'
  - 'user-impact:low'
dependencies:
  - CAS-624
references:
  - >-
    docs/superpowers/reports/2026-12-09-cas-s11-orphan-manifest-after-refused-precommit.md
priority: medium
type: bug
ordinal: 727000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A manifest body with no ref-log record, written in the writer's current epoch, is never deleted on a server that does not restart.

**Example.** S11 soak run `w2s11-T-r2` (2026-12-09): one 2871-byte manifest of an aborted `INSERT` on `ch1` (writer epoch 1) stayed unreachable through 9 forced rounds and the drain; fsck reported 1 unreachable object.

**Cause.**
- `manifestDeletionPremise` retains every manifest whose writer epoch is not strictly below the epoch of the sealed fold cursor (`Gc/CasOrphanManifestSweep.cpp`). The rule is deliberate: within the current epoch the sweep cannot tell an orphan from a build in flight.
- After a restart the body still waits for `orphan_manifest_sweep_interval_sec` (3600).
- The fold cannot take it: no ref-log record names it.

**Size.** Bounded by the number of aborted builds whose precommit outcome is uncertain; unbounded in time. After CAS-624 only truly ambiguous appends (request sent, answer unknown) produce such bodies.

**Goal.** A new deletion premise for current-epoch orphans, with its safety argument, or a recorded decision that the bound is acceptable.

**Also seen in the same run.** The one sweep page that covered the key retained the whole namespace because `gc_round_sweep_recovery_op_budget` ran out (`retained_work_budget=1`, `skipped=1000`). Decide whether a budget stop may advance the cursor past unexamined keys.

**Provenance.** Listed only under "Not in this spec" of `docs/superpowers/specs/2026-12-03-cas-orphan-sweep-premise-first-design.md`. Trace: `tmp/pr3000-rework/results/s11-orphan-manifest.md`. Related: CAS-36, CAS-358, CAS-387.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A spec states the premise under which a current-epoch manifest with no ref-log record is deleted, and why a build in flight is never taken
- [ ] #2 A test leaves such a body without a restart and sees GC delete it within a stated number of rounds
- [ ] #3 The behavior of a sweep page that runs out of recovery budget is decided and tested
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
