---
id: CAS-214
title: Score recovered lease fences correctly in the soak
status: To Do
assignee: []
created_date: '2026-09-04'
updated_date: '2026-11-22 00:58'
labels:
  - 'user-impact:none'
  - 'area:soak'
  - 'confidence:solid'
  - 'origin:soak'
  - 'impact:operability'
  - quick-win
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:2-3d'
milestone: m-8
dependencies: []
references:
  - utils/ca-soak/soak/chaos.py
  - utils/ca-soak/soak/signals.py
  - utils/ca-soak/soak/run.py
priority: medium
type: bug
ordinal: 272000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A valid lease recovery can fail the soak checkpoint.

**Example.** After a 29-second pause against a 30-second lease, a clean remount was scored as a late PUT violation.

**Goal.** Accept a proven recovery while retaining the integrity gates.

**Details.**
- GCS soak `ca_live_20260904_r2`: a `both pause` of 29 s against a 30 s lease TTL fenced `ch2`; its ref lane went `CASRefNeedsRecovery`, then remounted normally.
- The data model matched byte for byte and fsck was clean, yet the checkpoint aborted the driver as a "LATE-PUT FENCING VIOLATION". `PAUSE` draws 5-60 s (`utils/ca-soak/soak/chaos.py:16`) against a 30 s TTL, and `CASRefNeedsRecovery` is a cumulative must-stay-zero counter (`soak/signals.py:94`, gate at `soak/run.py:871`), so one correct recovery keeps it nonzero forever.
- Options: classify a pause within 1 s of the TTL, or longer, as `freeze_long`; or exempt the counter when the lane has since remounted and the model matches.
- Provenance: BACKLOG/testing-and-ci.md#soak-harness-needsrecovery-after-near-ttl-pause; verified 2026-09-26 against 8b87aa15d21 (harness is not on antalya-26.6).
- Not a duplicate of CAS-162.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A pause at or beyond the lease TTL minus 1 s is scheduled or scored as `freeze_long`
- [ ] #2 A recovery that ends in a remount with a matching model does not fail the checkpoint; a lane still in `NeedsRecovery` does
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
First recorded: 2026-09-04 (69defeaac9e, by 'soak-harness-needsrecovery-after-near-ttl-pause')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:19
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: utils/ca-soak/soak/chaos.py:16 PAUSE still 5..60 s; soak/signals.py:94-95 keeps CASRefNeedsRecovery in LATE_PUT_VIOLATION_NOTES; soak/run.py:941 still aborts with 'LATE-PUT FENCING VIOLATION' when it moves; no remount exemption found.. Changes: impact:operability; label quick-win. Pointers stale: signals.py:94 is now the tuple start at 94-95; run.py gate moved from :871 to ~:941. worktree has no utils/ca-soak; checked master tree..
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 14–24 h.
Assessment: size S -> M, estimate 14–24 h (bucket 2-3d), complexity medium, risk low -> medium, certainty high.
Recommendation: schedule: Preserve hard integrity gates and give the recovery counter an exact lane-recovery oracle before changing its verdict.
Finding: A cumulative counter survives successful replay. Mount Live and the pause label alone cannot prove lane recovery.
Remaining work: For AC1, score the executed ClickHouse pause using its effective mount TTL minus 1 s and preserve target, actual duration and injected action in evidence. Keep RustFS pauses separate and preserve the single-replica targeting contract of the existing freeze action.
Links: CAS-162 can share lifecycle/fault telemetry and owns availability-window reporting. CAS-56 shares the lane replay oracle. Coordinate harness delivery with CAS-507.
Owner questions: 1. Should proven same-epoch replay qualify alongside proven new-epoch remount, or must it retain a separate failing verdict for this scenario?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-214
---
<!-- COMMENTS:END -->
