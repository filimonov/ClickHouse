---
id: CAS-184
title: "Keep the ref lane recoverable when occupant classification fails"
status: To Do
assignee: []
created_date: '2026-08-21'
updated_date: '2026-11-22 10:07'
labels:
  - 'user-impact:medium'
  - 'area:ref-ledger'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - groomed-20261121
  - 'groom-20261121:rewrite'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:2-3d'
  - '26.6:out-by-freeze'
milestone: m-8
dependencies: []
references:
  - R/Pool/CasRefLedger.cpp
priority: medium
type: bug
ordinal: 241000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A temporary error while classifying a ref-log conflict can block writes until remount.

**Example.** A conflict occupant is read, but classification fails; the lane becomes `Faulted`.

**Goal.** Keep the exact attempt wedged for a later read. Report proven interference through the anomaly policy.

**Details.**
- Historical description below: the unreadable-without-occupant case now wedges; classification exceptions still fault. The proposed blanket anomaly callback is unsafe without proof of interference.
- Historically, the "occupant unreadable" arm set the lane `Faulted` and counts `CASRefAppendOccupantUnreadable` (`R/Pool/CasRefLedger.cpp:3814-3818`) but never calls `on_impossible_interference`.
- The sibling foreign-occupant arm did (`:3868-3874`), which triggered automatic remount. The old unreadable arm left a `Faulted` lane that needed an operator.
- Provenance: BACKLOG/ref-protocol.md#lane-residuals-2031-cas-017 residual 2. Verified 2026-09-26 against b1c34d03479 and 0dbbd797792 (counter at :3777 there).
- Update 2026-11-21: The arm no longer sets `Faulted`: it wedges the lane (`CasRefLedger.cpp:3208-3213`, `:4306-4311`) and the next attempt's read decides. The open question is whether a persistently unreadable occupant ever reaches `on_impossible_interference`; the task needs that restated before work.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A transient classification error retains the attempt and can recover on a later read; a test checks the cause.
- [ ] #2 Proven foreign bytes invoke `on_impossible_interference`; an unnamed occupant remains wedged.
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
First recorded: 2026-08-21 (7a9b839cd49, by 'lane-residuals-2031-cas-017')

2031-triage CAS-017: residual 2 (a `Faulted` lane with no automatic remount).

2026-10-08: PR 10 v2 (branch `fix/antalya-26.6/cas-ref-lane-fault-latch-squash`): any occupant but our own bytes is one fault, latched first. Independent of the other series PRs; opens on command.

2026-11-17: PR 2831 commit 4a06eabac6c faults the lane on an undecodable tombstone occupant only. Whether the append-id occupant path reaches `on_impossible_interference` was not checked.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: rewrite (medium). Evidence: Pool/CasRefLedger.cpp:3208-3213 and :4306-4311: the unreadable-occupant arm now wedges the lane (not Faulted), counts CASRefAppendOccupantUnreadable and fails the chunk as outcome-unknown; the comment at :4300-4305 calls the arm quiet by construction and does not call on_impossible_interference. Changes: description: Update paragraph appended. Pointers stale: the premise 'sets the lane Faulted' is gone: the arm wedges; CasRefLedger.cpp:3814-3818 moved to :3208-3213 / :4306. Would settle it: whether a later settling read still escalates a persistently unreadable occupant to on_impossible_interference.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: rewrite -> rewrite (high), unchanged.
Size: S -> M (label updated). Estimate: 10–15 h + CI.
Assessment: size S -> M, estimate 10–15 h (bucket 2-3d), complexity medium, risk low -> medium, certainty high.
Recommendation: rewrite the task: Keep unnamed occupants wedged, preserve automatic remount for proven foreign bytes, and fix the terminal lane left by transient classification failure.
Finding: Malformed bytes already schedule remount. Missing reads stay wedged, while a transient classification error still faults the lane.
Remaining work: Rewrite the criterion by evidence class. In `CasRefLedger::commitRefChunk`, preserve the exact attempt as a wedge on transient classification errors and report the error as an unresolved outcome, preserving its cause. Build on the existing same-key resolver and the tombstone deferral rule. Keep mount-wide anomaly handling for fetched bytes that prove interference.
Links: CAS-68 can expose per-namespace wedge state for persistent failures. CAS-380 owns mount-fault latch ordering on proven anomalies.
Owner questions: 1. For persistent unreadability, keep the lane blocked with an operator signal, or define a distinct recovery policy with a positive trigger? 2. If transient classification failure becomes recoverable on 26.8, also port that targeted fix to 26.6?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-184
---

author: freeze-26.6-20261122
created: 2026-11-22 10:07
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences, understood and safe fix).
Workaround: Restart or remount the disk.
Consequences: A transient read failure while classifying a ref-log conflict leaves the namespace lane terminal.
Exposure: Read failures during an append conflict.
Fix: Not written; the 26.6 prototype `b9a51702188` is unsuitable as a port.
Effect on this task: The 26.6 port question is answered no; the task continues for 26.8.
---
<!-- COMMENTS:END -->
