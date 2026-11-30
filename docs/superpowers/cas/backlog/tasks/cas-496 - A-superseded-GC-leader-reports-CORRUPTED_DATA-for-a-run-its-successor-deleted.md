---
id: CAS-496
title: Avoid misleading error logs after a GC leader loses authority
status: To Do
assignee: []
created_date: '2026-11-16 14:29'
updated_date: '2026-11-30 21:06'
labels:
  - 'user-impact:low'
  - 'area:gc'
  - 'origin:soak'
  - 'impact:operability'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:small'
  - 'difficulty:medium'
  - 'risk:low'
  - 'estimate:1d'
  - '26.6:out-by-freeze'
  - 'stab-20261201:skipped'
dependencies: []
priority: medium
type: bug
ordinal: 601000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A former garbage collection (GC) leader can log a misleading error after its successor takes over.

**Example.** In the 2026-11-16 soak, `ch1` reported `CORRUPTED_DATA` after `ch2` deleted old runs.

**Goal.** Report proven loss of authority at an appropriate log level.

**Details.**
- The missing-run classification was delivered in PR 2941.

The remaining question is scheduler log severity.
- Historical evidence and scope: Soak 2026-11-16 (evidence master/tmp/partb/soak/run2): ch1 was GC leader, its round stalled under chaos; ch2 took the GC lease, committed three rounds and deleted the objects of generations 39 and 40; ch1, still inside its superseded round, read gc/gen/39/attempt/39/blob_target/0/0, got 404 and ended the round with Error, code 246 CORRUPTED_DATA 'CAS source-edge run: object ... is absent' (CA/Gc/CasBlobInDegree.cpp openSourceEdgeRun, fail-closed).

Its next tick answered NotALeader.

Nothing was committed, data is safe.

Defect: the log says data corruption and <Error> 'CA GC round failed' where the leader only lost its lease.

The original request was to re-check the GC lease before reporting an absent run as corruption (the same rule as 'corrupt only under an unchanged _ckpt' in the ref chain reader) and end the round as fenced out.

Code predates PR 2831.
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->

## Implementation Notes

<!-- SECTION:NOTES:BEGIN -->
2026-12-01, stabilization batch 1: not taken as a small fix. The classification already shipped (PR 2941); the remaining scheduler severity change needs an owner decision and a way to tell a proved loss of authority from other ABORTED. Evidence: tmp/stab/batch-01/DOSSIER.md.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:26
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 Gc/CasBlobInDegree.cpp:418-421 openSourceEdgeRun still throws CORRUPTED_DATA 'CAS source-edge run: object {} is absent' on a null stream with no lease re-check or fenced-out outcome. Changes: impact:operability. Links: same family as CAS-372 (S8 deposed-leader false CORRUPTED_DATA, other throw site).
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: intent HEAD classifies the missing-run race correctly, but scheduled leadership loss still logs at Error and both delivery refs lack the fix.
Size: unset -> S (label updated). Estimate: 5–8 h + release ports.
Assessment: size S, estimate 5–8 h (bucket 1d), complexity medium, risk low, certainty high.
Recommendation: rewrite the task: Record the classification as delivered on intent HEAD and track scheduler severity and any release ports explicitly.
Finding: Intent HEAD emits Aborted for the pruned-run race; scheduled Error severity remains and both delivery refs lack the guard.
Remaining work: If the original Error-level complaint remains in scope, have the round carry a positively proved lost-authority reason into the scheduled catch and log that reason at Information or Debug. Keep the `Aborted` Finish and manual error propagation. Preserve Error for unchanged or unproved corruption and keep the outage heartbeat policy distinct.
Links: Overlaps the deposition part of CAS-372, whose missing-adopted-seal cut also has a guard on intent HEAD (`CA/Gc/CasGc.cpp:2163`, :5620). CAS-372's below-cursor inventory remains separate.
Owner questions: 1. Should the scheduler severity change ship in stabilization or be tracked separately from the delivered classification? 2. Which release lines need the classification port, 26.8, 26.6, or both?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-496
---

author: freeze-26.6-20261122
created: 2026-11-22 10:07
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences).
Workaround: None needed.
Consequences: A superseded GC leader logs `CORRUPTED_DATA` after an ordinary leader change (misleading diagnosis).
Exposure: GC leader changes.
Fix: 0.5-1 day per release port.
Effect on this task: The 26.6 port is dropped; the task continues for 26.8.
---

author: Claude
created: 2026-11-24 20:18
---
Partly delivered in PR 2941, merged into antalya-26.8 on 2026-11-24 as 5d403850d26 (commit e375d78cb55 'Classify an absent adopted run by one gc/state probe before raising'). The fold reads `gc/state` once before raising: a moved state ends the round `ABORTED`; `cas-gc-dryrun` and `cas-fsck` keep the absence as a refusal; an absent run under unchanged or unreadable state still raises `CORRUPTED_DATA`. Remains: the severity of the scheduler's log line for a leader that lost authority was not checked or changed.
---
<!-- COMMENTS:END -->
