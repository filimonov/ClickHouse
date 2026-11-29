---
id: CAS-46
title: "Keep durable retry work for failed manifest cleanup"
status: To Do
assignee: []
created_date: '2026-08-03'
updated_date: '2026-11-22 00:58'
labels:
  - 'user-impact:medium'
  - 'area:gc'
  - 'confidence:solid'
  - 'origin:soak'
  - 'impact:cost'
  - groomed-20261121
  - grooming-20261121-changed
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:large'
  - 'difficulty:high'
  - 'risk:high'
  - 'estimate:more'
milestone: m-1
dependencies: []
references:
  - CA/Gc/CasGc.cpp
documentation:
  - docs/superpowers/specs/2026-09-25-cas-gc-rounds-in-minutes-design.md
priority: medium
type: enhancement
ordinal: 56000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Manifest cleanup runs after the GC round commits and has no durable retry queue. Limiting it can strand work.

**Example.** A 24-hour soak with a 5000-entry cap left 110,218 unreachable manifests.

**Goal.** Record cleanup debt durably so rounds can stop and retry safely.

**Details.**
- The post-CAS `manifest_deletes` phase is one-shot: the intake cursor that discovered each `-1` commits in the same round's CAS, before the deletes run, so a declined entry is never re-derived.
- The phase is therefore deliberately unbudgeted (`CA/Gc/CasGc.cpp:1094-1100`).
- A 24 h soak with a 5000 cap left 112,518 entries skipped, 110,218 unreachable (FAIL); uncapped, 223,714 drained in-round (PASS); the knob was removed by owner decision.
- The historical orphan sweep drained ~100 objects per round; current pacing and eligibility differ.
- Spec C1's deadline does not list this phase, so a round cannot stop inside it.
- Correction: do not move edge consumption after deletion: replay needs the manifest body to derive the decrement.
- Instead, record durable cleanup debt separately from the adopted ref cursor.
- Provenance: BACKLOG/gc.md#gc-mf-cleanup-durable-retry (soak-t6b-report); verified 2026-09-26 against aefe80eba98 (cas-gc-rebuild) and altinity/antalya-26.6.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A round cut by the deadline inside manifest cleanup leaves the rest discoverable, and the next round deletes it
- [ ] #2 A soak burst of 200k owner-removed manifests drains with zero unreachable at checkpoint
- [ ] #3 A backend error in the post-CAS tail (GC cleanup after the round commit) is recorded and does not fail the committed round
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
First recorded: 2026-08-03 (d63e0d1f5b3, by 'gc-mf-cleanup-durable-retry')

2026-10-13: relation to CAS-358. An owner-removed manifest whose post-CAS delete failed is outside the owned set, but the sweep's rule (1) retains it until its build epoch closes (next remount), so the sweep is the eventual reclaimer, not a timely retry. The durable retry here is still needed.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:09
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: Gc/CasGc.cpp:1469-1500 manifest_deletes phase has no deadline check (deadline_ms appears only at :434/:451 janitor and :2488/:2960 intake); intake cursor still commits in the round's gc/state CAS before the phase. Changes: impact:cost. Pointers stale: CA/Gc/CasGc.cpp:1094-1100 is now the manifest_deletes phase at about :1469..
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: M -> L (label updated). Estimate: 7.5–10.5 d.
Assessment: size M -> L, estimate 7.5–10.5 d (bucket more), complexity high, risk medium -> high, certainty high.
Recommendation: rewrite the task: Specify durable acknowledgement of body cleanup while preserving the existing order of edge adoption and deletion.
Finding: Fold adopts decrements before delete. Persist and acknowledge cleanup debt independently of the ref cursor.
Remaining work: Keep the intake cursor atomic with the decrements. Deleting the body first would deprive replay of the source for the decrement. Put a carry of full manifest IDs and their adoption proof under the adopted fold seal, using bounded pages or immutable runs and exact reads. Add new work only with the adopted decrement and preserve unresolved IDs across suppressed rounds, leader loss and ref-log trim.
Links: CAS-358 tunes the independent orphan sweep. Coordinate durable pins with CAS-386, phase budgets with CAS-47, and delete accounting with CAS-7. No hard backlog prerequisite for design. The protocol belongs in a dedicated PR.
Owner questions: 1. For AC3, should an explicit GC invocation return committed-with-cleanup-error or return the typed cleanup exception while separately reporting the fold as committed?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-46
---
<!-- COMMENTS:END -->
