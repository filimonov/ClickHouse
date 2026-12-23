---
id: CAS-490
title: Decide whether generation upgrades need a rolling mode
status: To Do
assignee: []
created_date: '2026-11-15 14:38'
updated_date: '2026-12-23 11:35'
labels:
  - 'user-impact:medium'
  - 'area:formats'
  - 'complexity:small'
  - 'risk:high'
  - 'confidence:plausible'
  - 'impact:availability'
  - 'needs:decision'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:half-day'
  - 'ga-20261122:major'
milestone: m-9
dependencies:
  - CAS-487
priority: medium
type: design
ordinal: 595000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** The supported migration stops older servers before advancing the pool reader floor.

**Example.** At `M6`, migration raises the floor to 3 and older builds cannot open the pool.

**Goal.** Decide whether a rolling mode is needed for the generation-3 release line.

**Details.**
- The earlier writable-mount claim below is obsolete on this branch. A mount never raises the floor; `cas-migrate-pool` raises it at `M6`, and at `M8` to 4 (`docs/en/antalya/cas/operations/migration.md:184-194,307`). Historical 26.8 base behavior differs.
- Historical context (corrected above where needed): Earlier generation 3 builds raised `min_reader_generation` to 3 on a writable mount, including `clickhouse-disks cas-drop-member`. Current `cas-migrate-pool` performs the raise offline. Older builds then refuse the pool at their next mount. Stop all older servers first. Decide whether a staging switch is needed. This shares a decision family with CAS-410 and follows CAS-487.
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
2026-11-15: this is a question for the owner, not work to schedule: decide whether a rolling upgrade to generation 3 must be possible without stopping older servers first. If the answer is no, close this task; the upgrade page already states the procedure.

2026-11-17: PR 2831 body and docs/en/antalya/cas/operations/migration.md state: stop all older servers first. This task closes if the owner confirms "no rolling upgrade".
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: Task notes: owner decision pending; PR 2831 and docs/en/antalya/cas/operations/migration.md state stop all older servers first; closes if the owner confirms no rolling upgrade. Changes: area set to formats; size unset -> small (S): decision; a switch would be larger; risk set to high; confidence set to plausible; impact:availability; label needs:decision; type unset -> design: owner decision; priority unset -> medium: no priority set; decision unblocks release notes. Size: S. Links: Same decision family as CAS-410. Would settle it: The owner's answer. Owner question: Must a rolling upgrade to generation 3 work without stopping older servers first (staged reader-floor raise), or do we keep stop-all-first and close this?
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: the automatic generation-3 raise is specific to the 26.8 base, and intent HEAD already requires an explicit offline migration to 4.
Size: S (unchanged). Estimate: 2–4 h decision and docs.
Assessment: size S, estimate 2–4 h (bucket half-day), complexity low, risk high, certainty high.
Recommendation: rewrite the task: Scope the pending owner decision to deployments on the generation-3 base, and keep any general mixed-version rollout design under CAS-117.
Finding: The 26.8 base raises to 3 on writable mount. Intent HEAD activates only through offline migration to 4.
Remaining work: Record whether the generation-3 release line actually needs mixed-version service. The documented stop-all procedure is the supported path and my pick for this card. If confirmed, close after making release notes explicit about the 26.8 base's first writable mount and decommission trigger, and intent HEAD's offline M6/M8 and restart point. The latter procedure already exists, including the partial-failure state.
Links: CAS-487 delivered the dependency that introduced the generation-3 transition. CAS-410 owns floor visibility and audit. CAS-117 owns a general rolling protocol. CAS-241 release notes need the target branch's actual activation sequence.
Owner questions: 1. For the generation-3 26.8 base, retain the published stop-all-first procedure and close this card, or require a supported mixed-version staging mode and commission the CAS-117 design?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-490
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: MAJOR for moving CAS from Experimental to GA (item М3, gate G5: supported storage and upgrade matrix).
What a user meets: The move from 26.6 to 26.8 is offline-only and irreversible: after step M6 26.6 cannot open the pool. Downtime is about `(K + 2B) * L / C`; for 1 million bodies, about 63 min at minimum. There is no policy for future upgrades.
Trigger and evidence: Reasoned and documented; the residual races are described. No observation cited.
Workaround today: None recorded; the move is offline-only.
This task's part: Decides whether the reader-floor raise needs a staging switch for rolling upgrades. Other tasks of the item: CAS-117, CAS-410.
Needs: Owner decision.
---
<!-- COMMENTS:END -->
