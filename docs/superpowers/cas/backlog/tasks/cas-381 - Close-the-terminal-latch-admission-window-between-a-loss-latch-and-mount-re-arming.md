---
id: CAS-381
title: Prevent writes after a terminal mount decision
status: To Do
assignee: []
created_date: '2026-10-12 11:52'
updated_date: '2026-12-21 18:34'
labels:
  - 'user-impact:medium'
  - 'area:mounts'
  - 'confidence:solid'
  - 'risk:high'
  - 'origin:noclock-audit'
  - 'impact:data-loss'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:do-now'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'estimate:2-3d'
  - '26.6:out-by-freeze'
  - 'ga-20261122:unproven'
  - 'ga-gate:G1'
milestone: m-8
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasMountRuntime.cpp
  - docs/superpowers/cas/2026-10-12-late-request-audit/atomicity/w2-misc.md
priority: high
type: bug
ordinal: 475000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A remount can reopen writes after a terminal mount decision.

**Example.** A concurrent `FORGET` can publish its intent while a remount clears the fence.

**Goal.** Make terminal publication and fence re-arming atomic with respect to admission.

**Details.**
- The release-line race involves `tryRemountOnce` and `FORGET`; the earlier `openAfterReacquire` scenario describes the audited lease series. No data loss has been demonstrated.
- Earlier task title:  Close the terminal-latch admission window between a loss latch and mount re-arming.
- Historical task description and proposals follow. Dates, measurements and code claims refer to the time stated; current corrections are above.
- Opening passes its check; another thread latches loss and trips the fence; arming clears `lost`; admission can succeed before arming rechecks the end. Highest direct ownership risk in wave 2; data loss not demonstrated. `CaDiskLifecycle` fuses the check and the arming. docs/superpowers/cas/2026-10-12-late-request-audit/atomicity/w2-misc.md (finding 1). Found by the codex model-atomicity audit (wave 2) on 2026-10-12; code steps verified by codex, harm as marked.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 model split shows the window
- [ ] #2 arming re-checks the terminal latch under the same lock that clears `lost`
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
2026-10-13 recheck on 2a034cdb374 (docs/superpowers/cas/2026-10-12-late-request-audit/atomicity/wave2-recheck-release-line.md): DIFFERENT SHAPE on the release line — a fence re-arm during FORGET: a `tryRemountOnce` already past its `isVanished()` gate calls `armMountFence` (sets `lost=false` without checking `vanished_intent`), `noteRemounted` publishes Live, and writes are admitted until FORGET's second trip. No loss shown, but FORGET's 'no durable writes after start' promise breaks. Fix: `armMountFence` refuses to clear `lost` once the intent is published (under `lockTerminalPublication`), or fold `vanished_intent` into `mayMutate`/`admit`. Gtest: extend `CASForget.ForgetReLatchesFenceAfterAReclaimReachesArmMountFence`.

2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): partly done. Evidence: AC1: model split exists on the master branch: commit `1bb6f5db41b0` (`CaDiskLifecycle` `ConditionalRearm`, `_sab_uncondrearm` red) and spec `docs/superpowers/specs/2026-12-11-cas-remount-rearm-keeps-later-trip-design.md`. Code: `Pool/CasMountRuntime.cpp:267-283` `armMountFence` still stores `lost = false` unconditionally; caller `Pool/CasPool.cpp:1886` does not take `lockTerminalPublication`. Left: AC2 (guarded re-arm in code) and the gtest.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: Pool/CasMountRuntime.cpp:222-237 armMountFence still stores lost=false unconditionally: no terminal-latch / vanished_intent check under a lock (only a fence_generation bump). Changes: impact:data-loss. Pointers stale: task text describes the pre-recheck shape; 2026-10-13 recheck note gives the release-line shape (FORGET re-arm).
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 1.5–2 d.
Assessment: size S -> M, estimate 1.5–2 d (bucket 2-3d), complexity medium, risk high, certainty high.
Recommendation: do now: Serialize final mount re-arm and lifecycle publication with the terminal intent, and verify refusal before FORGET's joins finish.
Finding: FORGET can admit writes after trip 1. The legacy model already witnesses re-arm and the gtest only checks after trip 2.
Remaining work: Guard final re-arm and the remount's `Live` publication with the mutex used for terminal publication. Check the one-way intent and terminal lifecycle there, keep the generation-before-open ordering, and propagate a refused arm to the remount result. Keep the critical section short and outside I/O, joins and test hooks that can publish the latch.
Links: Model work overlaps CAS-375. CAS-380 deals with fault publication ordering in the ref lane. CAS-427 adds other terminal remount outcomes. No hard dependency or established unblock. Keep the model and production regression with the fix.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-381
---

author: freeze-26.6-20261122
created: 2026-11-22 10:07
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: broad exposure).
Workaround: Do not run `SYSTEM CAS FORGET` while a self-remount is in flight.
Consequences: Foreground writes can use a newly claimed lease after FORGET trips the fence; data-loss impact unproven.
Exposure: Only the operator command `SYSTEM CAS FORGET` racing a self-remount.
Fix: Not written; 1.5-2 working days.
Effect on this task: No 26.6 port; the task continues for 26.8.
---

author: ga-review-20261122
created: 2026-11-22 10:34
---
GA review 2026-11-22: UNPROVEN for moving CAS from Experimental to GA (item Н3, gate G1: no silent wrong result or data loss).
What a user meets: A clean farewell at shutdown while a snapshot write is in flight; `FORGET` against a remount; a build after a cancel.
Trigger and evidence: Mechanism found by reading the code; data loss was not reproduced and not excluded.
Workaround today: None recorded.
This task's part: Closes the terminal-latch admission window between a loss latch and mount re-arming. Other tasks of the item: CAS-179, CAS-389, CAS-379.
Needs: An experiment: tests with a delayed store (from CAS-179) where the snapshot write arrives after the farewell.
---
<!-- COMMENTS:END -->
