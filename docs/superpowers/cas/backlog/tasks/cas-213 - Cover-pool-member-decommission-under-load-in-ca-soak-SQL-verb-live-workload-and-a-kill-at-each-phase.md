---
id: CAS-213
title: Qualify decommission under load with six interruption points
status: In Progress
assignee: []
created_date: '2026-09-26'
updated_date: '2026-11-22 00:57'
labels:
  - 'user-impact:none'
  - 'area:soak'
  - 'area:mounts'
  - 'complexity:medium'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:soak'
  - groomed-20261121
  - 'groom-20261121:done'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'estimate:2-3d'
milestone: m-8
dependencies: []
references:
  - utils/ca-soak/scenarios/cards/s45_decommission_hidden_removing.py
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Tools/CasDecommission.cpp
priority: medium
type: task
ordinal: 270000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Qualify S47 decommission under live load on the combined product build.

**Why.** The recorded run has one failing check, so the full recovery scenario is not yet qualified.

**Goal.** Prove workload overlap, recovery and rejoin across all six interruption points.

**Details.**
- S45 (`utils/ca-soak/scenarios/cards/s45_decommission_hidden_removing.py`, validated live 2026-08-03) decommissions a killed victim with the `cas-drop-member` CLI (`:83-91`) on an idle cluster.
- At filing, no scenario used `SYSTEM CAS DROP POOL MEMBER`, ran a workload during decommission, or killed decommission mid-run. S47 now covers these cases; its recorded qualification is not fully green.
- Also uncovered: the fail-closed refusal of a mid-retirement victim with namespace debris until GC namespace cleanup catches up.
- Provenance: BACKLOG/testing-and-ci.md [b200-decommission-under-load]; verified 2026-09-26 against 8b87aa15d21.
- Related: CAS-156.3.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 S47 runs `SYSTEM CAS DROP POOL MEMBER` on the combined build with measured survivor inserts and merges; fsck is clean
- [ ] #2 S47 kills decommission at each of six steps and follows the current rerun rule
- [ ] #3 The victim refuses service during retirement, then rejoins empty after the required rerun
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
First recorded: 2026-09-26 (5245fbc7a76, by 'b200-decommission-under-load')

2026-10-14: steps and acceptance criteria need a rewrite for the six-step decommission and rejoin: kill after each step, rerun, restart the member, check it rejoins empty. The AC#3 refusal is now 'decommission not finished; rerun'.

2026-10-16: scenario S47 (utils/ca-soak, commits b42fb74e1d7 proxy hold/trace, dd2eafbf984 card, 8a836721c45 harness fixes) run against the PR C binary (92af2241fca): full5 131/132 PASS — decommission under load, kill after each of steps 1-6 (proxy-parked request), rerun per migration.md#rejoin-rerun-rule converges, mid-retirement start refused then cleared, rejoin same uuid (7 cycles) and new uuid, oracle PHASE3 OK, fsck dangling=0. The one red: the NoWait refusal text does not name terminated/fenced — that text lives in PR A (#2566), not on the PR C branch; re-run S47 after A and C are merged together. Not covered: late tombstone over a running member, late drain write after rejoin, cas-drop-member CLI (CAS-213.1), ASan/TSan, more seeds. Results: tmp/soak213/RESULTS.md.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:09
---
Grooming 2026-11-21. Verdict: done (medium). Evidence: scenario S47 exists: utils/ca-soak/scenarios/cards/s47_decommission_under_load.py (commits 8a836721c45, e62f4adcaf9, d32aee88053, last 2026-10-17); 2026-10-16 note records full5 131/132 PASS covering AC#1-#3. Changes: none. Links: status looks stale since 2026-10-17 (last S47 commit); the description's 'no scenario uses SYSTEM CAS DROP POOL MEMBER' is stale, S47 does.. Would settle it: S47 re-run with PR A (NoWait refusal text, #2566) and PR C merged together; the cas-drop-member CLI case (CAS-213.1) is not covered.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: done -> rewrite (high), CHANGED: the six-cut scenario shipped, but the newest archive is still red on the pre-PR-A binary and the intent-branch rerun remains unverified.
Size: M (unchanged). Estimate: 1–2 d + stand.
Assessment: size M, estimate 1–2 d (bucket 2-3d), complexity medium, risk low, certainty high.
Recommendation: rewrite the task: Keep S47 and narrow the ticket to qualifying it on the combined product code with direct workload and recovery assertions.
Finding: S47 covers six kill cuts. The latest archive is 139/140 on pre-A code, and overlap and intent-HEAD sign-off remain open.
Remaining work: Update the ACs to require the current rerun rule and run S47 `A,K1..K6,N` on a single binary containing the A/C changes and the intent branch. Archive exact source and harness revisions and artifacts. Measure accepted survivor inserts and completed merges over the SQL windows selected for load coverage, and verify the refused victim never serves traffic during K2–K5.
Links: CAS-156.3 and lifecycle PRs #2566/#2574 are in the current branch. Keep CAS-213.1's S45 CLI sweep separate. The November intent campaign calls this B4 (`tmp/intents/scen/PLAN.md:253`).
Owner questions: 1. Is a green full S47 on the 26.8 intent build sufficient, or is the same run required on maintained 26.6 as well?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-213
---
<!-- COMMENTS:END -->
