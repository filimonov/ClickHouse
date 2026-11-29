---
id: CAS-40
title: "Test leader handover against pruning of adopted GC runs"
status: To Do
assignee: []
created_date: '2026-07-25'
updated_date: '2026-11-22 00:58'
labels:
  - 'user-impact:none'
  - 'area:gc'
  - 'complexity:medium'
  - 'confidence:plausible'
  - 'needs:repro'
  - 'origin:soak'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'difficulty:high'
  - 'risk:high'
  - 'estimate:2-3d'
milestone: m-8
dependencies: []
references:
  - CA/Gc/CasGc.cpp
priority: medium
type: research
ordinal: 50000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** A leader handover may leave an adopted GC seal naming a pruned run. A missing run can block cleanup.

**Why.** On 2026-07-25, an adopted seal named a run that pruning had reclaimed.

**Goal.** Test the handover race and propose a fix if it can still happen.

**Details.**
- Observed 2026-07-25: an adopted seal named a run that `pruneSupersededGenerations` had reclaimed.
- Historically it was silent by policy: the round reclaimed nothing for that shard.
- Current adopted-run reading refuses an absent run or throws `CORRUPTED_DATA` (`CasBlobInDegree.cpp:296-306`).
- The guard now protects every generation named by the new fold seal and by the parent seal (`referenced_generations`, `CA/Gc/CasGc.cpp:966-980`), but nothing establishes whether prune raced adopt (for example a losing leader's pre-CAS prune against a winner's newer seal).
- Needs a targeted test.
- Provenance: BACKLOG/gc.md#adopted-seal-pruned-run-2026-07-25; verified 2026-09-26 against aefe80eba98 (cas-gc-rebuild) and altinity/antalya-26.6.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A test drives two leaders across a lease handover and asserts no adopted seal ever names a pruned run
- [ ] #2 If the race exists, a fix is proposed with that test failing first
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
First recorded: 2026-07-25 (30134ea3224, by 'adopted-seal-pruned-run-2026-07-25')

2026-10-13: CAS-386 files the sharper case of this family: with keep=1 and an all-carry adopted generation G, the pre-CAS prune deletes gc/gen/G/ itself, fold seal included, and a lost CAS leaves the pool needing SYSTEM CAS GC REBUILD (CasGc.cpp:1791). Found by the codex review of the CAS-358 spec. Fix both with one rule: the adopted generation is always in referenced_generations.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: Gc/CasGc.cpp:1330-1345: referenced_generations built from fold_seal.blob_target_runs and parent_seal_runs, then pruneSupersededGenerations; no two-leader handover test for adopted-seal-vs-prune found by name. Changes: none. Links: related CAS-386 (sharper all-carry case, same rule: adopted generation always referenced). Pointers stale: CasGc.cpp:966-980 moved to :1330-1345. Would settle it: a gtest driving two leaders across a lease handover (AC #1); not searched for under another name.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: the historical silent-shard behavior changed, and the reproduced-by-inspection seal-prefix defect needs a different fix from a missing carried run.
Size: M (unchanged). Estimate: 1.5–2.5 days.
Assessment: size M, estimate 1.5–2.5 days (bucket 2-3d), complexity high, risk medium -> high, certainty high.
Recommendation: rewrite the task: Make the two-leader carried-run check a bounded regression and track the confirmed keep-one seal-prefix defect under CAS-386.
Finding: Regular carry pins parent runs. Keep-one can still prune the adopted seal itself, and a simple pin can strand its prefix.
Remaining work: Combine the fixtures from `src/Disks/tests/gtest_cas_gc_round.cpp:1772–1825` (exact carried key through pruning) and `gtest_cas_gc_intents.cpp:4537–4559` (real two-leader handover). Interleave before the losing prune and before its final CAS. At each store cut decode the currently durable pointer, exact-read its seal and all named keys, and make a later delta consume the carried run.
Links: Related CAS-386 for the distinct seal-prefix case and shared fixtures, CAS-372 for stale-reader errors, CAS-34 for behind-cursor inventory. Bundle the keep-one fix and its regression in a stabilization PR if the targeted coverage passes.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-40
---
<!-- COMMENTS:END -->
