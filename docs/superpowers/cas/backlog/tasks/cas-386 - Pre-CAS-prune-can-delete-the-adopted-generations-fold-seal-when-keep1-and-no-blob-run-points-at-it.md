---
id: CAS-386
title: Protect the adopted GC seal when retaining one generation
status: Done
assignee: []
created_date: '2026-10-13 19:14'
updated_date: '2026-11-24 20:18'
labels:
  - 'user-impact:none'
  - 'area:gc'
  - 'risk:high'
  - 'confidence:solid'
  - 'origin:review'
  - 'impact:availability'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'estimate:2-3d'
  - '26.6:out-by-freeze'
  - 'ga-20261122:blocker'
  - 'ga-gate:G5'
dependencies: []
priority: high
ordinal: 481000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** The old prune could delete the current GC seal before a competing round won.

**Example.** With `keep = 1`, an all-carry round could delete the adopted seal before losing its state update.

**Goal.** Keep the adopted seal readable even when a round loses.

**Details.**
- The current implementation clamps retention to two and has a regression test.
- Original evidence and design context follow.

Historical premise, now fixed:

pruneSupersededGenerations (Gc/CasGc.cpp:3766) runs before the round's gc/state CAS with prune_floor = new_generation - gc_snapshot_generations_to_keep. With keep = 1 the floor is the adopted generation G. referenced_generations (CasGc.cpp:971-979) holds only the generations blob RunRefs physically live in, so a G whose shards were all pure-carry (its blob runs live in H < G) is unreferenced and its whole prefix, fold seal included, is deleted. If that leader then loses its CAS, the adopted seal is gone: the next fold throws at CasGc.cpp:1791 and the pool needs SYSTEM CAS GC REBUILD. Found by the codex review of the CAS-358 spec (tmp/cas358/codex_spec_review_2.md finding 2); independent of the owned-manifest family, which only adds another object to the same prefix. Likely fix: always include the adopted generation (state.snap_generation) in referenced_generations, or never let prune_floor reach it.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Failing-first gtest: keep=1, an all-carry round, a pre-CAS prune followed by a lost CAS; the adopted fold seal survives and the next round folds
- [ ] #2 pruneSupersededGenerations never deletes the adopted generation's prefix regardless of RunRef placement
- [ ] #3 TLA+: a model of generations, keep, referenced_generations from run placement, an all-carry round, the pre-CAS prune and a lost CAS; invariant AdoptedSealReadable; the current rule with keep=1 yields a counterexample, the fix is green (CAS-358 spec §7.7)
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
2026-11-30 review: closed, `Gc/CasGc.cpp:5123` clamps retention to at least two; `tests/gtest_cas_gc_round.cpp:2091` tests `keep = 1` after a lost commit.

2026-10-13: sibling CAS-40 (adopted seal naming a run that prune reclaimed, losing leader's pre-CAS prune vs a winner's newer seal) is the same prune-before-CAS family; this task is the sharper case where the ADOPTED generation's own prefix, fold seal included, is the victim. One fix likely closes both: include state.snap_generation in referenced_generations.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: cas-pr1 Gc/CasGc.cpp:1330-1345 referenced_generations holds only key_generation of fold_seal.blob_target_runs and parent_seal_runs; prune_floor = generation - keep (pruneSupersededGenerations) so keep=1 reaches the previously adopted G; state.snap_generation is never inserted explicitly. Changes: impact:availability. Pointers stale: CasGc.cpp:3766, :971-979, :1791 (now ~:1345, :1330-1340). Would settle it: whether the prune loop body skips the adopted generation by another test (loop body past the 'LIVE adopted seal still ...' comment not read).
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: unset -> M (label updated). Estimate: 7–11 h.
Assessment: size M, estimate 7–11 h (bucket 2-3d), complexity medium, risk high, certainty high.
Recommendation: stabilization PR: Cap pre-commit pruning strictly below the parent generation and add a lost-commit all-carry regression.
Finding: At keep=1, pre-commit prune can delete the all-carry parent seal. Rebuild also refuses it. Cap below the parent without skipping it.
Remaining work: For AC2, pass the parent generation explicitly into the prune, preferably from `folded.fold_seal.parent_generation`, and cap the inclusive floor at parent minus one with a generation-zero guard. Keep the existing proposed-generation retention bound, keep-zero behavior, run pins and monotone budgeted progress. This leaves the adopted prefix eligible for ordinary pruning in a later round after adoption has moved.
Links: CAS-40 overlaps on pre-CAS retention, but its independent two-leader invariant for referenced runs still needs verification. CAS-372 intersects stale-reader diagnosis and below-cursor leftovers. CAS-358 supplied the model sketch and is independent.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-386
---

author: stabilization-20261122
created: 2026-11-22 01:01
---
Spec attempt 2026-11-22 (two revisions, two reviews; material in tmp/intents/stab/s06-cas386-prune-adopted-seal/). Confirmed at aee3f57053a: with gc_snapshot_generations_to_keep = 1 the pre-commit prune can delete the adopted seal's generation before the round's own gc/state commit; a round that then does not commit (lost or refused commit, kill, backend error) leaves gc/state naming a seal that is gone; first failure is the pre-fold drain (CORRUPTED_DATA 'adopted parent seal ... is missing'); rebuild refuses; there is no repair. keep 2 and 3 cannot reach it. On an idle keep-1 pool the window opens on almost every round. Two fixes were specified and both rejected in review for the same reason: each protects the seal but breaks reclamation under a small prune budget. (1) Capping the prune floor at parent_generation - 1: the hand-off skips a run-pinned parent; with a 1-object prune budget and one shard rewritten per round the backlog grows without bound. (2) Breaking the prune loop at an unpinned parent generation: one abandoned idle fold followed by sustained single-shard rewrites misses the one-shot hand-off of the next generation and the backlog again grows without bound. Conclusion: the fix needs a design of the prune / hand-off interplay (the cursor, the one-shot hand-off and the budgets together), not a local guard. Cheapest alternative, an owner decision: stop accepting keep = 1 (clamp to 2), since 2 and 3 are provably safe.
---

author: freeze-26.6-20261122
created: 2026-11-22 10:07
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: no normal workaround, broad exposure).
Workaround: Keep the default retention of 3.
Consequences: GC can lose the adopted fold seal and stop loading its baseline.
Exposure: Only pools that set GC retention to 1 (default is 3).
Fix: Not written; 7-11 h.
Effect on this task: No 26.6 port; the task continues for 26.8.
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: BLOCKER for moving CAS from Experimental to GA (item Б6, gate G5: supported storage and upgrade matrix).
What a user meets: With `gc_snapshot_generations_to_keep = 1` (an accepted value) cleanup before a round commits can delete the accepted fold seal; if the round did not commit (a kill, a storage error), `gc/state` points to a missing seal, rebuild refuses, and there is no repair. 2 and 3 are safe.
Trigger and evidence: Confirmed in the code (`aee3f57053a`); on an idle pool the window opens in almost every round. Two local fixes were rejected in review (comment `stabilization-20261122` on CAS-386). Not reproduced in a run.
Workaround today: Use a value of 2 or 3, which the report calls safe.
This task's part: This task is the whole item: clamp `gc_snapshot_generations_to_keep` to at least 2 (one line) or redesign the interaction of cleanup and hand-over.
Needs: Owner decision (question 8): clamp the minimum to 2 (one line) or design the interaction of cleanup and hand-over.
---

author: owner-decision-20261122
created: 2026-11-22 22:27
---
Owner, 2026-11-22: gc_snapshot_generations_to_keep = 1 is not needed: raise the minimum to 2.
---

author: owner-decision-20261123
created: 2026-11-23 11:36
---
Owner, 2026-11-23: the value 0 ('keep every generation') stays refused together with 1; whoever wants many generations sets a large number. Implemented by 22cd680a0a7 in PR 2941.
---

author: Claude
created: 2026-11-24 20:18
---
Partly delivered in PR 2941, merged into antalya-26.8 on 2026-11-24 as 5d403850d26 (commit 6d1cc67d70c 'Refuse cas_gc_snapshot_generations_to_keep 0 and load 1 as 2'; the earlier note names it 22cd680a0a7 before the series was rebuilt). By the owner decision the fix is the setting, not the prune rule: `0` is refused at load, `1` loads as `2` with a warning, and the prune treats a `PoolConfig` value of 1 as 2. `CASGCRetention.KeepOneActsAsTwoAndKeepsAdoptedSealThroughLosingRound` covers AC 1 for that rule. Remains: AC 3 (the TLA+ model of generations and the pre-CAS prune). The prune still derives `referenced_generations` from run placement only; with keep 2 the floor stays below the adopted generation.
---
<!-- COMMENTS:END -->
