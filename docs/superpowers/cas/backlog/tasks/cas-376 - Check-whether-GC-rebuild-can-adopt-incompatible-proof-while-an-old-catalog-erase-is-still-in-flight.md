---
id: CAS-376
title: Check whether rebuild can race an old catalog erase
status: To Do
assignee: []
created_date: '2026-10-12 11:51'
updated_date: '2026-11-22 10:34'
labels:
  - 'user-impact:low'
  - 'area:gc'
  - 'area:ref-ledger'
  - 'confidence:speculative'
  - 'needs:repro'
  - 'origin:noclock-audit'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-low'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:high'
  - 'risk:high'
  - 'estimate:2-3d'
  - 'ga-20261122:unproven'
  - 'ga-gate:G2'
milestone: m-8
dependencies: []
references:
  - docs/superpowers/cas/2026-10-12-late-request-audit/atomicity/w1-catalog.md
  - docs/superpowers/models/CaRefPreFoldDrainCore.tla
priority: medium
type: research
ordinal: 470000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** A catalog erase may still be in flight when an operator rebuilds GC state.

**Why.** An old erase may arrive after the rebuild has adopted different proof.

**Goal.** Prove that the erase is safe, or identify the harmful interleaving.

**Details.**
- This is an unconfirmed safety question, not an observed data-loss event.
- Original evidence and design context follow.

Codex (inferred): an old GC keeps a catalog erase in flight; authority becomes unreadable; rebuild adopts incompatible proof; the old erase lands on an unchanged catalog token. `CaRefPreFoldDrainCore:LoseAuthority` excludes this trace by construction; allowing a late landing should fail `DeleteUsesCurrentAdoptedProof`. Healthy takeover remains token/drain protected. Confirm or refute in code and model. docs/superpowers/cas/2026-10-12-late-request-audit/atomicity/w1-catalog.md.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 verdict with the interleaving or the excluding happens-before
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (low). Evidence: docs/superpowers/models/CaRefPreFoldDrainCore_RESULTS.md:82-90 covers the takeover variant (sab_stale_delete_after_successor_hold fails DeleteUsesCurrentAdoptedProof); the rebuild-after-lost-authority variant stays excluded by construction in LoseAuthority (CaRefPreFoldDrainCore.tla:666), as the task says. Changes: none. Would settle it: a model run with a late landing allowed after LoseAuthority + RebuildAuthorityOnly, or the code happens-before that fences the old erase.
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 1.5–2.5 d verdict.
Assessment: size S -> M, estimate 1.5–2.5 d (bucket 2-3d), complexity high, risk medium -> high, certainty high.
Recommendation: schedule: Reproduce the lost-state interleaving and model captured catalog requests across rebuild before choosing an authority fence.
Finding: Lost-state rebuild can leave the old catalog token intact. The model also forces a surviving Removing row to be ready.
Remaining work: Extend `DrainRaceBackend` in `gtest_cas_gc_frontier_gate.cpp` to keep the captured key, token and bytes until explicit apply, independently of the reply. Seed a real terminal life with recoverable checkpoint/log records. Park A's store mutation, remove `gc/state` and the newest ready proof, run B through production rebuild, assert its adopted seal's exact row and T, then release A and inspect the catalog and later janitor.
Links: No prerequisite for the repro. CAS-321.3 shares the catalog mutation seam, CAS-463.1 changes what can advance with drain debt, and CAS-368 covers token ABA. Keep the research and any durable protocol change out of a small stabilization commit.
Owner questions: 1. When all authoritative cleanup evidence is lost, should disaster rebuild refuse until consistent restore, or must it support recovery using an explicit store-enforced catalog fence?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-376
---

author: ga-review-20261122
created: 2026-11-22 10:34
---
GA review 2026-11-22: UNPROVEN for moving CAS from Experimental to GA (item Н6, gate G2: no GC state that cannot be repaired).
What a user meets: `gc/state` is lost and the LIST is incomplete: rebuild sets a baseline without holds and the next round deletes protected objects.
Trigger and evidence: Mechanism found by reading the code; data loss was not reproduced and not excluded.
Workaround today: None recorded.
This task's part: Checks whether GC rebuild can adopt incompatible proof while an old catalog erase is still in flight. Other task of the item: CAS-44.
Needs: An experiment: a fixture with a truncated start of history and an open hold; delete `gc/state`, run rebuild, run a round.
---
<!-- COMMENTS:END -->
