---
id: CAS-488
title: Pin the catalog-read contract after a remount
status: Done
assignee: []
created_date: '2026-11-15 14:38'
updated_date: '2026-12-26 13:28'
labels:
  - 'user-impact:none'
  - 'area:ref-ledger'
  - 'confidence:solid'
  - 'impact:cost'
  - groomed-20261121
  - 'groom-20261121:done'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'complexity:small'
  - 'difficulty:low'
  - 'risk:low'
  - 'estimate:half-day'
dependencies:
  - CAS-487
priority: medium
type: enhancement
ordinal: 593000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** The request-saving change has shipped, but a remount refusal lacks a catalog-read regression check.

**Example.** A positive append should avoid a catalog `GET`, including when a remount causes refusal.

**Goal.** Add the missing focused regression check.

**Details.**
- The terminal-first design described below did not ship. The warm-path optimization did; the remount assertion remains open.

- The original Part B proposal for CAS-487 (spec `docs/superpowers/specs/2026-11-14-cas-one-request-ref-append-design.md`, section 7). Before the delivered optimization, a positive ref append was expected to cost 2 requests plus a catalog `GET`. The proposal would write the terminal removal record first, so the append would no longer need the catalog read. That ordering did not ship. The proposal also sought to subsume CAS-176.1, CAS-454 and CAS-367, and rewrite the code of CAS-367 and CAS-455. CAS-454, CAS-367 and CAS-455 remain separate work.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A positive append issues no catalog `GET`
- [ ] #2 Refusal after the namespace own `DROP` and after a remount is kept (pinned by `.PositiveAppendReadsNoCatalog`)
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
2026-11-17: Merged 2026-11-17 as 0aa837e942e into antalya-26.8 (https://github.com/Altinity/ClickHouse/pull/2831). Partly delivered; the task stays open. Delivered in PR 2831 by `d0e2d1a80bd` and `c821aece830`, except the named test: the own-DROP refusal is pinned by another test name; add a catalog-count assertion to a remount refusal test, then close.

2026-12-23: code is on the local branch `fix/antalya-26.8/cas-backlog-tails` (4cbc68ece4ed). Both criteria are covered by gtests. The `CAS*` unit gate is green on 88cdde0aa2f3, release and ASan. Set Done after the merge.

2026-12-26: the code is in `antalya-26.8` since 2026-12-24: PR 3188 (https://github.com/Altinity/ClickHouse/pull/3188), merge commit `a92b39a03c1f`.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: done (medium). Evidence: Task note: delivered in PR 2831 by d0e2d1a80bd and c821aece830 except the named test. cas-pr1 grep finds no test named PositiveAppendReadsNoCatalog under src/Disks/tests. Changes: area set to ref-ledger; size unset -> trivial (XS): one assertion in an existing test; risk set to medium; confidence set to solid; impact:cost; type unset -> enhancement: fewer requests per append; priority unset -> medium: no priority set; a request cut with one test left. Size: XS. Would settle it: The catalog-count assertion in a remount refusal test (AC #2 pin) is not present; I did not verify that d0e2d1a80bd and c821aece830 are ancestors or that a positive append issues no catalog GET.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: done -> rewrite (high), CHANGED: The warm-path change and own-DROP test shipped. The remount request assertion remains open, and the terminal-first design described in the task did not ship.
Size: XS -> S (label updated). Estimate: 1–2 h + gates.
Assessment: size XS -> S, estimate 1–2 h (bucket half-day), complexity low, risk medium -> low, certainty high.
Recommendation: stabilization PR: Deliver the outstanding remount regression together with CAS-176.1 and narrow CAS-488 to the positive append request contract.
Finding: Warm and own-DROP gates shipped. Remount no-GET is unpinned. Terminal-first ordering did not ship.
Remaining work: Add or extend a focused `CASRefWriterRemount` case. Warm an `updateRefPublishedAt`, park once at the unlocked `CarvePhaseForTest::ValidateFinalOps` hook (`CA/Pool/CasRefLedger.cpp:3778–3785,3814–3820`), finish remount, then take the catalog baseline and clear the backend journal before release. Check the retry error including `before id allocation`, zero exact-key catalog GET delta and no attempted log PUT.
Links: CAS-487 provided the one-create path. CAS-176.1 AC3 is the same regression and fits one stabilization commit. CAS-454 owns stale predecessor catalog writes, CAS-367 owns the removal contract, and CAS-455’s sent-write tracking remains active.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-488
---
<!-- COMMENTS:END -->
