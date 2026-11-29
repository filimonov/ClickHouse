---
id: CAS-493
title: "Share the GC reference chain walk"
status: To Do
assignee: []
created_date: '2026-11-15 14:38'
updated_date: '2026-11-22 01:01'
labels:
  - 'user-impact:none'
  - 'area:gc'
  - 'complexity:medium'
  - 'risk:high'
  - 'confidence:solid'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'difficulty:high'
  - 'estimate:1w'
dependencies:
  - CAS-487
priority: low
type: chore
ordinal: 598000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Share the reference chain walk and retry logic.

**Why.** Several implementations perform the same work and can drift apart.

**Goal.** Remove the duplication without changing behavior.

**Details.**
- Historical evidence and scope: The GC ref intake has its own chain walk instead of `walkRefChain`.

The read-only "base moved, re-read `_ckpt`, retry" loop exists in three places. Three `KeyReader` decorators repeat the same overrides. Remove the duplicates, with no behaviour change. Follow-up of CAS-487.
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
2026-11-15: treat together with CAS-492 as one refactor (shared durable-write window; walkRefChain in the GC ref intake; one restart loop for read-only walks; one recording KeyReader). No behaviour change in either.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1: walkRefChain callers are Pool/CasRefProtocol.cpp:1268 and Gc/CasOrphanManifestSweep.cpp:356 only; Gc/CasGc.cpp has no walkRefChain call, so the GC ref intake still has its own walk. Changes: area set to gc; size unset -> medium (M): refactor of the GC intake walk under safety care, plus two other dedups; risk set to high; confidence set to solid; type unset -> chore: duplicate removal, no behaviour change; priority unset -> low: no priority set; refactor. Size: M. Links: Treat with CAS-492 as one refactor.
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: M (unchanged). Estimate: 23–37 h.
Assessment: size M, estimate 23–37 h (bucket 1w), complexity high, risk high, certainty high.
Recommendation: schedule: Share read-only restart handling first, then share the chain step with incremental GC in a separately verifiable commit.
Finding: Share chain steps and exact-life restarts. The current visitor stop can still return Terminal, which GC must guard against.
Remaining work: Put the bounded restart policy in `CasRefProtocol`, returning distinct recovered, moved/exhausted, vanished checkpoint and budget-stop outcomes with the accepted sample. Keep errors and caller deadlines, exact-life revalidation, per-attempt observer state and sweep budget in place.
Links: CAS-487's delivered ref chain is the prerequisite. Coordinate the read-ahead seam with CAS-491. CAS-492 can share a release train with independent commits. Keep the cut and proof rules while CAS-504 addresses cross-namespace skew.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-493
---
<!-- COMMENTS:END -->
