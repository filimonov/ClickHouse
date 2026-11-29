---
id: CAS-491
title: Bound the cold cursor resolution of GC pass 1 after a leader change
status: To Do
assignee: []
created_date: '2026-11-15 14:38'
updated_date: '2026-11-22 00:59'
labels:
  - 'user-impact:medium'
  - 'area:gc'
  - 'complexity:medium'
  - 'risk:medium'
  - 'confidence:plausible'
  - 'impact:availability'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'estimate:1w'
dependencies:
  - CAS-487
priority: medium
type: enhancement
ordinal: 596000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Garbage collection (GC) can take a long time to start folding references after a leader change.

**Example.** On a pool with many namespaces, each new leader resolves cold cursors one by one.

**Goal.** Bound or reduce the first pass and measure its cost on a wide pool.

**Details.**
- Pass 1 resolves each cold cursor with sequential `GET`s.

The intake time slice `kRefIntakeBudgetMs` does not cut it.
- Every GC leader start is cold. Consider prefetch or a separate pass 1 slice.
- This follows CAS-487; see also CAS-29.10.
<!-- SECTION:DESCRIPTION:END -->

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
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: cas-pr1 Gc/CasGc.cpp:2537 comment says pass 1 gives every namespace its start and one read window and is never cut; kRefIntakeBudgetMs (CasGc.h:441, used at CasGc.cpp:2488) bounds pass 2 only. Changes: area set to gc; size unset -> medium (M): design choice plus a many-namespace measurement; risk set to medium; confidence set to plausible; impact:availability; type unset -> enhancement: bound an existing phase; priority unset -> medium: no priority set; cost per leader change on large pools. Size: M. Links: See CAS-29.10. Would settle it: Measurement of cold pass 1 time on a pool with many namespaces.
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: M (unchanged). Estimate: 3–4 d.
Assessment: size M, estimate 3–4 d (bucket 1w), complexity medium, risk medium, certainty high.
Recommendation: schedule: Measure the first actual fold on a new leader and overlap independent exact-key reads before considering a pass-1 deadline.
Finding: Cold resolution is serial and can follow multiple backlinks. Measure first-fold latency and overlap exact reads across lives.
Remaining work: Measure first-fold and warm-fold pass-1 duration on a wide quiet pool, with a cross-epoch backlog stratum. Break out checkpoint GETs, cold cursor GETs/backlink hops, successor probes and useful pass-2 work. In `CasGc::fold`, give the existing bounded `GcReadAhead` rolling window the deterministic first resolution key per cold life or the already-known first walk key. Hand the resolver an exact read callback and consume results in walk order.
Links: CAS-487 delivered the intake shape (pass-1 history `67f518e7b8f`). No remaining CAS-487 append measurement blocks this. Coordinate a hard deadline with CAS-29.10 C1, which still specifies uncut intake.
Owner questions: 1. If bounded parallel reads still miss the first-fold latency target, should C1 keep one window per life or allow a deadline that defers destruction?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-491
---
<!-- COMMENTS:END -->
