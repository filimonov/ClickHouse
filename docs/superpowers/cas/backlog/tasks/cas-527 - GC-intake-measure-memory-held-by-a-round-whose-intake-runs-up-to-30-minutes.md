---
id: CAS-527
title: "Measure GC intake memory on a long backlog"
status: To Do
assignee: []
created_date: '2026-11-23 20:18'
updated_date: '2026-11-23 22:36'
labels:
  - 'user-impact:none'
  - cas
  - gc
  - 'area:gc'
  - 'impact:memory'
dependencies: []
priority: medium
ordinal: 632000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Measure memory used by garbage collection (GC) intake on a large backlog.

**Why.** A round can accumulate data for up to 30 min without a count cap.

**Goal.** Decide whether a byte budget is needed using peak memory measurements.

**Details.**
- Evidence and scope: The intake slice went from 60 s to 30 min (kRefIntakeBudgetMs).

The round's deltas vector, mf_cleanup and the txn ledger now accumulate for up to 30 min of folding; no count cap (Gc/CasGc.cpp, only deltas_emitted is reported).

Not measured. Measure peak RSS and these containers on a migrated pool with a long backlog (the L3 fixture, tmp/intents/measure/l3) and on real S3; decide whether a byte budget is needed.

Source: whole-branch review tmp/intents/frontier/final/REVIEW-opus.md section 4.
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
author: fixwave-20261123
created: 2026-11-23 22:36
---
2026-11-23: a cap of 8,000,000 deltas checked where the walk checks the time slice was written (branch fw-s1-full) and rejected by the plan review: pass 1 bypasses it, a single high-fan-out transaction overshoots it, and with more than one GC shard the routing step allocates again; it would not livelock (each fully folded transaction advances the cursor) but does not bound peak memory. Measure on the delayed stand with several shards and a high-fan-out transaction before choosing a bound.
---
<!-- COMMENTS:END -->
