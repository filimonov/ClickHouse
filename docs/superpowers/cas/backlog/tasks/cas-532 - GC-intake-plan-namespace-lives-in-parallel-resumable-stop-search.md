---
id: CAS-532
title: Plan GC namespace stops in parallel
status: To Do
assignee: []
created_date: '2026-11-24 08:13'
updated_date: '2026-11-24 15:38'
labels:
  - 'user-impact:medium'
dependencies: []
ordinal: 637000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Garbage collection plans namespace logs one at a time. On a large pool, it may fall behind new writes and leave unused objects in storage longer.

**Example.** On real S3, planning took 5.5 min for 188 lives and 9 min for 200 lives. A `GET` took about 141 ms.

**Goal.** Plan multiple namespace lives concurrently while keeping each life's probes ordered and stoppable.

**Details.**
- Measured 2026-11-24 on PR 2941 head `96d217db629`. Logs written during planning wait for the next round. The observed write rate was about 64 ref logs/s.
- Spec section B in `tmp/intents/speed/SPEC.md` proposes a resumable `planRefStops`, with up to `cas_gc_io_concurrency` lives driven through `GcReadAhead`. Probes within a life remain sequential.
- The owner deferred this on 2026-11-24 until A (arithmetic ref-log read-ahead) and C (manifest read-ahead) were measured. The later measurement is in the comment below.
- Address `tmp/intents/speed/SPEC-REVIEW-astra.md` first: take whichever answer is ready. Intake order can block on one slow read; an existing `ReadAheadOutstanding` planning-gap cell hangs.
- Concurrent planning changes the order in which two hot lives get stops. The 192 planning-gap cells do not cover hot/hot orders. Test actual store answers.
- Poll for stop before admission and each probe. Propagate a demanded error, join the rest, and count misses per search.
- `Gc/CasGc.cpp:3879-3894` still plans lives sequentially. CAS-533 proposes placing this in a shared reader.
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
author: Claude
created: 2026-11-24 15:38
---
2026-11-24 measured weight: planning is 20.8 % of long-round time on S3 after A+C (about 450 s per 200 lives, about 15 serial GETs per life at 0.15 s, independent of cas_gc_io_concurrency). Model (extrapolated, tmp/intents/measure/phases/BREAKDOWN.md): at width 48 parallel planning takes a round from about 4,510 s to about 1,385 s if fold_reduce is fixed first. Do it inside the common reader of CAS-533, not as a fourth loop.
---
<!-- COMMENTS:END -->
