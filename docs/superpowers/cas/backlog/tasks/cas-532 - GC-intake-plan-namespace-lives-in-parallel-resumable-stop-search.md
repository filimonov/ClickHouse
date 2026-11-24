---
id: CAS-532
title: 'GC intake: plan namespace lives in parallel (resumable stop search)'
status: To Do
assignee: []
created_date: '2026-11-24 08:13'
updated_date: '2026-11-24 15:38'
labels: []
dependencies: []
ordinal: 637000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Planning of ref-log stops is sequential across namespace lives: 5.5 min for 188 lives and 9 min for 200 lives on real S3 (one GET about 141 ms), measured 2026-11-24 on the binary of PR 2941 head 96d217db629. Logs written while planning runs go to the next round, so the round rate stays below the write rate (about 64 ref logs/s in that run).

Proposal (spec section B, tmp/intents/speed/SPEC.md): make planRefStops a resumable search and drive up to cas_gc_io_concurrency lives at once through GcReadAhead; probes inside one life stay sequential.

Deferred by the owner on 2026-11-24, after A (arithmetic ref-log read-ahead) and C (manifest read-ahead) are measured. Review findings to fix first (tmp/intents/speed/SPEC-REVIEW-astra.md): the driver must take whichever answer is ready (taking in intake order blocks on one slow read; an existing ReadAheadOutstanding planning-gap cell hangs); the order in which stops of two hot lives are fixed changes, and the 192 planning-gap cells do not cover hot/hot orders: add tests triggered on the actual store answers; stop polling before admission and before each probe; a demanded error propagates and the rest is joined; per-search miss counters.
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
