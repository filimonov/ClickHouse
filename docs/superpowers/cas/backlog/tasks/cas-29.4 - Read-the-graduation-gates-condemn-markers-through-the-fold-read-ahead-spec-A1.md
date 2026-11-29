---
id: CAS-29.4
title: Read GC graduation markers concurrently
status: Done
assignee: []
created_date: '2026-09-03'
updated_date: '2026-11-22 00:57'
labels:
  - 'user-impact:none'
  - 'area:gc'
  - 'confidence:solid'
  - 'origin:soak'
  - 'origin:canary'
  - groomed-20261121
  - 'groom-20261121:obsolete'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:obsolete'
  - 'deep-20261122:close-obsolete'
  - 'deep-20261122:certainty-high'
  - 'complexity:trivial'
  - 'difficulty:low'
  - 'risk:low'
  - 'estimate:1h'
milestone: m-1
dependencies:
  - CAS-29.2
  - CAS-29.3
references:
  - CA/Gc/CasGc.cpp
  - CA/Gc/CasGcReadAhead.h
documentation:
  - >-
    docs/superpowers/specs/2026-09-25-cas-gc-rounds-in-minutes-design.md#a1-graduation-gate
  - docs/superpowers/worklogs/2026-09-04-cas-gc-fold-read-ahead-measurement.md
parent_task_id: CAS-29
priority: high
type: enhancement
ordinal: 110000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Older GC code read each graduation marker in sequence. This slowed cleanup after a leader change.

**Example.** A fixed-latency measurement improved `fold_reduce` only about 1.2 times.

**Goal.** Overlap the marker reads while preserving the graduation decision. The described marker gate no longer exists.

**Details.**
- This is the historical proposal; current GC uses intent creates instead.
- `confirm_condemned_marker` (`CA/Gc/CasGc.cpp:1927`, inside `Gc::fold`) issues one synchronous `loadMeta` per carried
condemned entry without an in-process confirmation. It is the last serial read of `fold_reduce`: with the zero-in-degree
HEADs read ahead, `fold_reduce` improves only ~1.2x against a fixed per-request latency (2026-09-04 read-ahead measurement).
Candidates are the condemned rows of the adopted run, streamed by the merge in hash order, so the hint site is a lookahead
on the run cursor: keep the next `window()` meta keys hinted and let the gate `takeRead` instead of `op.readUnder`.
`condemnMarkerConfirmedInProcess` stays a shortcut, never required (a new leader or a multi-node executor has no memo).
Missing, unreadable or non-`Condemned` meta is handled exactly as today (`CASGCCondemnMarkerUnconfirmedCarry`, marker retry, no graduation).

- Provenance: BACKLOG/gc.md#gc-reduce-confirm-marker-read-ahead. Verified 2026-09-26 against 59494ebf366 and 0dbbd797792.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A fresh `Gc` over a run with N condemned rows: meta reads overlap at concurrency 4 and peak at 1 at concurrency 1
- [ ] #2 Outcomes equal the sequential run's; an unreadable meta yields `CASGCCondemnMarkerUnconfirmedCarry` and a marker rewrite, never a graduation
- [ ] #3 On a stand with at least 100k condemned rows and an empty memo, `fold_reduce` wall time scales with `cas_gc_concurrency`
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
2026-11-30 review: closed, the marker-confirmation gate was removed; `Gc/CasGc.cpp:2749-2754` supplies windowed intent creates, and `Gc/CasBlobInDegree.cpp:580` writes the old bit as false.

First recorded: 2026-09-03 (db5bb3485c8, by 'gc-reduce-confirm-marker-read-ahead')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:19
---
Grooming 2026-11-21. Verdict: obsolete (medium). Evidence: grep in cas-pr1 ContentAddressed/: confirm_condemned_marker and CASGCCondemnMarkerUnconfirmedCarry have no hits; the fold now reads decision HEADs via reads.takeHead (CasGc.cpp:2260) and standing rows use blob intents; the per-row meta marker gate this task speeds up is gone. Changes: none. Links: depends on CAS-29.2 and CAS-29.3 (29.3 itself looks obsolete). Would settle it: whether the replacement path still has a serial per-carried-row read on restart.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: obsolete -> obsolete (high), unchanged.
Size: M -> XS (label updated). Estimate: 0.5 h.
Assessment: size M -> XS, estimate 0.5 h (bucket 1h), complexity low, risk medium -> low, certainty high.
Recommendation: close as obsolete: Retire A1 for the intent line and record the already shipped 26.6 implementation with its outstanding performance measurement. (no obsolete status exists in this backlog: status unchanged, label only)
Finding: Intent GC overlaps pending body HEADs. 26.6 already overlaps marker GETs. The 100k-row stand result is unverified.
Remaining work: Close the intent-line implementation request. If 26.6 performance acceptance still matters, retain only the measurement item. Start identical adopted runs with at least 100k eligible carried nonpending rows and a new leader, set `cas_gc_io_concurrency` to 1, 4 and the operator setting, and hold graduation budget, backend and competing load constant. Compare admitted marker GETs, `fold_reduce` wall time, throttling and outcome counts.
Links: Child of CAS-29. CAS-29.2 supplied the round I/O pool, CAS-29.3 is superseded, and CAS-30/PR 2463 shipped legacy A1. The parent retains its stand-wide throughput goal. No stabilization code commit.
Owner questions: 1. Should the parent retain a 26.6-only 100k-row performance check, or close the legacy measurement with A1?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-29.4
---
<!-- COMMENTS:END -->
