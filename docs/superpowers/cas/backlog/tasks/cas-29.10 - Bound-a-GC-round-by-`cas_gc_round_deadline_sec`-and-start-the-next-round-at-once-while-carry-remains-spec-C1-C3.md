---
id: CAS-29.10
title: Limit GC work per round and resume backlog promptly
status: To Do
assignee: []
created_date: '2026-08-04'
updated_date: '2026-12-23 00:01'
labels:
  - 'user-impact:high'
  - 'area:gc'
  - 'complexity:large'
  - 'touches:settings'
  - 'confidence:solid'
  - 'origin:otel-demo-audit'
  - 'origin:canary'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'difficulty:high'
  - 'risk:high'
  - 'estimate:2w'
  - 'ga-20261122:blocker'
  - 'ga-gate:G3'
milestone: m-1
dependencies:
  - CAS-29.2
  - CAS-29.4
  - CAS-29.6
  - CAS-29.9
references:
  - CA/Gc/CasGc.cpp
  - CA/Gc/CasGcScheduler.h
  - CA/ContentAddressedSettings.cpp
  - 'https://github.com/Altinity/ClickHouse/issues/2429'
documentation:
  - docs/superpowers/specs/2026-09-25-cas-gc-rounds-in-minutes-design.md#stage-c
  - docs/en/antalya/cas/architecture/garbage-collection.md
  - docs/en/operations/system-tables/cas_gc_log.md
parent_task_id: CAS-29
priority: high
type: feature
ordinal: 116000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Large GC backlogs can make rounds last many minutes. Long rounds delay reclamation and the next dead-member fence.

**Example.** In issue #2429, rounds grew from 98 to 2,800 seconds as deleted objects accumulated.

**Goal.** Bound interruptible work and promptly resume durable carry. Keep required safety work intact.

**Details.**
- The following is the original proposal. The three count-budget defaults are now 0, not 5000; graduation now uses intents. The ref intake already has a time slice: `kRefIntakeBudgetMs` is 30 minutes, previously 60 seconds. Re-plan cut points for current code. A deadline cannot guarantee an exact round duration while mandatory work and in-flight requests remain uncut.
- No GC round has a time deadline; count caps are the surrogate and are not backpressure. Excess graduation and redelete work
is carried in `still_retired`, which the next round reads in full, so round cost grows with the debt while useful work stays
capped (class A). The server defaults are still 5000 (`CA/ContentAddressedSettings.cpp:65-69`); on otel.demo rounds grew from
98 s to 2,800 s over eight days with deletes pinned at 5,000 per round (#2429). A round that outruns its lease is fenced.
C1: `cas_gc_round_deadline_sec` (default 300) from round start; never cut the probes, the intake of every live life, the
reduce merge, the seal, the `gc/state` CAS, the prune cursor logic and the one-shot hand-off reclaim; cut graduation,
redelete, `ref_object_cleanup`, janitor and orphan sweep by `remaining()` before each window or chunk (their remainder is durable).
C3: a round that ends with `deadline_hit` and non-empty carry calls `requestRoundSoon`; `gc_interval_sec` applies only when carry is empty.
Rejected: backing off rounds when store delete latency is high; the deadline bounds round length instead.
Phase rows gain `deadline_hit` and `carried`; the round row gains `deadline_hit` and `carry_total` (spec C5).

- Provenance: BACKLOG/gc.md#gc-round-budgets-not-backpressure (classes A, C) and #gc-budgets-need-a-deadline; janitor-page-hardcoded ask 4. `pending_reclaim` from the seal (spec C5) is CAS-1.3. Verified 2026-09-26 against 59494ebf366 and 0dbbd797792: no deadline symbol on either.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A fake-clock gtest: a round with large carry stops each cuttable family at the deadline, commits, and the next round resumes from durable carry; intake and seal are never skipped
- [ ] #2 `deadline_hit` with carry schedules the next round without the interval; empty carry waits the interval
- [ ] #3 With a 500k-blob backlog on the stand, measure deadline overshoot and confirm that the backlog falls linearly.
- [ ] #4 After the drain, rounds take under a minute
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
First recorded: 2026-08-04 (9c1f6e8a741, by 'gc-budgets-need-a-deadline')

2026-10-13: CAS-358 adds the fold's owned-set seed walk (spec §4.3) as a cut family: check remaining() before each life's seed, discard a cut seed whole, keep max_seed_ops as the per-round ceiling.

2026-11-12 defaults review: evidence for the deadline as the only bound that works at overload: with the count budgets at 0 and 81 INSERT/s into one table, rounds were 40, 133, 319, 244 (aborted: LIST of cas/manifests/ gave up at the 90 s window) and 1129 s (`gcD_H_i60_b0`); with the budgets, 29, 98, 177, 342 s and growing (`gcD_H_i60`). Neither keeps up; a long round also delays the dead-member fence, which runs at round start. Report v2: docs/superpowers/reports/2026-11-11-cas-defaults-review.md on branch cas-297-defaults-review (f9ec0861aff); run data master/tmp/cas297/runs; binary PR 2805 @41d4a78eeb9.

CAS-487 makes the GC ref intake observe a time bound, and a namespace not walked to its end within the bound is treated as unproven. This conflicts with C1 ("never cut the intake of every live life"). Spec ordering also asks this task to land before the intake commit of CAS-487, but it depends on CAS-29.6, which depends on CAS-29.1.

The GC ref intake of CAS-487 uses a fixed time slice `kRefIntakeBudgetMs` (60 s), because no round deadline exists yet. Pass 1 (one read window per namespace) is not cut by it. After a GC leader change every cursor is resolved cold, with sequential `GET`s.

2026-11-27: PR https://github.com/Altinity/ClickHouse/pull/2970 states the allowed shape of this deadline (`Retry` doc comment in `Backend/CasRetry.h`): a time budget may decide only whether the next pass starts, as `kRefIntakeBudgetMs` does for the ref intake, never as one deadline shared by the requests inside a pass. `cas_gc_round_deadline_sec` checked by `remaining()` before each window or chunk fits that; passing it to requests as a `Retry` bound does not. `SYSTEM CAS GC STOP` now ends the pre-fold drain of a scheduled round through a background owner (`Gc::runRegularRound`); C1's cut points are where a later stop could also be checked (CAS-54).

2026-11-30 measurement: under the S47 soak load (TRUNCATE and DROP cycles, local RustFS) six GC rounds in a row on one server took 230, 522, 754, 721, 1323 and 1468 s; round 50 had 33279 candidates and deleted 9987 objects; phase pending_deletes took 896 s (1218 s in round 49), ref_object_cleanup 164 s, manifest_deletes 87 s. At the end of a 90 minute run fsck showed pending_gc 49203, awaiting_gc 17894, physical 2.3 GB against referenced 29 MB. Evidence: tmp/soak-2970/all-scenarios/REPORT.md (run of 2026-11-30 on the head of pull request 2974), s47_gc_rounds.tsv.

Related: CAS-660, a failed listing of deletion intents fails every GC round, so nothing is deleted in the pool.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: grep cas_gc_round_deadline_sec over cas-pr1/src (done for CAS-29): no hits; deadline not implemented; task note says the intake still uses fixed kRefIntakeBudgetMs. Changes: none. Links: overlaps CAS-29.11 (C2); depends on CAS-29.4 which looks obsolete (see its grooming). Pointers stale: CasGc.cpp / ContentAddressedSettings.cpp:65-69 pointers not re-checked; C1 'never cut the intake' conflicts with the CAS-487 intake time slice (task note).
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: the deadline is still needed, but the mandatory intake and retirement work contract predates the current implementation.
Size: L (unchanged). Estimate: 6.5–8.5 days.
Assessment: size L, estimate 6.5–8.5 days (bucket 2w), complexity high, risk medium -> high, certainty high.
Recommendation: rewrite the task: Specify a cooperative deadline for optional work and a measurable overrun budget before changing scheduler cadence.
Finding: A shared deadline is still needed. Current intake can cut safely, and adopted retirement work can overrun the slice.
Remaining work: Thread a monotonic optional-work budget from `Gc::runRegularRound` through `GcRoundWorkBudget` and the phase metrics. Keep the current first intake window and fail-closed proof for cut tails. Stop new intent creates and pending body admissions at bounded merge windows, preserving safe touched/spare processing and fair hash rotation.
Links: Parent CAS-29. CAS-29.2 and CAS-29.9 supply the current batch/page boundaries. Drop obsolete CAS-29.4 as a blocker. CAS-29.6 can precede CAS-29.1 and should land before claiming end-to-end scaling.
Owner questions: 1. Should acceptance use an optional-work deadline plus measured mandatory and in-flight overshoot, or a hard round SLO that requires a separate redesign of mandatory work? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-29.10
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: BLOCKER for moving CAS from Experimental to GA (item Б3, gate G3: space is reclaimed as fast as it accumulates).
What a user meets: Space is not freed as fast as it accumulates. On 26.6 (issue #2429: 2 replicas, 94 tables, default settings) a GC round grew from 98 s to 2800 s in 10 days, deletes hit the 5000-per-round cap, and about 520k bodies waited for deletion. On 26.8 the budgets are removed, but the global LIST, the missing round deadline and a whole-catalog rewrite per dropped row remain, and nothing was measured at real volume.
Trigger and evidence: Observed on 26.8: GCS 2026-11-19 after migration: 33 rounds in 73 min, 13,843 of 14,511 logs applied, 27,211 rows condemned, 0 bodies deleted (CAS-501). Round failures under frequent `CREATE`/`DROP` (CAS-463) reproduced earlier; current severity is unknown.
Workaround today: None; a manual `GC RUN` hits the same phases.
This task's part: Adds an overall round deadline; there is none on 26.8. Needed if the measurement fails. Other tasks of the item: CAS-29, CAS-29.1, CAS-321.3, CAS-463, CAS-501.
Needs: An experiment: one long 26.8 run under otel.demo-level load with the debt shrinking cleanly (the CAS-29 gate); if it fails, CAS-29.1 and CAS-29.10 are needed. Owner decision: the target in CAS-501 (question 4).
---
<!-- COMMENTS:END -->
