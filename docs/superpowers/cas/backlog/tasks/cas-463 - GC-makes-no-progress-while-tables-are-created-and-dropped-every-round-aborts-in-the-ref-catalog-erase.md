---
id: CAS-463
title: Keep garbage collection moving during heavy table churn
status: To Do
assignee: []
created_date: '2026-11-11 19:20'
updated_date: '2026-12-21 18:34'
labels:
  - 'user-impact:medium'
  - 'area:gc'
  - 'area:ref-ledger'
  - 'origin:soak'
  - 'confidence:solid'
  - 'impact:availability'
  - 'impact:cost'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:do-now'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:2-3d'
  - '26.6:out-by-freeze'
  - 'ga-20261122:blocker'
  - 'ga-gate:G3'
dependencies: []
references:
  - docs/superpowers/reports/2026-11-11-cas-defaults-review.md
priority: high
type: bug
ordinal: 567000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Heavy table creation and deletion can prevent GC from keeping up.

**Example.** In `ddl16`, GC aborted 12 of 13 rounds and left 37623 unreachable objects.

**Goal.** Measure current behavior and keep reclamation moving under sustained churn.

**Details.**
- The archived 90-second policy was replaced by per-request windows and up to 100 conflict decisions.
- The `ddl16` stand run used PR 2805 @41d4a78eeb9 and two servers sharing one pool, with direct RustFS. Each server had 16 threads looping `CREATE TABLE MergeTree`, `INSERT`, `SELECT`, and `DROP TABLE SYNC`. It also had 50 steady tables. The run lasted 31 min; data: `master/tmp/cas297/runs/ddl16`.
- It completed 18567 create/drop cycles, about 5 per second per server, with no client error. The first GC round succeeded in 9.9 s. The next 12 all ended `Aborted` after 76-80 s in `pre_fold_ref_drain`.
- The historical error was `Code: 210 ... CAS ref catalog erase for namespace '...' gave up at the policy deadline after zero attempt(s)`. Nothing was reclaimed. At the end, fsck found 37623 unreachable objects and `janitor_pending` of 9480 keys in 1580 dead lives.
- Historical mechanism, also explained in the CAS-440 notes: `completedRemovingDelete` in `Pool/CasRefCatalog.cpp` froze one `Retry::standard` bound of 90 s for its entire erase/resolve loop over dropped namespaces. Every `CREATE` and `DROP` made a compare-and-swap on `cas/ref_catalog`. GC kept losing that race. Once 90 s elapsed, the next erase was refused before sending, with `zero attempt(s)`. The whole round aborted before the fold and restarted after the interval.
- That historical 90 s policy was a constant, CAS-405.6. It has since been replaced by per-request windows and a cap of 100 conflict decisions. Re-evaluate the old mechanism and options against current code.
- The original assessment was that steady table churn, such as temporary tables, per-job tables, or CI, could stop GC for the duration. Garbage and catalog rows grew, and changing the interval or budgets did not help. The later 2026-11-22 stress run in the comments reproduced a long abort under much higher churn; ordinary-rate impact remains unmeasured.
- Options considered: route erases through the hot-key lane (CAS-71.4); make erase a best-effort step with a small budget, leave remaining work for the next round, and fold anyway; or give the loop a fresh bound per namespace.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Under the `ddl16` workload GC rounds succeed and the unreachable-object count stops growing
- [ ] #2 A failed or contended catalog erase does not abort the fold of the same round
- [ ] #3 The round row shows how many erases were done and how many were left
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
2026-11-11, single-server measurement (PR 2805 @ `2f89c5db182` and the ref cleanup bundle @ `be74be9fa7b`, local object storage, 15 min of `CREATE`/`INSERT`/`DROP` churn, `cas_gc_interval_sec` 20).

Why one lost race becomes an 80 s abort. `completedRemovingDelete` (`Pool/CasRefCatalog.cpp:495-556` at `2f89c5db182`) retries a conflicted erase with a stale ETag:
- The loop sends `op.replace` with `catalog_snapshot.etag`, then re-reads the catalog (`catalog_snapshot = read(...)`, line 528).
- On `Conflict` it sleeps `Retry::backoff(attempt + 1)` (line 556): full jitter over 200 ms, 400 ms, ... capped at 5 s.
- The next iteration sends the erase with the ETag read before the sleep. Churn writes the catalog about 100 times per second, so that ETag is stale and the erase conflicts again.
- The policy is frozen once (`op.freeze(Retry::standard())`, 90 s). About 35 conflicts in a row use it up, and the next `op.replace` refuses with `gave up at the policy deadline after zero attempt(s)`.
A normal drain erases about 600 rows per round at 0.7 ms each and rarely loses the first race. The GC thread logs nothing during the stall.

Effect on foreground queries (run `R2b_after_churn`):
- Three aborted rounds (80.9 s, 81.9 s, 84.5 s), all `pre_fold_ref_drain`, all `Code: 210 ... CAS ref catalog erase`.
- The catalog keeps the `Removing` rows of the aborted round: `evidence_rows` 2961 and 4937 after two of the aborts, 527-625 in a normal round.
- The drain after an abort erases them in one pass: 4.4 s for 2961 rows and 11.0 s for 4937 rows. `CREATE` and `DROP` stall for the same 4.6 s and 11 s.
- CPU per `CREATE` rises from 6.1 ms to 14-26 ms and memory per `CREATE` from 2.6 MiB to 5-9.5 MiB while the catalog is large. Both return to 6.1 ms and 2.7 MiB after the drain.
- Churn throughput for the run is 10 % below the base run without aborts.

Frequency in this setup: 1 of 73 rounds at the base (two runs), 5 of 67 with the bundle (two runs). The aborts cluster, the sample does not separate the two builds, and the bundle does not touch this loop.

Candidate minimal fix, next to the options above: re-read the catalog after the pause, before the next `op.replace`, so the retry sends a current ETag. It does not remove the contention with foreground writes; routing the erase through the hot-key lane does.

Evidence: `tmp/prbundle/measure/runs/{R1b_before_churn,R2b_after_churn}/{gc_all_phases.tsv,cpu_by_minute.tsv,slow_queries.tsv,query_by_minute.tsv}` in the master worktree; give-up lines at `runs/R2b_after_churn/state/server.log:743513`, `:1256388`, `:1426023`.

2026-11-12 defaults review: threshold: at about one CREATE+DROP cycle per second for the pool every GC round succeeds (`ddl16_hold30`: 1920 cycles in 30 min, 20 of 20 rounds); at about nine per second (`ddl4`: 16926 cycles) 12 of 13 rounds abort, the same as at 16 threads; budgets 0 change nothing (`ddl16_b0`). CREATE/DROP throughput itself is bound by the `cas/ref_catalog` object: 4 threads per node 16926 cycles, 16 threads 18567, median CREATE 0.18 s against 1.09 s. Report v2: docs/superpowers/reports/2026-11-11-cas-defaults-review.md on branch cas-297-defaults-review (f9ec0861aff); run data master/tmp/cas297/runs; binary PR 2805 @41d4a78eeb9.

2026-11-12 correction after an independent check of the report against run data (docs/superpowers/reports/2026-11-11-cas-defaults-review.check.md.txt, a49f8a8e45f): the stall threshold lies between 1.1 and 9.4 create/drop cycles per second for the pool; no run in between. That one object (`cas/ref_catalog`) limits CREATE/DROP throughput is the likely explanation, not a proven one: no run varied catalog contention alone.

2026-11-12, wave 1 of the 26.8 improvements bundle (spec `docs/superpowers/specs/2026-11-12-cas-improvements-wave1-design.md` section 5, PR https://github.com/Altinity/ClickHouse/pull/2831). The wave takes the minimal fix: the pause of a conflicted erase moves before the admission check and the resolution read (same growing backoff), and the `deleted` phase metric is filled when the drain throws (AC #3). AC #2 is not in the wave: a fold that runs with a `Removing` row left behind contradicts `DrainBeforeDecision` of `CaRefPreFoldDrainCore.tla`; it moved to CAS-463.1 (model configuration first). AC #1 is a stand criterion and is re-measured after the wave.

2026-11-13: PR https://github.com/Altinity/ClickHouse/pull/2831 (branch head a3967637843, draft, not merged). Commits e3d8bf5e1c5 "Pause a conflicted catalog erase before its resolution read" and fa02e75843e "Report the erases of a pre-fold drain that throws" cover: #1 only a unit stand-in (a conflicted erase now sends an ETag read after its pause); #3 the `deleted` metric of the `pre_fold_ref_drain` phase is filled on every exit, also when the drain throws. Still open: #1 stand criterion, `ddl16` not rerun on this head; #2 a contended erase can still abort the fold, because a fold with a `Removing` row left behind contradicts `DrainBeforeDecision` of `CaRefPreFoldDrainCore.tla`, owned by CAS-463.1 (model configuration first); #3 reports erases done but no count of erases left. Evidence on the head tree: `CAS*` gtests 3052 passed (release) and 3056 (ASan), 59 of 59 `*_cas_*` stateless tests.

2026-11-17: Merged 2026-11-17 as 0aa837e942e into antalya-26.8 (https://github.com/Altinity/ClickHouse/pull/2831). Partly delivered; the task stays open. `e3d8bf5e1c5` pauses a conflicted erase before its resolution read and `fa02e75843e` reports erases of a pre-fold drain that throws. Open: `ddl16` rerun and the non-aborting fold (CAS-463.1).

2026-11-27: PR https://github.com/Altinity/ClickHouse/pull/2970 removes the mechanism in the description: no loop freezes a policy (`CasOperation::freeze` is gone). The erase loop in `CasRefCatalog::deleteCompletedRemovingAtSnapshot` now runs at most `kCasMaxDecisions` (100) erases, each erase and resolution read with its own window and a growing `Retry::backoff` pause between erases, so the option "a fresh bound per namespace" is in. The "after zero attempt(s)" refusal of a spent shared window cannot recur. Unverified: AC1 (rounds succeed under `ddl16`) needs a rerun; a drain that loses 100 races still aborts the round (AC2, CAS-463.1).

2026-11-29: re-measure on the ddl16 stand before starting: the erase loop is capped at 100 decisions and reads again after its pause (PR 2970), so the frozen 90 s loop of the original observation is gone. Still true: every lost conditional write of a regression job is on data/cas/ref_catalog (59949 of 60565 at PR 2970 head; tmp/ci-2970/metrics/REPORT.md).

2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): partly done. Evidence: `freeze` is gone; erases are capped at `kCasMaxDecisions`=100 with a pause before the resolution read (`Pool/CasRefCatalog.cpp:226-260`). `removing_rows_erased` phase metric exists (`CasGc.cpp:6203`). But `CatalogLifecycleReconciler::reconcile` (`Gc/CatalogLifecycleReconciler.cpp:130-205`) still erases one row per catalog CAS and throws `throwCasRequestRetryLater` when a row stays, so a lost drain aborts the round (AC2). Task notes: 2026-11-22 stand run reproduced the stall (3 rounds finished in 36 min at 12 stmt/s). Left: AC1 rerun after batched drain (CAS-321.3); AC2 fold with drain debt (CAS-463.1); AC3 count of erases left (only "erased" exists).
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:24
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 Pool/CasRefCatalog.cpp:459-503 deleteCompletedRemovingAtSnapshot (successor of completedRemovingDelete) still freezes one Retry::standard policy (op.freeze at ~:502) for the whole erase and resolution loop and gives up at the deadline; Gc/CatalogLifecycleReconciler.cpp:133 calls it per row. Changes: impact:availability; impact:cost. Links: child CAS-463.1 carries AC#2; overlaps CAS-321.3 (batch erase through the hot-key lane, same RC1 family) and CAS-71.4. Pointers stale: completedRemovingDelete is now deleteCompletedRemovingAtSnapshot.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: unset -> M (label updated). Estimate: 1–2 d + stand.
Assessment: size M, estimate 1–2 d (bucket 2-3d), complexity medium, risk medium, certainty high.
Recommendation: do now: Rebaseline the shipped retry fix, implement the exact batched drain through CAS-321.3 with debt accounting, and leave fold-on-debt semantics to CAS-463.1.
Finding: Archive used 60 s GC and aborted 12/13 rounds. Retry ordering shipped; prove current churn and report known debt.
Remaining work: Run the saved two-writer workload against current HEAD with fresh pools, first matching the archived 60 s interval and then the intended 20 s case if relevant. Include a low-rate control and repeat runs. Measure round outcomes and completed erases, eligible catalog debt, foreground throughput and latency, unreachable slope under steady load and post-load reclamation. A later zero after stopping churn is insufficient.
Links: CAS-321.3 and CAS-71.4 share the batch fix. CAS-463.1 owns continuing with known remaining debt.
Owner questions: 1. If the batched drain passes the sustained two-writer qualification, is that sufficient for this release, or is continuing a fold with unresolved drain debt a release requirement?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-463
---

author: freeze-26.6-20261122
created: 2026-11-22 10:07
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences, understood and safe fix).
Workaround: None needed while severity is unknown.
Consequences: The completed-removal drain can stop a round under busy DDL; current severity unknown.
Exposure: DDL-heavy pools.
Fix: Not written; depends on CAS-321.3.
Effect on this task: No 26.6 port; the task continues for 26.8.
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: BLOCKER for moving CAS from Experimental to GA (item Б3, gate G3: space is reclaimed as fast as it accumulates).
What a user meets: Space is not freed as fast as it accumulates. On 26.6 (issue #2429: 2 replicas, 94 tables, default settings) a GC round grew from 98 s to 2800 s in 10 days, deletes hit the 5000-per-round cap, and about 520k bodies waited for deletion. On 26.8 the budgets are removed, but the global LIST, the missing round deadline and a whole-catalog rewrite per dropped row remain, and nothing was measured at real volume.
Trigger and evidence: Observed on 26.8: GCS 2026-11-19 after migration: 33 rounds in 73 min, 13,843 of 14,511 logs applied, 27,211 rows condemned, 0 bodies deleted (CAS-501). Round failures under frequent `CREATE`/`DROP` (CAS-463) reproduced earlier; current severity is unknown.
Workaround today: None; a manual `GC RUN` hits the same phases.
This task's part: Rounds fail while tables are created and dropped; reproduced earlier, current severity unknown. Other tasks of the item: CAS-29, CAS-29.1, CAS-29.10, CAS-321.3, CAS-501.
Needs: An experiment: re-measure the current severity on 26.8.
---

author: measurement-20261122
created: 2026-11-22 13:53
---
Measurement 2026-11-22 on the head of the stabilization series (binary of 633c8b3bb1d; local two-server stand on a local S3-compatible store, no faults, no added latency; report and driver in tmp/intents/c463/). Load: 16 threads looping CREATE TABLE / INSERT 100 rows / DROP TABLE SYNC for 36 minutes: 12,897 cycles, about 12 CREATE+DROP statements per second (far above the archive's rate and above any ordinary workload); GC interval 10 s. Result: the stall REPRODUCES, in a different shape from the archive's '12 of 13 rounds aborted'. During the churn only 3 GC rounds finished (about 215 expected): one deleted 105 bodies in 80 s; one ran 1,927 s, erased 411 catalog rows and then aborted with code 210 'CAS ref catalog erase ... gave up at the policy deadline after zero attempt(s)' after losing 1,370 of its 1,783 catalog writes (77 %) to compare-and-swap conflicts. The pool grew by about 48 objects per second with no reclaim (10 -> 102,338 objects). After the churn stopped, two rounds (13 minutes) reclaimed all blob garbage; fsck: unreachable 0, dangling 0, catalog 0 rows; namespace-janitor debris (62,672 keys) was still pending after 20 minutes. No DDL failed, but DROP slowed: p50 0.78 s, p99 25 s, max 112 s. Not shown: a realistic DDL rate (a low-rate control run is needed before sizing this: at 12 statements per second the leader's one-row-per-swap erase cannot win), real store latency, faults, steady tables beside the churn. Reading: the retry ordering removed the quick abort but the leader still erases catalog rows one swap at a time against writers that rewrite the same object: related to the per-row catalog rewrite task (CAS-321.3).
---
<!-- COMMENTS:END -->
