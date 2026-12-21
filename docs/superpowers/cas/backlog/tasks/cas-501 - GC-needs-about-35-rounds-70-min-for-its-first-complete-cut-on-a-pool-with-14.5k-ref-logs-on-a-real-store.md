---
id: CAS-501
title: Measure first GC completion on large migrated pools
status: To Do
assignee: []
created_date: '2026-11-19 10:38'
updated_date: '2026-12-21 18:34'
labels:
  - 'user-impact:medium'
  - cas
  - gc
  - performance
  - cloud
  - 'area:gc'
  - 'complexity:medium'
  - 'confidence:plausible'
  - 'impact:cost'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'risk:high'
  - 'estimate:2w'
  - 'ga-20261122:blocker'
  - 'ga-gate:G3'
dependencies: []
priority: high
type: enhancement
ordinal: 606000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A large migrated pool can wait a long time before garbage collection (GC) reclaims anything.

**Example.** A GCS run applied 13,843 of 14,511 reference logs in 33 rounds without deleting a body.

**Goal.** Measure current intake throughput and first reclaim time on a comparable pool.

**Details.**
- The 60 s slice in this historical run is now 30 min (`kRefIntakeBudgetMs`), and current code has read-ahead. Remeasure before choosing further changes.
- Historical evidence and scope: Real GCS, pool `ca_live_20260902_r1` after `cas-migrate-pool` (43,227 bodies, 14,511 ref logs): every GC round logged `destructive work SUPPRESSED this pass — ... frontier INCOMPLETE (2 of 4 namespace(s) proven; unproven: intake_slice_cut=2)`. `fold_ref_intake` stops at 60 s per round and applies 361-467 ref logs (about 7 per second); rounds took 70-219 s (average 109 s). After 33 rounds / 73 min 13,843 of 14,511 logs were applied and no body had been deleted; 27,211 rows were condemned with confirmed intents.

The suppression is correct (an incomplete cut must not delete); the cost is the intake rate.

Not measured: whether intake reads ref logs one at a time (the rate suggests serial GETs at about 140 ms each).

The original proposal was to measure intake concurrency, read ahead ref logs on the GC I/O pool, and decide whether the 60 s slice should scale. Evidence: `tmp/intents/cloud/round2/gcs/ca_live_20260902_r1/` (`gc_rounds.tsv`, server logs).

Not a regression of the blob-intents change; it decides how long a large migrated pool waits for its first reclaim.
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
2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): partly done. Evidence: Measurements are in the task comments: netem stand (5 rounds / 38.8 min to the first complete cut at 80 ms, 97% of intake waiting on manifest reads) and AWS S3 (14 ref logs/s, 0 deletes in 105 min). Slice is now 30 min (`CasGc.h:749`). Left: Owner's first-cut target; a change for the serial manifest wait; rerun on the 26.8 head.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: cas-pr1 Gc/CasGc.cpp has GcReadAhead (line 2057) and the intake budget kRefIntakeBudgetMs = 60 s (CasGc.h:441), matching the task; no sign of a ref-log read-ahead for the intake. The measurement is in the task text. Changes: area set to gc; size unset -> medium (M): measure, read-ahead on the I/O pool, decide on the slice; risk set to medium; confidence set to plausible; impact:cost; type unset -> enhancement: faster intake on large migrated pools. Size: M. Links: Related to CAS-491 (cold cursor resolution) and CAS-338 (intake GETs). Would settle it: Intake read concurrency on a real store: serial GETs at about 140 ms each, or already windowed.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: exact ref-log read-ahead already exists, and the first complete cut was extrapolated.
Size: M (unchanged). Estimate: 3.5–5.5 d + stand.
Assessment: size M, estimate 3.5–5.5 d (bucket 2w), complexity medium, risk medium -> high, certainty high.
Recommendation: rewrite the task: Measure the remaining catch-up bottleneck under the existing read-ahead before changing intake or pacing.
Finding: Ref logs already read ahead. GCS observed 33 incomplete rounds. Profile ordered manifest waits and pacing before changing the slice.
Remaining work: Reproduce a fixed migration backlog to completion on a fresh GCS prefix. Compare concurrency 1 and 16 with otherwise matched data and settings. Record first complete adopted cut, first permissible and actual body delete, seal cursor progress, and per-family outstanding GETs, wait, latency, retries and waste. Separate cold cursor, ordered ref take, single-edge manifest wait, reduction/intent creation and interval.
Links: CAS-338 shares read attribution but targets a large DROP. CAS-491 owns cold resume across leader changes. CAS-29.10 owns pacing and deadline integration. CAS-502 shares the migrated-pool fixture. No mandatory predecessor for attribution.
Owner questions: 1. What first-complete-cut target should qualify this work on GCS: an elapsed-time SLO for a fixed backlog, or a sustained intake rate at stated request latency and concurrency?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-501
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: BLOCKER for moving CAS from Experimental to GA (item Б3, gate G3: space is reclaimed as fast as it accumulates).
What a user meets: Space is not freed as fast as it accumulates. On 26.6 (issue #2429: 2 replicas, 94 tables, default settings) a GC round grew from 98 s to 2800 s in 10 days, deletes hit the 5000-per-round cap, and about 520k bodies waited for deletion. On 26.8 the budgets are removed, but the global LIST, the missing round deadline and a whole-catalog rewrite per dropped row remain, and nothing was measured at real volume.
Trigger and evidence: Observed on 26.8: GCS 2026-11-19 after migration: 33 rounds in 73 min, 13,843 of 14,511 logs applied, 27,211 rows condemned, 0 bodies deleted (CAS-501). Round failures under frequent `CREATE`/`DROP` (CAS-463) reproduced earlier; current severity is unknown.
Workaround today: None; a manual `GC RUN` hits the same phases.
This task's part: Records the 26.8 GCS observation (33 rounds, 0 bodies deleted) and sets the target of the long run. Other tasks of the item: CAS-29, CAS-29.1, CAS-29.10, CAS-321.3, CAS-463.
Needs: Owner decision: the target (CAS-501 question 4).
---

author: measurement-20261122
created: 2026-11-22 18:03
---
Measurement 2026-11-22 (local stand, binary of 06a7be5aa58, constant store delay by netem; pool built on 26.6.4 and migrated with cas-migrate-pool so GC starts cold: 14,524 ref logs, 33,285 bodies, 35 of 50 tables dropped; report tmp/intents/measure/l3/RESULT.md). Rounds to the first complete cut: 5 rounds / 38.8 min at 80 ms round trip, 4 rounds / 18.8 min at 20 ms; first body delete in round 6 (47.7 min) and round 4. Intake rate: 17.6 ref logs per second at 80 ms, 75.7 at 20 ms: rate x round trip is constant, so the intake is bound by the wire. Inside fold_ref_intake (the new per-source metrics): waiting on MANIFEST reads is 97 % at both delays, ref-log waits about 2 %, checkpoints 0.2 %, apply under 0.6 %, cursor resolution negligible: this confirms the suspect (a serial manifest wait per record; manifests get no read-ahead in rounds 1-4: not examined why). BUT the intake is only 36 % (80 ms) and 17 % (20 ms) of the time to the first cut: fold_reduce is 55-62 %: the confirmation of intents for the 33k condemned rows, which has no per-request breakdown. The round count barely scales with the delay because the first intake pass reads one window (64 logs) per namespace and is never cut by the 60 s slice (160-195 s at 80 ms). The cloud's 7 logs per second is not explained by round-trip time alone (the local rate predicts 10-12 at 140 ms).
---

author: measurement-20261123
created: 2026-11-22 23:37
---
Measurement 2026-11-22/23 on REAL AWS S3 (us-east-1, from a host about 145 ms away: HEAD/GET 141-147 ms, PUT 269 ms, conditional DELETE 153 ms, DeleteObjects 2.6 ms per key; binary of 06a7be5aa58; report tmp/intents/measure/s3/RESULT.md). Load: 94 ReplicatedMergeTree tables, 200 rows per insert, 564 inserts per minute for 51 min, TTL 5 min, 0 failed statements. RESULT: GC fell behind and never reached a deletion phase: objects grew linearly at about 6,200 per minute to 313k; GC deleted 0 objects in 105 minutes (load, drain and cleanup); rounds 7-11 took 958-1,558 s each and applied about 13k ref logs per round = 14 ref logs per second, every round with suppress_destructive (no deletion before a full cut of the ref logs), while the load produced about 67 ref logs per second (206k ref keys in 51 min). So on a store with real latency the limit is the FOLD'S REF INTAKE, not the delete phases (the store itself did 93 conditional DELETEs per second at width 16 and about 385 keys per second by DeleteObjects). This matches the netem rehearsal (17.6 ref logs per second at 80 ms; rate x round trip constant; 97 % of the intake waiting on manifest reads taken one at a time). Scaling by that constant, an in-region store at about 20 ms would intake about 75-100 ref logs per second: marginal against this load. Not shown: deletion rates on S3; whether the 5 s bulk-delete abort reproduces; a load at which GC keeps up; in-region latency. cas-fsck could not scan this pool inside 900 s.
---

author: study-20261123
created: 2026-11-22 23:40
---
Code study 2026-11-23 at d6c6c4faba3 (tmp/intents/measure/intake/STUDY.md): why the fold's ref intake is bound by one round trip per manifest. Ref logs are read ahead (window 4 x gc_io_concurrency = 64, topUpLookahead, CasGc.cpp:2768), but a manifest is hinted only when ITS log record is decoded and is taken in the same iteration (CasGc.cpp:3083-3091; foldManifestEdges, CasGc.cpp:1665), so the only overlap is between the edges of one log: a single-edge log gains nothing (the code comment says so). Measured: 0.52 manifests per log in rounds 1-4, awaited/takes 0.97-1.0, about one GET in flight. There is NO data dependency: a manifest key needs only the decoded log body, not its apply, and the next logs' bodies are already fetched; they are just decoded when the walk reaches them. No setting changes this (gc_io_concurrency widens the pool and the log window; the pool is idle at each manifest hint); no unfinished parallel mechanism exists. The deletion gate (CasGc.cpp:3681-3686): a round may delete only if EVERY catalog namespace reached a proven chain end in that same round; proofs do not carry across rounds, cursors do. So under continuous load the target moves: if intake is slower than production the gate never opens (matches S3: 14 logs per second applied, about 67 produced, nothing deleted).
---

author: design-20261123
created: 2026-11-23 00:18
---
Design attempt 2026-11-23, PARKED after two 'not ready' reviews (tmp/intents/stab/c-manifest-ahead/: SPEC.md r2, SPEC-r1.md, review-astra-r1.out, review-astra.out). Idea: peek at look-ahead ref-log bodies that are already hinted, decode them early and hint their manifests (read scheduling only, about 75-90 lines). Both reviews confirm the diagnosis (serial manifest GETs for consecutive single-edge logs; no second site) and that the scan can overlap reads. What a sound version still has to solve: (1) early decode of a malformed log constructs CORRUPTED_DATA: suppression works in ordinary execution but not with CLICKHOUSE_TERMINATE_ON_ANY_EXCEPTION, and worker-side diagnostics (an untaken manifest GET with an invalid incarnation, a retry deadline) are outside the thread-local scope; a non-throwing key extractor is about 110 lines; (2) noexcept / allocation paths outside the try, and a scheduling refusal that silently disappears; (3) the scan must be guarded by the current log's successor being in the same writer epoch (a seal or RemoveNamespace taken before the scanner sees it lets the scan start at a stray of the old epoch); (4) equivalence is not 'same store answers => same decisions': a faster pass can cross the slice boundary, persist a later cursor, prove a frontier and enable deletion in that round; retained speculative bodies can make an in-order decode hit MEMORY_LIMIT_EXCEEDED, recorded as BodyUndecodable against a valid log; (5) memory: manifest size is not in the ref log, only a count cap is possible (16 outstanding: 4 GiB theoretical). Predicted gain if done: 16-20 -> 60-100 ref logs per second at 80 ms; on S3 14 -> 35-55, which still does NOT open the deletion gate (logs past the listed tail get no look-ahead). The acceptance target for the pipeline is an owner decision.
---

author: study-20261123
created: 2026-11-23 10:04
---
See the history study of 2026-11-23 recorded on CAS-29: the moving per-round intake target came with PR 2831; the per-record cost is older. Supersedes the framing of the parked read-ahead design: a fixed per-round target is the first question, read-ahead the second.
---

author: merge-2917-20261123
created: 2026-11-23 17:11
---
PR 2917 (deletion intents, format generation 4) merged into `antalya-26.8` on 2026-11-23 as `9be3ad607ce` (https://github.com/Altinity/ClickHouse/pull/2917). PR 2941 will carry a change that fixes each ref log's stopping point before the round folds it (spec docs/superpowers/specs/2026-11-23-cas-gc-frozen-intake-stop-design.md): a round completes and deletes while writers append. It does NOT change the intake rate: manifest reads stay serial (97 % of intake time); the manifest read-ahead spec was returned NOT READY twice (false corruption alarm on early decode; allocation under noexcept; scan not bounded by the epoch) and is parked here.
---

author: Claude
created: 2026-11-24 15:38
---
2026-11-24 measured on real S3 (two servers, 94 tables, about 66 ref-log keys/s; reports tmp/intents/measure/s3b, s3c, s3d/RESULT.md). Delivered in PR 2941 (head 41f7c4935be): frozen stop planning, 30-min intake slice, A = ref-log read-ahead up to the last record planning read present (1a46fd2f57e), C = manifest read-ahead across logs (143dc40873a; exact GETs, no cache lookup, no HEAD, no byte reservation: owner's decision).
Walk rate, ref logs/s: no change 6-15; A alone 15-18 (manifest wait 66 ms per log = 73-78 % of the slice); A+C at cas_gc_io_concurrency 16: 51-54; at 48: 103-132. Complete rounds inside a 60 min load: 0 / 1 / 2 / 3. Deleted with A+C: width 16: 9,434 manifests, 44,032 ref objects, 0 bodies; width 48: 7,817 bodies, 54,904 manifests, 140,684 ref objects; prefix fell 360,826 -> 192,150 after the load.
NOT reached: steady state. Rounds lengthen (width 16: 764/2232/4241 s, third cut by the slice; width 48: 281/854/1437/3205 s); objects still rising at the end of the load; no two consecutive complete rounds with body deletions inside the load. At width 16 the walk (52/s) is below ingress (66/s).
Where round time goes now (tmp/intents/measure/phases/BREAKDOWN.md, 13,014 s of long rounds): walk 33.5 %, fold_reduce 33.5 %, planning 20.8 % (serial, about 450 s per 200 lives: CAS-532), ref_object_cleanup 6.8 %, listing 4.1 %, deletes 1 %.
Ref-log cleanup plans 0 objects until a table has a ref snapshot (published after 256 logs): by design.
Caveats: the phase study used cas_gc_log rows, per-minute events and code; system.blob_storage_log and system.cas_log were not dumped by the stands; two stands ran in parallel on one host.
---

author: Claude
created: 2026-11-24 19:38
---
2026-11-24: PR 2941 merged into antalya-26.8 as 5d403850d26 (head 41f7c4935be). Not in it: c138c66a926 (candidate HEAD read-ahead fix, CAS-535 part c) and b0fb702cc1a (unit suite 272 s -> about 100 s, CAS-536); both sit on local branch work/antalya-26.8/cas-gc-followup-1, gated in release and ASan, reviewed, waiting for a new PR.
---

author: Claude
created: 2026-11-24 20:18
---
Correction: after the merge of PR 2941 the candidate HEAD read-ahead fix is d052eea7ef0 on local branch work/antalya-26.8/cas-gc-followup-1, not c138c66a926 as the note above says. The unit-suite commit is f1eead38b8d.
---
<!-- COMMENTS:END -->
