---
id: CAS-29
title: Keep garbage collection ahead of incoming data
status: To Do
assignee: []
created_date: '2026-09-25'
updated_date: '2026-12-21 18:34'
labels:
  - 'user-impact:high'
  - 'area:gc'
  - 'complexity:epic'
  - 'touches:settings'
  - 'confidence:solid'
  - 'origin:otel-demo-audit'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'difficulty:high'
  - 'risk:high'
  - 'estimate:more'
  - '26.6:out-by-freeze'
  - 'ga-20261122:blocker'
  - 'ga-gate:G3'
milestone: m-1
dependencies: []
references:
  - CA/Gc/CasGc.cpp
  - 'https://github.com/Altinity/ClickHouse/issues/2429'
  - 'https://github.com/Altinity/ClickHouse/pull/2351'
documentation:
  - docs/superpowers/specs/2026-09-25-cas-gc-rounds-in-minutes-design.md
  - docs/superpowers/reports/2026-09-25-otel-demo-cas-s3-budget-audit.md
priority: high
type: feature
ordinal: 35000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Garbage collection can fall behind and leave object storage growing.

**Example.** On real S3, one run accumulated about 313k objects and deleted none in 105 minutes.

**Goal.** Make rounds finish promptly and show that a sustained backlog drains.

**Details.**
- The staged plan below is historical, not a list of confirmed current implementation gaps. The 2026-11-22/23 S3 run found ref intake was the bottleneck. See the measurement comments and CAS-501; do not assume the local RustFS delete rate applies to S3.
- Historical task detail and provenance follow:

Epic for the plan of record in the 2026-09-25 spec. On otel.demo a round takes hours: the global ref-prefix LIST alone is
4.6M keys, ~25 min and ~1.2 GiB per round (audit F19), graduation pays a serial GET per carried row after restart (F3),
and `pending_deletes` is serial at 44 ms per blob (conclusion 4).
Stage A: parallelism with no change of decisions (A0 persist `marker_confirmed` on carry, A1 graduation gate through the
read-ahead, A2 pinned HEAD window, A3 `pending_deletes` fan-out from PR #2351, A4 manifest-body memo per round).
Stage B: discovery and cleanup O(new) (B1 per-life probe, B2 cleanup lists its own range, B3 per-row licence, B4 janitor).
Stage C: `cas_gc_round_deadline_sec` replaces the count budgets, carry resumes next round, back-to-back rounds.
Section 7 records the multi-node direction the stages must not block.

Provenance: BACKLOG/gc.md#gc-rounds-in-minutes; verified 2026-09-26 against aefe80eba98 (cas-gc-rebuild) and altinity/antalya-26.6 (not built on either). Importer: re-parent the stage tasks from other units onto this epic: u02 #gc-pending-deletes-fan-out (A3), #gc-condemn-head-read-ahead-pinned-window (A2), #gc-reduce-confirm-marker-read-ahead (A1), #covered-log-cleanup-aborts-on-catalog-etag (B3), #janitor-page-hardcoded (B4), #gc-round-budgets-not-backpressure (C), #gc-deferred-round-pays-full-list (likely MERGE into B1 below); u03 audit A0/A4 items and #gc-outcome-budget-skews-round-report-counters (C2).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Every stage A, B and C item of the spec is done or explicitly deferred by the owner
- [ ] #2 On otel.demo with a 500k-blob backlog, round duration stays at the deadline and the backlog decreases linearly
- [ ] #3 After the drain, rounds take under a minute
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
2026-09-30 OWNER DECISION on the request-cuts branch: nothing shipped from it. A0 (29.3) blocked by CAS-30; A2 (29.5) rejected by measurement; memo (29.12) parked, re-measure after CAS-83 (D); janitor batches (29.9) return only with the page-cap change (C). Draft backed up at github.com/filimonov/ClickHouse cas/gc-request-cuts @1edf28f2a9a. The measured GC cost that moved in practice came from CAS-83 (PR #2452): the part-removal flow published two extra manifests per removed part.

2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): partly done. Evidence: Done: A3 fan-out (PR 3000, 3076), B3 licence (`20e4b2fd7f39`), C2 budgets default 0 (`ContentAddressedSettings.cpp:72-80`), listing fix (`bd712122b60`, `e1be3807259`), finish log line (`9614529f050`). Not done: B1 (`Gc/CasGc.cpp:6678` `listRefPrefix` + `enumerateRefPrefix` still the global enumeration), B2 (`CasGc.cpp:5773` `cleanupRefObjects` plans from fold listing), C1/C3 (no `cas_gc_round_deadline_sec`; `kRefIntakeBudgetMs` is a 30 min intake slice, `CasGc.h:749`). No 500k-backlog drain run recorded. Left: Close or defer each unfinished child; AC2 and AC3 need a stand run. Task text already says the plan is historical and points at CAS-501.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:19
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: grep cas_gc_round_deadline_sec in cas-pr1/src: no hits, so stage C is not shipped; epic AC1 open; children 29.1-29.12 carry the stages; marker_confirmed (A0) already exists in CasRecordStreamFormat.cpp:207 as a field. Changes: none.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: XL (unchanged). Estimate: 3–5 weeks across children.
Assessment: size XL, estimate 3–5 weeks (bucket more), complexity high, risk medium -> high, certainty high.
Recommendation: schedule: Keep the epic as a rollout gate and update its stage matrix for the intent protocol before committing to a drain-time target.
Finding: The global ref LIST and cleanup coupling remain. Intake already slices, but there is no shared deadline or catch-up pacing.
Remaining work: Record A0/A1 as superseded on intent HEAD, A2 as rejected, A3 lifetime as accepted or follow-up, and A4's measured go/no-go. Finish B2/B1 discovery and cleanup, then reconcile C1/C3 with the existing intake slice. Set a soft admission deadline at safe family boundaries in `CasGc` and requeue in `CasGcScheduler` only on actionable carry and progress, with fair service even when early families fill their slice.
Links: B1/B2 CAS-29.1 and CAS-29.6 should land together or remove the cleanup dependency first. CAS-29.2–29.5 and 29.12 cover A; CAS-29.7–29.9.1 cover B; CAS-29.10/29.11/29.14 and CAS-1.3 cover C and reporting.
Owner questions: 1. Is this gate for intent-based 26.8 and forward only, or does 26.6 need a separately scored plan? 2. Should the tooling/pool lifetime criterion of A3 stay mandatory, or can it be deferred with A4 pending the new measurements? 3.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-29
---

author: freeze-26.6-20261122
created: 2026-11-22 10:08
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences).
Workaround: No defect that users hit.
Consequences: GC throughput under sustained ingest (performance).
Exposure: Busy pools.
Fix: 3-5 developer weeks.
Effect on this task: No separate 26.6 plan; the umbrella continues for 26.8.
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: BLOCKER for moving CAS from Experimental to GA (item Б3, gate G3: space is reclaimed as fast as it accumulates).
What a user meets: Space is not freed as fast as it accumulates. On 26.6 (issue #2429: 2 replicas, 94 tables, default settings) a GC round grew from 98 s to 2800 s in 10 days, deletes hit the 5000-per-round cap, and about 520k bodies waited for deletion. On 26.8 the budgets are removed, but the global LIST, the missing round deadline and a whole-catalog rewrite per dropped row remain, and nothing was measured at real volume.
Trigger and evidence: Observed on 26.8: GCS 2026-11-19 after migration: 33 rounds in 73 min, 13,843 of 14,511 logs applied, 27,211 rows condemned, 0 bodies deleted (CAS-501). Round failures under frequent `CREATE`/`DROP` (CAS-463) reproduced earlier; current severity is unknown.
Workaround today: None; a manual `GC RUN` hits the same phases.
This task's part: The epic (GC rounds in minutes) and its gate: one long run under load; epic, 3-5 weeks. Other tasks of the item: CAS-29.1, CAS-29.10, CAS-321.3, CAS-463, CAS-501.
Needs: An experiment: one long 26.8 run under otel.demo-level load with the debt shrinking cleanly (the CAS-29 gate); if it fails, CAS-29.1 and CAS-29.10 are needed. Owner decision: the target in CAS-501 (question 4).
---

author: measurement-20261122
created: 2026-11-22 20:02
---
Measurement 2026-11-22 on the antalya-26.8 stabilization series head (binary of 06a7be5aa58; local two-server stand, RustFS at about 1 ms, no faults, stand-default GC settings; report tmp/intents/measure/l4/RESULT.md). Load: 94 ReplicatedMergeTree tables, one 2,000-row insert per table every 10 s (564 inserts per minute, 18.8k rows per second), TTL 30 min, 2 tables dropped and recreated every 10 min. VERDICT: FAIL, early: GC does not keep up. Pool objects 77k / 208k / 364k / 487k at 15 / 45 / 75 / 101 min, about 4 GiB per 10 min with no plateau; unreferenced objects 143 / 44,023 / 81,898 / 105,791; GC round time 1.7 s median in the first 15 min, then single rounds of 1,137 s and 2,165 s, and a round unfinished after 33 min at the stop. The run was ended at 101 min by its own 40 GiB disk guard, so the 3-hour criterion and the drain were not measured. What grows is serial per-object deletion: ref_object_cleanup 1,110 s for 46.6k ref logs (42 per second), manifest_deletes 751 s for 27k manifests (36 per second), pending_deletes 362 s for 13.7k bodies (38 per second); the pool gains about 80 objects per second and these paths delete about 40 per second; fold_ref_intake stays small. That is about 25 ms per deleted object on a store that answers in 1 ms, so the rate is not bound by the wire here. Write side unaffected: 0 failed statements of 56,955 inserts, insert p50 0.18 s rising to 0.6-1.5 s; 0 of 60 rounds aborted; fsck 0 dangling. Not shown: a lower rate at which GC keeps up; real-store latency; the drain.
---

author: measurement-20261122
created: 2026-11-22 21:19
---
Follow-up 2026-11-22 to the measurement above (report tmp/intents/measure/delrate/RESULT.md): the FAIL verdict of that run is largely a property of the LOCAL STORE, not of GC. Attribution of the ~25 ms per deleted object: HEAD and GET stay at 1 ms, but writes on this RustFS (one node on a shared, 87-98 % busy host disk) cost 10-60 ms: PUT 11 ms alone and 30 ms under load, a conditional DELETE 30 ms alone and 60-89 ms under load, DeleteObjects 6.7 ms per key alone and 15-18 ms under load; the store completes about 110-150 write operations per second in total, the inserts take about 104 PUT per second, which leaves about 40 deletes per second. The same code deletes 2-3 times faster once the load stops (ref_object_cleanup 41 -> 95-133 per second, manifest_deletes 31 -> 67-71, pending_deletes 34 -> 107). No throttle, sleep, Keeper call or per-object fsync in the three phases; pending_deletes is one conditional DELETE per body on the GC I/O pool (cas_gc_io_concurrency, default 16); manifest_deletes and ref_object_cleanup are batch DeleteObjects sent serially. Raising cas_gc_io_concurrency to 64 does not raise the rate (100 vs 107 per second; latency per DELETE 151 -> 632 ms): the store is the cap. So this stand cannot answer whether GC keeps up: that needs a store whose write capacity exceeds the load (a real S3 / GCS run). ONE PRODUCT-SIDE FINDING remains: under load 128 of 309 batch-delete attempts of ref_object_cleanup were aborted at the 5 s cas_attempt_timeout_ms and re-sent with the same keys (640 s of the 1,125 s phase), while the store kept deleting after the abort: a per-attempt timeout sized for single-object requests is applied to a bulk request of up to 1000 keys.
---

author: measurement-20261123
created: 2026-11-22 23:37
---
Measurement 2026-11-22/23 on REAL AWS S3 (us-east-1, from a host about 145 ms away: HEAD/GET 141-147 ms, PUT 269 ms, conditional DELETE 153 ms, DeleteObjects 2.6 ms per key; binary of 06a7be5aa58; report tmp/intents/measure/s3/RESULT.md). Load: 94 ReplicatedMergeTree tables, 200 rows per insert, 564 inserts per minute for 51 min, TTL 5 min, 0 failed statements. RESULT: GC fell behind and never reached a deletion phase: objects grew linearly at about 6,200 per minute to 313k; GC deleted 0 objects in 105 minutes (load, drain and cleanup); rounds 7-11 took 958-1,558 s each and applied about 13k ref logs per round = 14 ref logs per second, every round with suppress_destructive (no deletion before a full cut of the ref logs), while the load produced about 67 ref logs per second (206k ref keys in 51 min). So on a store with real latency the limit is the FOLD'S REF INTAKE, not the delete phases (the store itself did 93 conditional DELETEs per second at width 16 and about 385 keys per second by DeleteObjects). This matches the netem rehearsal (17.6 ref logs per second at 80 ms; rate x round trip constant; 97 % of the intake waiting on manifest reads taken one at a time). Scaling by that constant, an in-region store at about 20 ms would intake about 75-100 ref logs per second: marginal against this load. Not shown: deletion rates on S3; whether the 5 s bulk-delete abort reproduces; a load at which GC keeps up; in-region latency. cas-fsck could not scan this pool inside 900 s.
---

author: study-20261123
created: 2026-11-23 10:04
---
History study 2026-11-23 (tmp/intents/measure/intake/STUDY-2831.md): PR 2831 (merged 2026-11-17, 0aa837e942e) turned the GC intake's per-round target from FIXED to MOVING. BEFORE (2b84369e24d): an append was 4 requests incl. a _ckpt read-modify-write with committed_through = id, published before the acknowledgement (Pool/CasRefLedger.cpp:3293-3297, :4040-4051); a round read _ckpt once per namespace and walked only to that value; proven iff resolved_through == committed_through (Gc/CasGc.cpp:2835-2851); the design comment at :2407-2424 says the bound is 'FROZEN AT ROUND START ... diverges the moment a writer keeps up ... Measured: zero completed rounds in 42 minutes': the fixed bound was introduced by PR 2159 (c770be91e83, 2026-08-26) to fix exactly that. AFTER: an append is one _log create; _ckpt holds only life_epoch and checkpoint_snapshot_id (written at creation, at snapshot publish every 256 logs or 1 MiB, and by the gen-3 stamp); a namespace is proven only by an absent key or a terminal record read in the round (Gc/CasGc.cpp:2865, :2878-2886); pass 1 takes a window of 64 and is never cut, pass 2 starts no read after 60 s; a cut namespace is unproven (67f518e7b8f). The deletion gate itself is identical before and after (frontier_proven == frontier_namespaces): satisfiable under continuous writes BEFORE, not AFTER once the writer outruns the walker. Per-record cost is UNCHANGED by the PR (both versions read each _log body and then that log's manifests; neither reads snapshots): the ~14 logs per second at 145 ms is older. Inferred, not measured: BEFORE at 67 produced vs 14 applied would still delete every round, with the round time growing about 4.8x per round. The trade-off was written down in the design (2026-11-14 one-request ref append spec, section 3.4 and risk row 3: 'No blob is reclaimed ... a writer that outruns the walker until the intake slice ends, round after round (CAS-31)'; CAS-487 notes) but NOT in the PR description, whose tables are write-side only; no GC intake rate was measured for the PR; the user doc garbage-collection.md:315-317 says a concurrent writer 'changes nothing', which is wrong for the proof. No pre-PR run had a writer faster than the walker (otel.demo 2026-09-15: about 11 logs per second, GC kept up). A fixed target available on the store today: the round-start LIST tail (presence only; hot LIST untrusted for an end) and _ckpt.checkpoint_snapshot_id (lags the tail by up to 256 logs). Owner, 2026-11-23: a _ckpt write on every append is not coming back; question under study: can the fold read ONLY the published snapshot.
---

author: study-20261123
created: 2026-11-23 10:08
---
Owner's question 2026-11-23: 'would it be enough for GC to read ONLY the snapshot?' Study answer (section 'Added question' of tmp/intents/measure/intake/STUDY-2831.md; a second independent study is running): UNSAFE as the code stands, and not live. Safety: the blob-intent protocol itself depends on the fold's frontier: a writer that reuses a body after a HEAD with no intent adopts it because 'the edge was durable before the HEAD, so the next destructive cut counts it' (Pool/CasPartWriteTxn.cpp:408-412; blob-protocol.md: 'the round that deletes the body takes a later cut, sees the edge'; Gc/CasGc.h:40-46). Schedule: edge above snapshot S, HEAD, no intent, adopt; round n creates the intent; round n+1 still folding S deletes the body: a part references a missing blob. Neither gc_recheck_verdict nor the build floor nor the heartbeat floor protects it. A snapshot is the full live ref table (ref -> manifest; no blob edges), written only by the namespace's own fenced-in writer when its tail exceeds 256 logs or 1 MiB; nothing publishes on idle, shutdown or recovery; GC neither reads nor writes snapshots. Liveness: garbage of a quiet namespace under the threshold waits without bound; of a dropped table forever (a terminal record is never in a snapshot); of a dead writer nobody remounts forever; parts born and removed between two snapshots are never counted and leak. What the pre-2831 fixed target relied on: it was an ACKNOWLEDGEMENT FENCE: an append was acknowledged only after committed_through covered it (2b84369e24d: CasRefLedger.cpp:4040-4051), so every edge a writer could reuse against lay at or below every later round's sample; quiet, dead and dropped namespaces were all covered by that ceiling. The last published snapshot does not give that invariant: acknowledged adds live above it. Inferred, not read: the deletion schedule and the transient-part leak.
---

author: study-20261123
created: 2026-11-23 10:14
---
Second, independent study of the snapshot-only fold, 2026-11-23 (tmp/intents/measure/intake/STUDY-SNAPSHOT-FOLD.md): SAME VERDICT, UNSAFE as the code stands. Deciding citations: Pool/CasPartWriteTxn.cpp:410-411 (the writer adopts 'because the edge was durable before the HEAD, so the next destructive cut counts it'); Gc/CasIntentRules.cpp:144-147 (delete 'only an untouched zero, on a complete intake'); and our own spec docs/superpowers/specs/2026-11-19-cas-gc-body-delete-zero-proof.md:93: 'A jump over records to a snapshot does not establish saw_add == false'. Schedule walked through the delete path with nothing refusing it: part Q owning body B dropped at or below snapshot S; writer appends PrecommitAdd(P) as log L > S, HEAD B sees t1, intent GET 404, adopts; round n (folding S) creates the intent for t1; round n+1 sees no change for B -> PendingBody -> DeleteBody; decision HEAD still t1; DELETE If-Match t1 succeeds; P names a deleted body. Per family: blob bodies and standing intents UNSAFE; owner-removed manifests safe (a manifest is fresh per build: inferred); orphan manifests sound (the sweep replays the chain itself, cost unchanged); _log and _snap safe; _ckpt and dead-life objects safe but never reclaimed. Also: the older of two snapshots may already be deleted (cleanup removes every snapshot below the checkpoint regardless of the GC cursor: CasRefProtocol.cpp:888-891); GC persists only last_folded_ref_id (a ref-log id); a part added and dropped between two snapshots is lost to a diff, which the zero-proof argument needs. Safe only if each round's target covered every ref-log record already durable when the round reads the catalog: nothing written today lets GC prove that without walking the tail.
---

author: study-20261123
created: 2026-11-23 10:33
---
Study of a fixed round-start frontier, 2026-11-23 (tmp/intents/measure/intake/STUDY-FIXED-FRONTIER.md), prompted by the owner's remark that the race with writers always existed (a round read up to _ckpt while writers appended). The exact safety requirement is weaker than reaching the live end: the zero-proof spec needs only that the end probe is SENT AFTER the round's catalog read C (specs/2026-11-19-cas-gc-body-delete-zero-proof.md:55-56: 'A successful end probe, sent after C, shows that f[i] covers every record durable at C'; :211: 'The argument uses no clock and no bound on how late the delete takes effect'). Verdict on moving the frontier proof (an exact 404, the listing only a hint) to the START of the round and fixing it as the target: SOUND WITH FIVE CONDITIONS: (1) every probe is a fresh exact GET sent after C; (2) the record just below the absent key is decoded first (a seal moves the probe to {next_epoch,1}); (3) the target counts only if the walk from the cursor applies the record whose successor is the probed key; (4) the walk reaches the target in the same round; (5) parent validation, the untouched-zero rule and source confirmation of copies stay. Contiguity, epoch boundaries and late-landing writes: same exposure as today's end-of-walk probe. Within an epoch the next key is arithmetic; a pre-pass reading only _log bodies would run at about 700 logs per second (inferred). The 60 s intake slice existed only because a moving target never ends (67f518e7b8f: 'bounds a walk that a writer outruns'); a fixed target ends by itself. A target carried ACROSS rounds is UNSAFE in the naive form (two schedules lose data) and needs new gc/state fields (owner approval). The 2026-11-14 consults had suggested freezing ('Once a valid absent key is chosen, freeze it'; 'Sparse exponential probes can seek an upper bound and then freeze replay beneath it'); the spec froze at the first absent key but found it by replaying. The 2026-08-03 LIST verdict does not apply (the listing is a hint; the proof is the exact 404). DOES NOT FIX: the walker rate (about 14 logs per second at 145 ms, one serial manifest GET per log); with writer > walker rounds delete again but round time grows about 4.8x per round; deletion under continuous writes returns only with the slice removed or raised (and pass 1 not capping a namespace below its target). All schedules are traced, not run; not checked: whether key_touched counts every delta kind the zero-proof saw_add needs.
---
<!-- COMMENTS:END -->
