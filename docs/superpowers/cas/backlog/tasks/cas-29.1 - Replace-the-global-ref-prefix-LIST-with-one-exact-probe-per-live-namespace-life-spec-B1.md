---
id: CAS-29.1
title: Reduce GC scans of old reference logs (spec B1)
status: To Do
assignee: []
created_date: '2026-07-29'
updated_date: '2026-12-23 11:28'
labels:
  - 'user-impact:high'
  - 'area:gc'
  - 'complexity:large'
  - 'confidence:solid'
  - 'origin:otel-demo-audit'
  - 'origin:2031-triage'
  - 'theme:parity'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'difficulty:high'
  - 'risk:high'
  - 'estimate:2w'
  - '26.6:out-by-freeze'
  - 'ga-20261122:blocker'
  - 'ga-gate:G3'
milestone: m-1
dependencies: []
references:
  - CA/Gc/CasGc.cpp
  - CA/Backend/CasObjectStorageBackend.cpp
  - 'https://github.com/Altinity/ClickHouse/issues/2429'
documentation:
  - docs/superpowers/specs/2026-09-25-cas-gc-rounds-in-minutes-design.md
  - docs/superpowers/reports/2026-09-25-otel-demo-cas-s3-budget-audit.md
parent_task_id: CAS-29
priority: high
type: feature
ordinal: 36000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Garbage collection scans old reference logs on every round. As the pool grows, cleanup can take much longer.

**Example.** On otel.demo, one scan read 4.6 million keys and took about 1575 seconds.

**Goal.** Decide whether a round can defer without scanning every old reference log. Preserve safe intake and cleanup.

**Details.**
- The following is the original B1 proposal and historical evidence. Its one-GET probe and hot-life LIST are superseded; generation 3 cursors may be tombstones. Re-plan using checkpoint-grounded observations. The owner postponed removal of the global listing until after release on 2026-11-23.
- `listRefPrefix` is one LIST of `<prefix>/cas/ns/stream/`, O(all `_log` keys). On otel.demo that is 4.6M keys, ~1575 s and
~1.2 GiB resident per round (audit F19); earlier it was 79% of GC wall time (2026-08), the audit re-measures 30-42%.
The S3 async iterator also schedules one global-pool job per page, ~1,500 short-lived threads per round (audit F24).
B1: take `Live`/`Removing` lives from the catalog cut, issue one exact GET of `refLogKey(life, last_folded + 1)` per life
on the round's io pool (404 = quiet), and LIST only a hot life's stream from `start-after` = its covered floor.
`shouldDeferRound` is decided from the probes. LIST is not consulted for the verdict, so decision-2 is untouched.
Before reusing the LIST path, confirm `max_keys` propagation into `S3ObjectStorage::iterate` (audit F6: ~3 requests per
1000-key page).

- Provenance: BACKLOG/gc.md#gc-defer-decision-list-cost and [gc-frontier-one-list]; verified 2026-09-26 against aefe80eba98 (cas-gc-rebuild) and altinity/antalya-26.6: global LIST still in place on both.

- Update 2026-11-21: CAS-487 (generation 3 cursors can be tombstones) and the 2026-10-12 owner note change the scope: the intake needs a `_ckpt` read plus a probe per life, not exactly K GETs (AC #1); re-plan against current code before starting.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 For K quiet lives, `defer_decision` avoids a global LIST and uses checkpoint-grounded probes with documented cold and warm request counts.
- [ ] #2 The DEFER verdict and `ref_tables` match the global-LIST oracle for the same state.
- [ ] #3 A `_log` key above the floor omitted by an injected LIST omission still folds; a key below the floor is never touched.
- [ ] #4 On otel.demo `defer_decision` wall time no longer grows with `_log` keys below the floor of quiet lives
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
Rejected alternative (from gc.md, deferred rounds pay the full LIST): a cross-round index of dead lives does NOT help by itself; S3 still walks their keys, only the parsing is saved.

First recorded: 2026-07-29 (539584ac324, by 'GC-DEFER-DECISION-LIST-COST')

2031-triage CAS-035: the audit's 'a GC round fully lists `cas/ns/stream/` and retains every key in memory, also on rounds that then defer' is this LIST; the edge-run memory half is CAS-88.

2026-10-12: after https://github.com/Altinity/ClickHouse/pull/2542 (CAS-359) the listing has two more consumers: `hintRefLogsWithinEpoch` hints only ids in `RefScanSummary::logs_by_life`, and the intake lookahead stops at the first id absent from `RefTableListing::logs`. Step 3's per-life LIST from the covered floor returns exactly the range the hinter needs (floor to `_ckpt.committed_through`), so build `logs_by_life` from it; the cost map's 'fold_ref_intake does not use the listing' no longer holds for the hints, the exact-key walk stays independent.

2026-10-12, owner: step 3's per-life LIST is not needed for the fold either. Ids are dense from the cursor to `_ckpt.committed_through` within an epoch, and `{E,1}.prev_epoch_seal` gives each older epoch's last id by exact GET (one per epoch crossed). The hint bound of PR 2542 moves to that back-chain (CAS-359 AC #9), so the fold consumes no listing; what still reads `listing.snapshots` is the baseline guard (no cursor, no `_ckpt`) and the rebuild health check, which need their own exact-key source or B2's cleanup listing.

2026-11-12 defaults review: with 2000 tables in the pool `defer_decision` lists every ref-log key each round: 91k keys at round 7, 366k at round 16, 104 s of a 147 s round (`mt1000_base`; the same with budgets 0). A table's logs are deleted only after its snapshot, taken every `snapshot_log_count_threshold` = 256 logs, so the steady listing is up to 256 x tables. Report v2: docs/superpowers/reports/2026-11-11-cas-defaults-review.md on branch cas-297-defaults-review (f9ec0861aff); run data master/tmp/cas297/runs; binary PR 2805 @41d4a78eeb9.

2026-11-12 correction after an independent check of the report against run data (docs/superpowers/reports/2026-11-11-cas-defaults-review.check.md.txt, a49f8a8e45f): the 256-keys-per-table plateau was not reached: the listing was still growing by about 50k keys per round at 366k when the 30-minute runs ended, and where the cleanup budget also binds it went past the bound (315k keys for 200 tables in `mt100_base`).

2026-11-13: RCA on PR https://github.com/Altinity/ClickHouse/pull/2831 @a3967637843, run 43379266824 (report tmp/prbundle/wave1/ci2/sanitizer-rca.md): evidence for this task from CI: on the release arm_binary cas-s3 lane the ref keys listed per GC round grow from 3723 to 111086 in 90 minutes and rounds abort at the 120 s request window while listing; see the CAS-47 note of the same date.

CAS-487 changes the intake probe: with generation 3 a cursor can be a tombstone, so the probe `refLogKey(life, last_folded + 1)` is wrong. The intake needs the `_ckpt` read plus a probe per life (2 requests per life, 3 cold), not exactly K `GET`s (AC #1). The note "ids are dense from the cursor to `_ckpt.committed_through`" no longer holds.

2026-11-17: PR 2831 (https://github.com/Altinity/ClickHouse/pull/2831, merged as 0aa837e942e) commit 67f518e7b8f: the intake now reads to the first absent key with a per-round time slice.

2026-12-23: CAS-661 proposes another source of the chain ends: each server reports its ref-log tails in the mount lease. It replaces the per-table probe for live servers, not the other consumers of the listing.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:19
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: Gc/CasGc.h:1010 RoundInput listRefPrefix; CasGc.cpp:902 comment: the round's one full enumeration of cas/ns/stream/ is still in place. Changes: description: Update paragraph appended.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: the global scan is still costly, but the owner dropped the hot-life LIST and the current cursor cannot use the advertised one-GET probe.
Size: L (unchanged). Estimate: 6–9 days after B2.
Assessment: size L, estimate 6–9 days (bucket 2w), complexity high, risk medium -> high, certainty high.
Recommendation: rewrite the task: Keep the no-global-LIST result and define the contract around checkpoint-grounded exact successor reads, including distinct cold and warm budgets.
Finding: Hot scan still feeds DEFER and cleanup. Exact resume uses checkpoints and epoch links, so one GET per life is an invalid target.
Remaining work: Split catalog/seal capture from listing and preserve the pre-fold lifecycle reconciliation and catalog identity checks. Factor the existing checkpoint/start/successor machinery into bounded per-life observations for DEFER, classing missing or conflicting authority as unproven and forcing the validating fold when needed. Preserve due debt, holds and the maximum defer window.
Links: CAS-29 parent; coordinate CAS-29.6 first or land one B1/B2 series with independently reviewed commits. CAS-487's first-absent walk is the baseline; CAS-359's final decision rejects the old PR and references the backlink option.
Owner questions: 1. After hot scan removal, should unexpected off-chain/malformed extra keys be diagnosed only by janitor/fsck, or must regular GC still suppress on observed malformed debris? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-29.1
---

author: freeze-26.6-20261122
created: 2026-11-22 10:08
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences).
Workaround: No defect that users hit.
Consequences: GC discovery cost (performance).
Exposure: Busy pools.
Fix: 6-9 working days.
Effect on this task: No 26.6 optimization; the task continues for 26.8.
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: BLOCKER for moving CAS from Experimental to GA (item Б3, gate G3: space is reclaimed as fast as it accumulates).
What a user meets: Space is not freed as fast as it accumulates. On 26.6 (issue #2429: 2 replicas, 94 tables, default settings) a GC round grew from 98 s to 2800 s in 10 days, deletes hit the 5000-per-round cap, and about 520k bodies waited for deletion. On 26.8 the budgets are removed, but the global LIST, the missing round deadline and a whole-catalog rewrite per dropped row remain, and nothing was measured at real volume.
Trigger and evidence: Observed on 26.8: GCS 2026-11-19 after migration: 33 rounds in 73 min, 13,843 of 14,511 logs applied, 27,211 rows condemned, 0 bodies deleted (CAS-501). Round failures under frequent `CREATE`/`DROP` (CAS-463) reproduced earlier; current severity is unknown.
Workaround today: None; a manual `GC RUN` hits the same phases.
This task's part: Replaces the global ref-prefix LIST of `cas/ns/stream/` that each round does, the cause named in issue #2429 and still present on 26.8. Needed if the measurement fails. Other tasks of the item: CAS-29, CAS-29.10, CAS-321.3, CAS-463, CAS-501.
Needs: An experiment: one long 26.8 run under otel.demo-level load with the debt shrinking cleanly (the CAS-29 gate); if it fails, CAS-29.1 and CAS-29.10 are needed. Owner decision: the target in CAS-501 (question 4).
---

author: study-20261123
created: 2026-11-23 10:36
---
2026-11-23: link with the fixed round-start frontier study recorded on CAS-29 (tmp/intents/measure/intake/STUDY-FIXED-FRONTIER.md). The per-life exact probe of this task (refLogKey(life, last_folded + 1); 404 = quiet; LIST only a hot life's stream from start-after its covered floor; LIST never consulted for the verdict) and the 'frontier proof taken at round start and frozen as the round's target' of that study are the same piece of work seen from two sides: the study assumed the global round-start listing as the hint, which contradicts the owner's direction recorded here and on CAS-359 (the global cas/ns/stream/ LIST is going away). A re-plan of this task against the post-2831 code should take the frozen target from the per-life probes (extended to the first absent key by arithmetic within an epoch and one decode per seal crossed), not from the global listing. Production fact from PR 2542 that bears on it: every remount adds a seal-only epoch to every table (3,876 such epochs on 792 streams), so the probe path must cross seals cheaply.
---

author: study-20261123
created: 2026-11-23 11:00
---
Study 2026-11-23 for the owner's requirement 'the knowledge of the chain end should serve both the ref intake and the manifest sweep; shared request very desirable, not a blocker' (tmp/intents/measure/intake/STUDY-SHARED-FRONTIER.md). REPEATED REQUESTS today, for a life on the sweep page of a deleting round: _ckpt 4 reads (intake + 3 in the sweep); tail bodies (cursor, end] 3 reads (intake, the sweep's owner replay, the sweep's removal walk): activeManifestKeys replays from the snapshot or genesis to the FIRST ABSENT key, i.e. THROUGH the cursor (CasOrphanManifestSweep.cpp:288-313), then walks (cursor, end] again (:356); the end 404 three times plus up to 8 wasted hints; adopted seal 6-7; mount body 2-3. MINIMAL FACTS: intake needs life_epoch, cursor, an absent key probed after the catalog read with its predecessor decoded; the stage-2 sweep (CAS-358) needs the floor before the catalog read, row state, P, snap(P), P.writer_epoch, adopted cursor >= P: no chain end. Shared: catalog row, _ckpt, cursor. ROUND-START RECORD fields and freshness: proven-absent key: this round only; _ckpt sample: stale P is sound; epoch boundaries: hints across rounds; snap(P): while _ckpt names P. P1 (exact probe + per-life LIST for hot lives) vs P2 (no LIST): quiet life both 2 requests and one 404 (the proof 404 cannot go); backlog B: P1 B+2+ceil(B/1000), one 404; P2 about log2(B)/2 extra 404s by galloping or up to 64 at the end with a window; K seal-only epochs: P1 K+3, P2 K+2 if each new epoch's head is decoded before any hint; P2 also loses the LIST witness that turns a lost log above the base into a hold. prev_epoch_seal points BACKWARD only ({E,1} names the tombstone that closed the previous epoch): a forward walker needs an anchor epoch (P.writer_epoch below P; the live epoch from the mount body above P; committed_through, which CAS-359 AC#9 assumed, is gone). ORDER implied by decisions on file: sweep cadence (CAS-358 stage 1; PR 2800) -> fixed round-start target from per-life probes after the catalog read with the 60 s slice and the pass-1 cap removed or raised -> this task together with CAS-29.6 (no global LIST) -> read-ahead clamp -> CAS-358 stage 2 -> CAS-29.10. Smallest first step: the fixed target within one round: no format change, not redone when the LIST goes. Needs owner approval: a target carried across rounds, a new meaning for condemn_round, CAS-387, a persisted epoch-boundary index. Document disagreements found: this task's AC#1 and description step 3 contradict its own notes; CAS-487 is To Do although part A merged; the 2026-10-14 spec still says 'to committed_through'; CAS-359 is Done while PR 2542 is open.
---

author: owner-direction-20261123
created: 2026-11-23 12:43
---
Owner, 2026-11-23, on the witness for a quiet life whose first successor was lost (design: tmp/intents/frontier/SPEC-astra-r2.md section 4): paying a real extra request on every round for an extremely rare / 'impossible' case is bad; pay 'sometimes' instead: for example, if a life showed no movement for X rounds, do the LIST then. Notes for the design of slice 4 (not decided): (1) a check every X rounds is DETECTION with a latency of up to X folds, not a veto: the wrong delete of the counterexample needs two folds (intent, then delete), so it can happen inside the window; (2) cost scale for 792 quiet lives: a witness on every fold is 792 LIST pages per fold, about 46 times fewer pages than today's global enumeration (about 4,600 pages on EVERY invocation), and less than the proof probes themselves (2 exact reads per life per invocation); every X-th fold divides it by X; (3) a narrower trigger to examine: only GC's own ref-object cleanup and the namespace janitor delete _log objects, so the internal-defect case can only arise in a life whose objects GC itself just deleted: checking the witness of a life on the fold after cleanup removed objects in it would target exactly that case; unverified idea. In slice 1 the question does not arise: the global listing still supplies the veto.
---

author: owner-decision-20261123
created: 2026-11-23 12:53
---
Owner decision 2026-11-23 for the release: as a temporary solution use the results of the EXISTING global listing both for exact read-ahead and for the hint of the chain end; the rework of this task (per-life probe, per-life LIST, no global listing) is postponed until after the release; the code written now must keep the hint source swappable (the walk and the proof must not depend on where the hint came from; an empty hint is a supported input).
---
<!-- COMMENTS:END -->
