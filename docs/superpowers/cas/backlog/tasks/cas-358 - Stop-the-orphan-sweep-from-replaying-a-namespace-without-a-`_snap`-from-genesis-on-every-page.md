---
id: CAS-358
title: Reduce repeated orphan-sweep reads
status: To Do
assignee: []
created_date: '2026-10-12 09:50'
updated_date: '2026-11-23 11:04'
labels:
  - 'user-impact:medium'
  - 'area:gc'
  - 'confidence:plausible'
  - 'needs:measurement'
  - 'origin:review'
  - 'impact:cost'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'complexity:large'
  - 'difficulty:high'
  - 'risk:high'
  - 'estimate:2w'
milestone: m-1
dependencies:
  - CAS-391
references:
  - 'https://github.com/Altinity/ClickHouse/pull/2542'
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Gc/CasOrphanManifestSweep.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasRefCkpt.cpp
priority: medium
type: research
ordinal: 452000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Orphan cleanup repeatedly reads reference history, increasing object-store requests and cost.

**Example.** The `otel.demo` run read about 0.98 million reference logs per day and deleted no bodies that week.

**Goal.** Pace sweep circuits and reduce the reads needed to prove a manifest is unused.

**Details.**
- Current code implements cadence as `orphan_manifest_sweep_interval_sec`, default 3600, with a durable completion time. This differs from the original stage 1 below. `Gc/CasGc.cpp:1005` uses it.
- The snapshot-only owner view remains open: `Gc/CasOrphanManifestSweep.cpp:263` still uses `activeManifestKeys`.
- The original decision and evidence follow. Stage 1 criteria describe the old proposal and need an owner decision against the shipped behavior.

**Original decision (2026-10-14): two stages, no on-store state, no fold or writer change.** Spec: `docs/superpowers/specs/2026-10-14-cas-orphan-sweep-cadence-and-snapshot-view-design.md`. The owned-manifest-set design (`2026-10-13-cas-orphan-sweep-owned-manifest-set-design.md`, rev.8) is withdrawn: its backfill of pre-existing lives is a second reference-tracking machine for a janitor that reclaims ~1 000 bodies a month.

1. **Cadence (ship first).** The sweep runs as a circuit (pages from an empty cursor until the LIST wraps) at most once per `manifest_sweep_interval_sec` (default 86 400); between circuits a round does no LIST and no reads. Clock in leader memory (`mono_ms_fn`), reset on lease acquire, so a new leader starts one circuit at once. Per-page behaviour unchanged. ~20 lines in `Gc/CasGc.cpp` plus one setting.
2. **Snapshot view (later).** The owner view of a catalog-named life is the checkpoint-named snapshot read through `readCheckpointSnapshotBase` (at most four GETs per namespace per page). Delete iff: floor-eligible (CAS-36), row not `Creating`, `P` exists and `K ∉ snap(P)`, build epoch `E < P.writer_epoch`, coverage clean and fold cursor `C ≥ P`. Otherwise retain under a counted class (`NoSnapshot`, `InSnapshot`, `SnapshotEpoch`, `CursorBelowSnapshot`). The original decision used the floor alone for keys with `E < _ckpt.life_epoch` (an older life of the same name) and rowless keys. Rev.4 removed that shortcut for older-life keys: apply rules 2–5 and retain them under `NoSnapshot` when no snapshot exists. Rowless keys still use the floor alone. `activeManifestKeys` and the committed-tail walk are deleted; `gc_round_sweep_recovery_op_budget` stays declared as an accepted no-op (unknown `cas_` settings refuse the disk). Candidate-body read-ahead stays. Stage 2 prerequisites: CAS-36 (floor before the catalog read), CAS-391 (grant epoch checked at append, on every writer), CAS-362/363; rollout rule in spec §4.6.

**Original measurements.**

`activeManifestKeys` (`CasOrphanManifestSweep.cpp:192`) replays the table from `_snap` or genesis (`CasRefCkpt.cpp:176-180`) on every page that nominates a candidate in the namespace, then walks the committed tail a second time. A `_snap` exists only above 256 logs or 1 MiB (`CasPool.h:290-291`); every remount adds a seal-only epoch.

| metric | PR 2542 stand | otel.demo (7 days to 2026-10-13) |
|---|---|---|
| streams / with a `_snap` | 792 / 74 | — |
| seal-only epochs | 3 876 | — |
| sweep ref-log GETs per day | ~956 k | ~0.98 M (0.29 M taken, 0.69 M read-ahead wasted) |
| bodies deleted by the sweep | — | 0 in the week, 1 077 since 2026-09-14 |

**Rejected options.**

- Fold-maintained owned-manifest set (spec rev.8): backfill complexity, five codex rounds each found a new hole.
- Blob in-degree as the owner set: sharded by blob hash; inline-only manifests have no edge rows.
- `_snap` threshold counting seal-only epochs: shortens the replay, keeps it.
- Circuit stamp in `gc/state`: format frozen since 26.6.4.
- `LIST _snap/` as the source: a `_snap` whose `_ckpt` CAS did not land is not a base.

**Related work.**

- CAS-36: floor before the catalog cut; unchanged, step one of the page.
- CAS-359: `prev_epoch_seal` hint bound; still useful for writer recovery and the fold, the sweep no longer hints.
- CAS-387: one sequence per life; orthogonal.
- CAS-386: prune vs adopted seal; orthogonal.
- CAS-87, CAS-86, CAS-310: superseded or absorbed by stage 2 (the tail walk is deleted; the CAS-310 invariant is a stage-2 TLA property).
- Optional follow-up, not needed for correctness: writer publishes a `_snap` after a recovery that found a non-empty tail (`admitSnapshotPublishUnderStateLock`, `CasRefLedger.cpp:4140`).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Stage 1: setting manifest_sweep_interval_sec (default 86400, 0 = circuits back to back); a round with an empty cursor before the deadline does no LIST and no reads and reports idle=1; a circuit in progress continues regardless of the clock; new leader starts a circuit at once; tests S1-S8 of spec §3.5 green; the cadence clock resets on a lease ownership change, never on a same-owner renewal
- [ ] #2 Stage 1 measured on otel.demo: sweep GETs per day and 404s per day before and after, in a report under docs/superpowers/reports/
- [ ] #3 Stage 2: the owner view is readCheckpointSnapshotBase only; activeManifestKeys, the committed-tail walk and the sweep's ref-log read-ahead hints are deleted; candidate-body read-ahead stays; gc_round_sweep_recovery_op_budget stays declared as an accepted no-op; no _log GET outside {P, predecessor seal} (T7)
- [ ] #4 Stage 2: manifestDeletionPremise implements the five rules of spec §4.1 with retain classes NoSnapshot, InSnapshot, SnapshotEpoch, CursorBelowSnapshot; older-life keys (E < life_epoch) follow rules 2–5 and retain under NoSnapshot without a snapshot; rowless keys use the floor alone; T1-T17 of spec §4.7 green; sweepNamespace and the cursor page agree (T12)
- [ ] #5 Stage 2: floor sampled before the catalog cut (CAS-36) unchanged
- [x] #6 TLA: CaGcRootLocalPartManifestCore gets snapPos and the snapshot-based GSwView; sab_cursorbelowsnap reproduces the CAS-310 trace (committed removal in (C,P]) and sab_snapepoch deletes a build granted and promoted after P in P's epoch and ended before the floor sample; the fix configs stay green
- [ ] #7 Docs: garbage-collection.md subsection on orphan manifests (circuit, five rules, retain classes, no-snapshot case, settings) and the manifests-and-refs.md flow note; the withdrawn spec carries a status line pointing at the new one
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
Decision log (times are commit times, local):

- 2026-10-12 11:50 (13d8fe980e7): opened from the review of PR 2542; contributor asked which direction we prefer.
- 2026-10-12 14:46 (18d614a00bd): blob in-degree evaluated and rejected; owned-manifest set from the fold preferred.
- 2026-10-12 14:55 (e1864a2b168): owner decision, no replay at all; `_snap` threshold is not the fix. PR 2542 later decided not merged (CAS-359).
- 2026-10-12 15:09 (4822008176b): owner constraint, forward compatibility with no operator action; rules 1-5 in Description.
- 2026-10-12 (7909f9d2bb7, CAS-305): `as_of` is the existing `RefTxnId` pair; finality still comes from seals until CAS-305 (d).

2026-10-12: overlaps CAS-36 (same function, `planManifestCursorPage`). The CAS-36 fix proves safety by observation order floor → catalog cut → owner view; here the owner view is older than the round (fold set `as_of` the cursor), so a build that ended after the cursor but before the floor read is visible only in the tail read, which must follow the floor sample. Rule 4 would retain rowless namespaces forever because the fold has no set for a namespace without a row. Three ACs added; depends on CAS-36.

- 2026-10-13 (e6d1e390336): design spec docs/superpowers/specs/2026-10-13-cas-orphan-sweep-owned-manifest-set-design.md, rev.1. Sweep reads no ref log; owned set per gc-shard keyed (life_id, ManifestRef); seed exactly at the cursor, deferred while _snap is above it, no as_of state; owned seal is a side object, fold seal bytes unchanged.

- 2026-10-13: backlog cross-check. Closes CAS-87; absorbs CAS-86 and CAS-310 (deps set on them); notes left on CAS-315, CAS-46, CAS-29.6, CAS-29.10 (spec §9). Unchanged by this design: CAS-36, CAS-357 (floor stays step 1), CAS-37, CAS-91, CAS-139, CAS-311, CAS-29.12, CAS-338.

- 2026-10-13: spec reviewed by codex gpt-6-astra high, five rounds (tmp/cas358/codex_spec_review_1..5.md): 8/6/4/5/3 findings, verdict on rev.6 APPROVE WITH MINORS, minors applied in rev.7. Main corrections along the way: ownership deltas independent of bodies; candidate-first two-pass sweep; seed exact at C with T >= C precondition, endpoint check, admission-to-completion budget, zero = unlimited, fairness cursor seed_after; delta admission whitelist; empty-run initialization; HEAD/GET-404 re-evaluation; historical foldOwned and cursor-epoch gate in the model; keep=1 adopted-generation prune split out as CAS-386.

- 2026-10-13: owner question 'can the sweep rely on the latest _snap alone?'. Yes with one guard: delete only if below floor, absent from snap(P), build epoch < P.writer_epoch, and the fold cursor C >= P (every -1 at or below P folded). No on-store state, no fold change; sweep reads _ckpt and _snap, no logs. Gap: a _snap exists only when the tail exceeds 256 logs or 1 MiB (CasPool.h:290); fix on the writer side by publishing after recovery whenever the tail is non-empty (admitSnapshotPublishUnderStateLock, CasRefLedger.cpp:4140), which also shortens table load. The owned-set design (spec rev.8) is superseded by this if the owner confirms; CAS-387 (epoch out of the log key) is orthogonal and does not remove the second read by itself.

- 2026-10-14: owner decision after the complexity pushback on rev.8: stage 1 cadence (circuit per interval, default a day), stage 2 snapshot-only owner view with the C >= P and E < P.writer_epoch guards. Spec docs/superpowers/specs/2026-10-14-cas-orphan-sweep-cadence-and-snapshot-view-design.md rev.1; rev.8 withdrawn. Rebirth under the same name needs no extra rule: creation over a Removing row waits for the terminal fold and row removal (CasRefLedger.cpp:1349), so older-life keys are decided by the floor alone.

- 2026-10-14: codex gpt-6-astra high round 6 on rev.1 (tmp/cas358/codex_spec_review_6.md): REVISE, 2 critical / 4 major / 4 minor. Critical 1: §4.4 listed the catalog cut before the floor (contradicting the CAS-36 order the spec depends on); fixed. Critical 2: nothing in the writer enforces that an AddPrecommit names a manifest of its own epoch (requireAlive checks the epoch, the runtime is captured later; a self-remount in between mints an epoch-4 grant for an epoch-3 build); the same assumption underlies today's rule (1) and the floor; split out as CAS-391 and made a stage-2 prerequisite. Majors: CAS-362/363 restored as prerequisites; §4.6 mixed-leader claim narrowed to format compatibility (26.6.4 without CAS-36 is unsafe on its own); TLA sketch given historical ownership, committed-removal property and the right sab_snapepoch witness; gc_round_sweep_recovery_op_budget stays declared as a no-op. Minors: CoverageClass names, clamp wording, rebirth wording and T9 target, lease-term vs renewal reset, cost wording. rev.2 adds S6-S8 and T14-T17.

- 2026-10-14: codex rounds 7 and 8 (tmp/cas358/codex_spec_review_7.md, _8.md): 7 then 3 findings, no new design hole. rev.3: stage-2 rollout rule (CAS-391 on every writer, fsck pass), CAS-36 amended to a floor prepass before the catalog read, CAS-391 separated from AdmissionBound, task ACs synced. rev.4: the older-life floor-only shortcut is removed (it would bypass InSnapshot for a pre-CAS-391 cross-epoch grant in the new life); older-life keys go through rules 2-5 and wait under NoSnapshot without a snapshot; the fsck gate is a complete audit (partial == false, unchecked == 0, chain_broken == 0, every AddPrecommit in the authoritative tail checked); CAS-36 AC1 now requires the prepass and the reversed-order mutant.

- 2026-10-14: codex round 9 on rev.4 (tmp/cas358/codex_spec_review_9.md): APPROVE, no new findings; rounds 6-9 went 10 / 7 / 3 / 0. Spec at ea3b16d1dbb is the one to plan from: stage 1 first (no prerequisites), stage 2 after CAS-36, CAS-391, CAS-362/363 and the rollout gate of §4.6.

- 2026-10-15: TLA done (AC #6). CaGcRootLocalPartManifestCore gains snapPos, journal event epoch, OwnedAt, SnapRetain, SnapshotView, INV_COMMITTED_REMOVAL_BODY and six sabotage flags. fix_snapshotview green (5.27 B generated / 772 M distinct, depth 45, 56 min at 28 workers); witness_snapshotswept and witness_rebirthswept reachable; sab_snapcursor (CAS-310 shape), sab_snapepoch (finished-but-owned post-P build), sab_snapmissing, sab_grantcrossepoch(+_rowed, the CAS-391 gap), sab_floorfirst_snap, sab_sweepunfoldedremoval all red as predicted; the 64-cfg legacy battery unchanged. Exhaustive rebirth run (fix_snapshotview_rebirth) left under SLOW=1: does not fit the disk; the rebirth witness stands in. RESULTS.md §cas-358-snapshot-view.

2026-11-17: PR 2831 (https://github.com/Altinity/ClickHouse/pull/2831, merged as 0aa837e942e) commit 20b02254350 bounds the owner replay of `activeManifestKeys` per record against the round's recovery budget and keeps the namespace's candidates when it stops (`recovery_incomplete`). Stage 2 removes the replay; until then this bound applies.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1: no manifest_sweep_interval_sec anywhere under ContentAddressed (stage 1 absent); Gc/CasOrphanManifestSweep.cpp:262,:611,:870 activeManifestKeys still used (stage 2 absent). Changes: impact:cost. Pointers stale: CasOrphanManifestSweep.cpp:192 (now :262).
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged: Both stages remain open; correct the older-life acceptance criterion to match rev.5.
Size: M -> L (label updated). Estimate: 5–7.5 d + measurement.
Assessment: size M -> L, estimate 5–7.5 d (bucket 2w), complexity high, risk low -> high, certainty high.
Recommendation: schedule: Ship the cadence independently, measure it on current code, and gate the snapshot-only sweep on writer fencing and an authoritative history audit.
Finding: Both stages are open. Bounded replay still runs, and older-life keys must pass the snapshot proof.
Remaining work: Stage 1 wires the setting, tracks a monotonic deadline in `Gc` and sets it only after an adopted wrap; preserve a nonempty cursor across ownership changes. Emit `idle` and `circuit_started` and reset the deadline on successful REBUILD as appropriate (`Gc/CasGc.cpp:5261–5280`). Add S1–S8 to `gtest_cas_orphan_manifest_sweep.cpp`, including unsuccessful wrap adoption and regain versus renewal.
Links: Stage 1 has no backlog blocker and can land independently in stabilization. Stage 2 needs the remaining CAS-36 prepass, CAS-391 on every writer plus a complete post-drain fsck audit, and delivered CAS-362/363 on every writer.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-358
---

author: note-20261123
created: 2026-11-23 10:57
---
2026-11-23: https://github.com/Altinity/ClickHouse/pull/2800 ('Add a configurable interval between CAS orphan manifest sweeps', Konstantin Morozov, base antalya-26.8, OPEN, mergeable, 15 commits, last updated 2026-11-23, +1384/-34 in 31 files) implements the CADENCE stage of this task. It was not recorded here before. It departs from the 2026-10-14 decision in three points: the setting is cas_orphan_manifest_sweep_interval_sec with default 3600 (decision: manifest_sweep_interval_sec, default 86400); the schedule is DURABLE: one new field orphan_manifest_sweep_completed_at_ms in gc/state (decision: clock in leader memory, reset on lease acquire, no on-store state); a rebuild resets the schedule, lease renewal and takeover preserve it. Other behaviour: an unfinished traversal continues from manifest_sweep_cursor without waiting between pages; sweep pages run only during ordinary GC folds (the earlier sweep-driven forced folds were removed on 2026-11-23); cas_manifest_sweep_list_budget_keys = 0 pauses the traversal; new phase metrics run_orphan_manifest_sweep, orphan_manifest_sweep_page_listed, orphan_manifest_sweep_completed. An AI audit on the PR found two defects, both fixed; review still required. Not reviewed by this lane.
---

author: note-20261123
created: 2026-11-23 11:01
---
2026-11-23, quick facts about PR 2800 at feb7eb58564 (read, not a review): (1) the new gc/state field orphan_manifest_sweep_completed_at_ms is used ONLY to pace the start of a traversal (orphanManifestSweepDecisionOf: StartSweep / ContinueSweep / SkipUntilIntervalElapsed / Disabled); no delete decision reads it. A clock behind the stored value gives SkipUntilIntervalElapsed, so a leader that wrote a far-future timestamp would postpone sweeps until that time (liveness of the janitor only). (2) Forward compatibility: the current gc/state decoder skips unknown keys (Formats/CasGcStateFormat.cpp:110-111, skipUnknown), so an older binary reads a state carrying the field; when an older leader rewrites gc/state it drops the field, the value reads as 0 and the next new leader starts a sweep at once: harmless. (3) The PR branch is based on the merge of PR 2831 (0aa837e942e); merged with the stabilization series (PR 2941 plus 13 local commits) it conflicts in 10 files: Gc/CasGc.cpp, Gc/CasGc.h, Formats/CasGcStateFormat.cpp and .h, Formats/README.md, ContentAddressedMetadataStorage.cpp and .h, ContentAddressedSettings.cpp, and two docs pages: whichever lands second resolves them.
---

author: study-20261123
created: 2026-11-23 11:04
---
2026-11-23, addendum of the shared-frontier study (tmp/intents/measure/intake/STUDY-SHARED-FRONTIER.md section 8) on PR 2800, facts only. Departures from the 2026-10-14 decision, each a separate choice for the owner: (1) setting name orphan_manifest_sweep_interval_sec vs manifest_sweep_interval_sec; (2) default 3600 vs 86400; (3) a durable gc/state key orphan_manifest_sweep_completed_at_ms, where spec section 5 REJECTED a durable stamp because the format is frozen; (4) wall clock (now_ms_fn) compared across leaders vs an in-memory monotonic clock; (5) a takeover KEEPS the schedule vs a new leader starts a circuit at once; (6) the wait starts at the gc/state commit of the wrapping page vs at the wrap; (7) different metrics and tests (the spec's S1-S8 not mapped); (8) it also changes the SHARED decimal u64 parser for every format (overflow now rejected instead of wrapping). Effect on request volume (inferred): at the default gc interval of 60 s a busy pool with 10k manifests runs about 6 times fewer sweep pages; with 1M manifests about 6 % fewer (a 17 h traversal, then a 1 h wait): a page still reads exactly what it reads today. Stage 2 is unaffected (the PR changes WHEN a page runs, stage 2 WHAT it reads). No conflict with a round-start per-life record: pages run only in folding rounds, where the intake has already produced it. The PR's base lacks intent_sweep_cursor and gc/state generation 4 of the blob-intents line, so the two series conflict textually in CasGcStateFormat and runRegularRound. The header generation is not bumped; the PR's README says rollback to its own earlier three-field reader is unsupported.
---
<!-- COMMENTS:END -->
