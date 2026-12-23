---
id: CAS-29.8
title: Verify per-namespace reference cleanup under catalog churn
status: Done
assignee: []
created_date: '2026-08-21'
updated_date: '2026-12-23 00:24'
labels:
  - 'user-impact:none'
  - 'area:gc'
  - 'touches:protocol'
  - 'confidence:plausible'
  - 'needs:decision'
  - 'origin:review'
  - 'origin:2031-triage'
  - groomed-20261121
  - 'groom-20261121:done'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:small'
  - 'difficulty:low'
  - 'risk:low'
  - 'estimate:1d'
milestone: m-1
dependencies:
  - CAS-29.7
  - CAS-449
references:
  - >-
    docs/superpowers/reports/2026-11-11-cas-29.8-ref-cleanup-licence-adjudication.md
documentation:
  - >-
    docs/superpowers/specs/2026-09-25-cas-gc-rounds-in-minutes-design.md#b3-cleanup-licence
  - >-
    docs/superpowers/specs/2026-09-15-cas-gc-dead-namespace-debris-cleanup-design.md
parent_task_id: CAS-29
priority: low
type: design
ordinal: 114000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Verify the per-namespace licence for reference cleanup on the `ca-s3` lane. The licence is implemented.

**Why.** Previously, changing an unrelated table could stop cleanup for every table.

**Goal.** Confirm that unrelated catalog changes no longer stop cleanup. Preserve the lease and namespace safety checks.

**Details.**
- `Gc/CasGc.cpp:4902-4957` checks the namespace row, life and GC lease. The etag is only a counter. The description below is the historical proposal; its fresh-cut and no-direct-relaxation directions were superseded by the adjudication in the notes.
- The whole-catalog etag equality in `authorityHolds` licenses irreversible deletes; its comment calls the strictness deliberate
("the SAME complete catalog observation and GC lease that adopted the fold"). After B2 the cleanup no longer uses the fold-time
listing: its inputs are a catalog cut, the adopted `gc/state` and the life's own checkpoint.
Hypothesis to adjudicate, not to assume: the cleanup takes its own fresh catalog cut at phase start; each chunk is licensed by
row value, life resolution (`throwIfAmbiguous`) and `gc/state` owner + `seq`; a refusal is scoped to its namespace and the pass
continues. It is also the only licence shape that survives multi-node execution.
Rejected: relaxing the etag check directly. Constraints: the round stays one-pass, LIST trust is not reopened (decision-2),
no new object kinds (decision-4). Process: ca-arch with the code, then codex review capped at three rounds, then code.
Proceed only if the measurement subtask shows etag-only refusals dominate.

- Provenance: BACKLOG/gc.md#covered-log-cleanup-aborts-on-catalog-etag (plan step 2 and 'not to do'); formerly {#ref-cleanup-whole-catalog-token-stillness}/2031-triage CAS-079. u01's pointer bullet merges here. Verified 2026-09-26 against 59494ebf366 and 0dbbd797792.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [x] #1 A written adjudication answers whether the fold seal or this life's coverage depends on the rest of the cut, reviewed to no MAJOR
- [x] #2 A CREATE of an unrelated table between fold and cleanup no longer refuses the pass
- [x] #3 A changed row or life of the cleaned namespace refuses that namespace only; a moved `gc/state` owner or seq refuses everything
- [x] #4 On the ca-s3 lane, refusals whose row and life were unchanged are zero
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
First recorded: 2026-08-21 (e811b3d68f4, by 'CAS-079')

2031-triage CAS-079: label added; the audit ranks CAS-079 #3 in 'Where to start'.

2026-11-11 adjudication done (AC #1): docs/superpowers/reports/2026-11-11-cas-29.8-ref-cleanup-licence-adjudication.md, code read at 3fa3a01203b (antalya-26.8-pr-2159). ca-arch verdict, then codex gpt-6-astra review: round 1 not sound (0 CRITICAL, 4 MAJOR overclaims: reader safety under a stale `_ckpt`, durable-only eligibility, reader inventory, a non-discriminating alias test), round 2 sound with tightenings (0 CRITICAL, 0 MAJOR, 3 MINOR, applied). Neither round found a data-loss interleaving against the relaxation. Verdict: drop condition 1 (whole-catalog etag) from `authorityHolds`; keep row equality, `life_index.resolve` + `throwIfAmbiguous`, and `gc/state` lease owner + seq. A row or life mismatch skips that namespace and the pass continues; lease moved, `gc/state` absent, catalog read failure or an ambiguous index stop the pass. Keep the fold's cut as the reference observation: resolving the life from a fresh cut is unsafe before B2 because `folded.ref_tables` is keyed by name and ids restart per life. So this change does NOT depend on CAS-29.6; the description's 'fresh catalog cut at phase start' is permitted only as a comparison target. The description's 'Rejected: relaxing the etag check directly' is superseded by this adjudication: the etag term adds no protection beyond conditions 2-4 because no reader of a life's `_log`/`_snap` takes another namespace's row as input. Tests: retarget `CatalogTokenMoveBeforeFirstChunkRefusesEveryRefObjectDelete` and `CatalogTokenMoveBetweenChunksAllowsFirstAndRefusesSecondDelete`; 8 new tests listed in the report (the aliasing test must inject during a cleanup chunk, not from the post-hot-scan hook, or the fold's orphan sweep throws first). Not claimed: safety of a reader holding an older `_ckpt`. That race is independent of the catalog and exists today; it becomes routine once cleanup runs. Its one wrong outcome is the fsck tail walk (CAS-448). Measurement gate ('proceed only if etag-only refusals dominate'): CAS-447 shows 0 deletes in 3 h on PR 2794 shard 2/2 and 46/46 stopped passes locally; CAS-29.7 counters land with the code change. No code written yet.

2026-11-11 spec: docs/superpowers/specs/2026-11-11-cas-ref-cleanup-per-life-licence-design.md (draft, not approved by the owner). Model: docs/superpowers/models/CaRefCleanupLicenceCore.tla, results in CaRefCleanupLicenceCore_RESULTS.md (12 configurations, all expectations met, TLC -workers 1). No existing model changes. Owner decisions 2026-11-11: implementation starts after PR 2805 merges into antalya-26.8 and is not part of it; no backport to antalya-26.6; the TLA+ model is added. Spec review (codex, 3 rounds): round 3 ended with 1 MAJOR, the incarnation-freshness premise is not guaranteed across admission retries of createNamespace. Folded into the spec as a stated gap and tracked as CAS-449, which is delivery step 0 and a prerequisite of the licence change. The corrected text has not had a fresh review round.

2026-11-11 spec review round 4 (codex gpt-6-astra, high, read-only; log tmp/cas298/spec_review_r4.log): VERDICT NO MAJOR, no findings. Trajectory by round: 3 MAJOR + 1 MINOR, 0, 1 MAJOR + 1 MINOR, 0. Round 4 confirms: the CAS-449 interleaving is reachable and nothing excludes it; minting the incarnation inside the inserting mutation removes the production reuse path; a row seen `Live` in a fold cut is erased only by the pre-fold drain of a later GC invocation, after that invocation's `++lease.seq`, so an equal-by-value returning row cannot pass the lease term; exposure under incarnation reuse is at most the one already licensed chunk for the old and the new licence alike; mixed-version rollout order of the spec stands. Unverified by the reviewer: a runtime reproduction of CAS-449.
Scratch TLC experiment (not committed, tmp/cas298/erase_epoch): `Erase` gated on a later round (`phase = idle` or `leaseMoved`) plus invariant 'the named life is intact unless some delete ran after the lease moved'. With incarnation reuse on: gated erase is green for the new licence (271605 states), the old licence (138946) and the lease term alone (291547); ungated erase violates it for the new and the old licence; dropping the lease term violates `DeposedLeaderDeletesAtMostOneChunk`. Reading: the committed model's `Erase` is more permissive than the code, and the reuse counterexample of `sab_reuseincarnation` needs an erase inside the cleaner's own round, which the code does not do. Open proposal for the owner, not applied to the spec: state the erase-epoch happens-before in section 5.4, gate `Erase` in the model, and reclassify CAS-449 from prerequisite to independent defect.

2026-11-11 owner decision: the dependency on CAS-29.6 is removed. The spec (docs/superpowers/specs/2026-11-11-cas-ref-cleanup-per-life-licence-design.md, Non-goals) states the licence change does not depend on cleanup listing its own range. Delivery: one pull request on top of PR 2805 with one commit series per story: CAS-368 + CAS-449, CAS-366, CAS-448, CAS-29.8 + CAS-29.7.

2026-11-17: Merged 2026-11-17 as 0aa837e942e into antalya-26.8 (https://github.com/Altinity/ClickHouse/pull/2831). Partly delivered; the task stays open. Delivered in PR 2831 by `20e4b2fd7f3`: the licence depends on the namespace's own row and life and on the GC lease; a moved row or life skips that namespace only. Open: read `CASRefCleanup*` stop counters from a `cas s3` lane run.

2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): partly done. Evidence: Implemented by `20e4b2fd7f39` (ancestor): `CasGc.cpp:5815-5860` `licenceForChunk` compares only this namespace's row and life plus `gc/state` owner and seq. AC1 already ticked (adjudication report). AC2, AC3 covered by `gtest_cas_ref_gc.cpp` `CASRefGcCleanupAuthority`: `UnrelatedNamespaceCreatedBetweenCutAndCleanupStillDeletesCoveredKeys` (1089), `OwnRowMoveRefusesOnlyThatNamespace`, `GcFenceMoveRefusesEveryNamespace`. Left: AC4 only: zero refusals with unchanged row and life on the `ca-s3` lane, read from `namespaces_skipped`. No such measurement recorded. Priority high -> low: what is left is a measurement, a stand run, a test or diagnostics.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: done (medium). Evidence: 20e4b2fd7f3 (per-namespace licence) is an ancestor of the branch; CasGc.cpp:4261 now computes catalog_etag_differs as a comparison, not a whole-pass refusal; AC #1 ticked. Changes: none. Would settle it: AC #4 (zero unchanged-row refusals on the ca-s3 lane) has no recorded run; task note says CASRefCleanup* counters still to be read from a cas s3 lane run; AC #2/#3 tests not individually verified.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: done -> rewrite (high), CHANGED: the reviewed implementation and deterministic coverage shipped, and the specified ASan cas-s3 acceptance still lacks the phase evidence.
Size: M -> S (label updated). Estimate: 4–7 h.
Assessment: size M -> S, estimate 4–7 h (bucket 1d), complexity low, risk high -> low, certainty high.
Recommendation: rewrite the task: Record the implementation as delivered and put the outstanding lane verification with CAS-29.7 and CAS-447.
Finding: Per-life licensing shipped. Release ARM cas-s3 showed progress. The specified ASan phase readout is still unverified.
Remaining work: Preserve current code and tests. Use an archived or next eligible ASan `cas s3 storage` shard 2/2 at a pinned revision. From `ref_object_cleanup` phase rows, `metric_log` and warning logs, establish positive `objects_deleted` and `chunks_under_catalog_change`, explain any unverified-authority or lease stop, check for recovery `CORRUPTED_DATA` and record largest live-life end counts with CAS-447.
Links: Child of CAS-29. CAS-29.7's counters and CAS-449/CAS-368's incarnation fix shipped in PR 2831 with CAS-448's fsck companion. CAS-29.6 is independent. One lane readout can serve CAS-29.7 and CAS-447.
Owner questions: 1. Does the documented release ARM cas-s3 progress plus deterministic and local stand evidence satisfy acceptance, or should the exact ASan shard readout remain required?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-29.8
---
<!-- COMMENTS:END -->

## Final Summary

<!-- SECTION:FINAL_SUMMARY:BEGIN -->
2026-12-23, checked at 65159a3eefb0. ASan `cas s3` 2/2, run 50918964485: 298 cleanup phases, 110,615 objects deleted, 0 stopped passes. The 13 namespace skips were all for a changed row or life.
<!-- SECTION:FINAL_SUMMARY:END -->
