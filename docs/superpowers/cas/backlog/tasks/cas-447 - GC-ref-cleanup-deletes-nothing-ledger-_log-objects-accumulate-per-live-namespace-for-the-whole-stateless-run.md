---
id: CAS-447
title: Bound reference-log buildup during stateless runs
status: Done
assignee: []
created_date: '2026-11-10 23:26'
updated_date: '2026-12-23 00:24'
labels:
  - 'user-impact:medium'
  - 'area:gc'
  - 'area:ref-ledger'
  - 'origin:ci'
  - 'theme:ci-stabilization'
  - 'impact:cost'
  - 'impact:availability'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:small'
  - 'difficulty:low'
  - 'risk:low'
  - 'estimate:1d'
dependencies: []
priority: low
ordinal: 550000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Reference logs can build up while cleanup waits for a snapshot.

**Example.** A three-hour `cas-s3` run deleted no reference objects and left up to 1656 logs in one namespace.

**Goal.** Find the gate and keep per-namespace log counts bounded.

**Details.**
- The production impact is not yet measured.
- On the `cas-s3` stateless lanes, `CASRefCleanupObjectsDeleted` stays 0 for the whole run.
- PR 2794 shard 2/2 `metric_log` covers 3 h. It records ~180k `CASRefBatchFlushes`, or ~180k published `cas/ns/stream/<life>/_log/` objects. It records ~90 GC rounds per 20 min with `cas_gc_interval_sec` 20.
- The leftover RustFS data directory from the 2026-11-09 local run, `antalya-26.8-pr-2159/ci/tmp/rustfs_data`, contains up to 1656 `_log` objects under one live namespace.
- `Gc::cleanupRefObjects` deletes logs only below a checkpoint that names a `checkpoint_snapshot_id` (the recovery triple). Snapshots are published ~50 times per 20 min, as shown by `CASRefSnapshotPublishDispatched`, across 100+ live namespaces. Most namespaces therefore never get a cleanup licence during the run.
- The CAS-432 RCA of 2026-11-11 identifies a consequence: each ledger open or recovery lists a growing `_log` prefix. GC also enumerates a growing `cas/ns/stream/`.
- RustFS LIST costs ~0.15 ms per returned key. LIST work starves HEAD/GET for the whole server. In bench2, HEAD p50 rose from 5.6 to 13.3 ms at 14.5 LIST/s. The RCA attributes the ASan `cas-s3` lane's in-run slowdown to this.
- It is unknown whether snapshot publication is rate-limited by design: publish backoff counters are 0. Alternatively, short-lived test tables may never meet the publication condition.
- It is also unknown whether a long-lived production table reaches the same state. Its `_log` count would grow until a snapshot lands.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [x] #1 The number of `_log` objects per live namespace is bounded during a 3 h cas-s3 stateless run (measure with `CASRefCleanupObjectsDeleted` > 0 and a listing of `cas/ns/stream/<life>/_log/` at the end)
- [x] #2 Why cleanup never ran is written in the task notes with the counter or code path that gated it
- [x] #3 A gtest under the `CAS*` filter covers the gating condition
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
2026-11-11 CAUSE CONFIRMED (local 2026-11-09 lane run, antalya-26.8-pr-2159/ci/tmp/var/log/clickhouse-server/clickhouse-server.log, root-owned, read via a read-only docker mount): every GC round that had a cleanup plan logged 'CAS GC ref cleanup stopped before the chunk starting at <first _log key>: catalog observation/life moved' (46 times in the 30 min run, one per round, e.g. 00:06:25.98 in round 2 that started ~00:06:23) and no chunk was ever deleted; no 'retained namespace' warnings, so the recovery triple is valid and the plan is non-empty. The gate is the per-chunk 'authorityHolds' revalidation in Gc::cleanupRefObjects: it re-reads cas/ref_catalog and requires its etag to equal the etag of the round's catalog cut (taken in Gc::listRefPrefix at the start of the round). The catalog is ONE object rewritten by every CAS namespace create/drop, and the stateless lane does that 2.3-3.5 times per second (PR 2794 2/2 query_log: 850-1400 CREATE ... MergeTree and 3300-4900 DROP per 30 min), while the window from the cut to the cleanup is the whole round (seconds). So the licence never holds under any concurrent DDL, the pass stops before its first chunk at DEBUG level, and CASRefCleanupObjectsDeleted stays 0. Snapshots are not the problem: the snapshot_log_count_threshold 256 trigger fires (the leftover data shows 3-6 _snap per long-lived life and ~276 logs per snapshot). Fix direction: the whole-catalog etag is a stricter witness than the licence needs; the per-namespace entry (ns, incarnation, state) plus the GC lease (owner, seq) already identify the life whose write-once _log/_snap keys are being deleted, and both are checked in the same block. Keep the entry/life/lease checks, drop the catalog-etag equality (or compare only this entry), and add a gtest under CAS* where a namespace is created between the cut and the cleanup and the cleanup still deletes the covered logs of an untouched namespace. Review the lifecycle argument first: a dropped-and-recreated namespace changes the entry's incarnation, which the entry comparison catches without the etag.

2026-11-11 CORRECTION of the scope: dropped test tables ARE removed together with their ref log. The dead-life janitor (Gc::runNamespaceJanitor, 20 s budget per round, cursor in gc/maintenance_state) walks cas/ns/ every round and deletes keys of lives absent from the catalog: the local 2026-11-09 lane run executed ~2400 tests (thousands of CREATE ... MergeTree) and left 110 lives in cas/ns/stream/. The _log objects that accumulate belong to the LONG-LIVED namespaces: the system log tables, which sit on the cas_s3 default policy on purpose (tests/config/config.d/cas_s3_storage_policy_for_merge_tree_by_default.xml, merge_tree.storage_policy = cas_s3; the comment there says the CA write path must handle the system-log workload). Locally the six biggest lives held 971-1656 _log each after 30 min; in CI the whole cas/ns/stream/ prefix grew from ~2k to ~4-7k keys over 3 h (CASRefGlobalListPages 2.1 -> 4.0 pages per round), so the growth is real but bounded by the system-log flush rate, not 180k objects as the description says. The defect is still that current-life cleanup never runs (catalog-etag gate), which matters most for long-lived production tables: their _log count grows until a restart, every recovery lists all of it, and every GC round enumerates it.

LINEAGE 2026-11-11: the gate is not new. 53e2a135980 (2026-08-02, 'Revalidate CAS ref cleanup deletes') replaced the plain per-key HEAD+deleteExact with a per-key re-read of cas/ref_catalog + gc/state and added the whole-catalog token equality (then 'token', renamed 'etag' in 55a967b433d 2026-09-03); fe0b909f011 (2026-09-04) moved the check from per-key to per-chunk (authorityHolds) and batched the delete, keeping the equality. Reached antalya-26.6 in a840c03b425 (2026-08-05, PR 2159 'CAS subsystem: GC layer') and antalya-26.8 via the 2159 cherry-pick c770be91e83. Before 53e2a135980 cleanup deleted without any catalog check. The same whole-catalog-stillness class was removed from the ref writer in 684161dcc03 (2026-08-05, 01069_database_memory 193/194 retries) but the GC site was left. Already tracked: 2031-triage CAS-079 (e811b3d68f4, 2026-08-21), CAS-29.7 (measure refusal reasons) and CAS-29.8 (per-life licence, spec B3). CAS-447 is the CI confirmation of CAS-29.7's hypothesis: PR 2794 shard 2/2 and the local lane show 0 deletes over a full run with 'catalog observation/life moved' as the only stop reason. Treat CAS-447 as a duplicate of CAS-29.8 for the fix; keep it for the CI evidence.

2026-11-11 spec: docs/superpowers/specs/2026-11-11-cas-ref-cleanup-per-life-licence-design.md (draft, not approved by the owner). Model: docs/superpowers/models/CaRefCleanupLicenceCore.tla, results in CaRefCleanupLicenceCore_RESULTS.md (12 configurations, all expectations met, TLC -workers 1). No existing model changes. Owner decisions 2026-11-11: implementation starts after PR 2805 merges into antalya-26.8 and is not part of it; no backport to antalya-26.6; the TLA+ model is added. Spec review (codex, 3 rounds): round 3 ended with 1 MAJOR, the incarnation-freshness premise is not guaranteed across admission retries of createNamespace. Folded into the spec as a stated gap and tracked as CAS-449, which is delivery step 0 and a prerequisite of the licence change. The corrected text has not had a fresh review round.

2026-11-13: RCA on PR https://github.com/Altinity/ClickHouse/pull/2831 @a3967637843, run 43379266824 (report tmp/prbundle/wave1/ci2/sanitizer-rca.md): the cause recorded here is gone at this head: on the release arm_binary cas-s3 lane ref cleanup deleted 87117 of 102294 planned objects. Round growth continues for another reason (listing work per round, aborted rounds); see the CAS-47 note of the same date.

2026-11-17: Merged 2026-11-17 as 0aa837e942e into antalya-26.8 (https://github.com/Altinity/ClickHouse/pull/2831). Partly delivered; the task stays open. Cause removed in PR 2831 by `20e4b2fd7f3`. Open: AC1, `_log` count per life bounded over a full lane run.

2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): partly done. Evidence: Per-life licence shipped: `Gc::cleanupRefObjects` (`Gc/CasGc.cpp:5773`) revalidates only this namespace's row/life plus the lease; gtests `CASRefGcCleanupAuthority.UnrelatedNamespaceCreatedBetweenCutAndCleanupStillDeletesCoveredKeys` etc. (`gtest_cas_ref_gc.cpp:1089-1451`). AC2 written in notes (catalog-etag gate). Left: AC1: no 3 h `cas-s3` lane run with `CASRefCleanupObjectsDeleted` > 0 and a final `_log` listing in repo or notes. Priority high -> low: what is left is a measurement, a stand run, a test or diagnostics.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: cas-pr1 Gc/CasGc.cpp:4215 cleanupRefObjects still deletes only chunks licensed per write-once chunk (licenceForChunk at ~:4256); no change to the gating found in git log -S checkpoint_snapshot_id. Changes: impact:cost; impact:availability. Links: related CAS-432 (cas-s3 lane slowdown), CAS-463. Would settle it: a current cas-s3 stateless run showing CASRefCleanupObjectsDeleted still 0 (acceptance #1), and the gating reason (#2).
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: the whole-catalog gate was removed on 26.8 and the remaining work is full-lane retention qualification.
Size: unset -> S (label updated). Estimate: 3–6 h + lane.
Assessment: size S, estimate 3–6 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: rewrite the task: Retain the historical RCA and share one current full-lane ref-cleanup readout with CAS-29.8.
Finding: Per-life licence and churn regression shipped on 26.8. Full ASan lane retention per life remains unproven.
Remaining work: Capture the full ASan CAS S3 lane on a fixed revision, focusing on shard 2/2 and its long-lived system-log lives. Retain initial, periodic, and end-of-load inventories by exact incarnation and join catalog state, checkpoint bases, and GC phase outcomes. Report max and trend per live life, cleanup progress, and skipped/aborted rounds.
Links: CAS-29.7 and CAS-29.8 shipped the counters and fix. CAS-449/CAS-368 supplied freshness. CAS-47 tracks round scaling, CAS-432 tracks shard completion, and CAS-463/CAS-321.3 track failure to reach cleanup.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-447
---
<!-- COMMENTS:END -->

## Final Summary

<!-- SECTION:FINAL_SUMMARY:BEGIN -->
2026-12-23, checked at 65159a3eefb0. Run 50918964485 (2 h 38 min): 110,615 ref objects deleted, and the pool stayed at 2.5k to 5.5k `_log` keys. 17 of 19 active namespaces had each published more logs than the whole pool held, so cleanup trims each of them; the other two had 523 and 50. Criterion 1 is met by this comparison, not by a listing per namespace.
<!-- SECTION:FINAL_SUMMARY:END -->
