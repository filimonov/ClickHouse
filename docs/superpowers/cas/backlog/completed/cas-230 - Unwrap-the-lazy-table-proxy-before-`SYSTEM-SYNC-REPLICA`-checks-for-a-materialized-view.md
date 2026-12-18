---
id: CAS-230
title: "Correct the lazy materialized-view sync report"
status: Done
assignee: []
created_date: '2026-08-22'
updated_date: '2026-11-22 00:59'
labels:
  - 'user-impact:none'
  - 'area:upstream'
  - 'area:replication'
  - 'complexity:trivial'
  - 'risk:low'
  - 'touches:upstream-code'
  - 'confidence:solid'
  - 'origin:review'
  - 'upstream:unverified'
  - groomed-20261121
  - 'groom-20261121:unclear'
  - 'groom-20261121:certainty-low'
  - deep-grooming-20261122
  - 'deep-20261122:obsolete'
  - 'deep-20261122:close-obsolete'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:1h'
milestone: m-5
dependencies:
  - DRAFT-18
references:
  - src/Interpreters/InterpreterSystemQuery.cpp
priority: low
type: upstream
ordinal: 288000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** This report claimed a lazy materialized view could be mistaken for a non-replicated table.

**Example.** It predicted `SYSTEM SYNC REPLICA` would skip a view and fail to sync its target.

**Goal.** Document why this reported path cannot occur.

**Details.**
- The original premise is false in the current fork: `DatabaseOrdinary::shouldLazyLoad` excludes materialized views at `src/Databases/DatabaseOrdinary.cpp:457`.
  The target is loaded by `castStorage` at `src/Interpreters/InterpreterSystemQuery.cpp:2325`.
  The earlier proposed fix is unnecessary.

- Historical report: `trySyncReplica` casts to `StorageMaterializedView` without `unwrapTableProxy` (`src/Interpreters/InterpreterSystemQuery.cpp:2160`) and unwraps only for the replicated cast (`:2166`), on both branches.
  With `lazy_load_tables` an unmaterialized MV stays a `StorageTableProxy`, so the MV branch is skipped and the verb misreports the MV as not replicated instead of syncing its target.
  Not CAS code; the `lazy_load_tables` class.

- Historical report: Provenance: BACKLOG/testing-and-ci.md#sync-replica-lazy-mv-proxy (opus-review triage T11); verified 2026-09-26 against 8b87aa15d21 and 8d62c314ec1. Siblings: u09-oper-c lazy-proxy-* tasks.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Verify `SYSTEM SYNC REPLICA` loads a lazy replicated target of an eagerly loaded materialized view
- [ ] #2 If coverage is desired, test a lazy database with a materialized view over a replicated table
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
2026-11-30 review: closed, `DatabaseOrdinary::shouldLazyLoad` excludes materialized views (`src/Databases/DatabaseOrdinary.cpp:457-459`); `trySyncReplica` loads the target (`src/Interpreters/InterpreterSystemQuery.cpp:2325`).

First recorded: 2026-08-22 (512e55b5bc7, by 'sync-replica-lazy-mv-proxy')

2026-10-22, on `feature/cas-disk-transactions` @ 7a16106160c (19 commits on PR Altinity/ClickHouse#2579 head e612f2f6c94, antalya-26.8): 26.8 replaced `unwrapTableProxy` by `castStorage<T>(table, DeferredTable::Load)` (the fork's SYSTEM-command uses were reverted to it). `trySyncReplica` (`InterpreterSystemQuery.cpp:2317`) still does a raw `dynamic_cast<StorageMaterializedView *>` before the `castStorage<StorageReplicatedMergeTree>` call, so the defect stands; the fix is `castStorage<StorageMaterializedView>(table, DeferredTable::Load)`.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:24
---
Grooming 2026-11-21. Verdict: unclear (low). Evidence: InterpreterSystemQuery.cpp on cas-blob-intents (:2319, :3080) has dynamic_cast<StorageMaterializedView*> but no `unwrapTableProxy` call anywhere in the file, and upstream master's file has none either; the task says an unwrap exists for the replicated cast at :2166. No upstream PR found. Changes: none. Would settle it: whether unwrapTableProxy / StorageTableProxy exists in this branch's tree at all (task may describe the 26.6 lazy_load_tables code only). Upstream: unverified.
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: unclear -> obsolete (high), CHANGED: persisted materialized views have always been excluded from this lazy loader.
Size: XS (unchanged). Estimate: 20–30 min.
Assessment: size XS, estimate 20–30 min (bucket 1h), complexity low, risk low, certainty high.
Recommendation: close as obsolete: The named view is loaded eagerly and the interpreter already handles a lazy replicated target. (no obsolete status exists in this backlog: status unchanged, label only)
Finding: The lazy loader excludes materialized views on all checked refs. SYNC already resolves the lazy replicated target.
Remaining work: Close the report with the loader evidence. If the owner wants an independent coverage task, add a new stateless SQL case in the style of `05233`. Create an explicit-target MV and a replicated target in an Atomic database with `lazy_load_tables`, detach and reattach, assert the MV engine and target `TableProxy` before the command, and use the MV name in `SYSTEM SYNC REPLICA`.
Links: DRAFT-18 covers the broader lazy-table policy. Its decision is unnecessary for closing this premise. The generic proxy-cast backport is `5d0b2861eac`. No stabilization code commit is needed.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-230
---
<!-- COMMENTS:END -->
