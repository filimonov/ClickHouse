---
id: CAS-29.9.1
title: Finish the remaining janitor batch-delete follow-ups
status: In Progress
assignee: []
created_date: '2026-10-05 15:50'
updated_date: '2026-11-22 00:58'
labels:
  - 'user-impact:low'
  - 'area:gc'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:rewrite'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:1d'
milestone: m-1
dependencies:
  - CAS-29.9
references:
  - 'https://github.com/Altinity/ClickHouse/pull/2483'
  - 'https://github.com/Altinity/ClickHouse/pull/2468'
  - CA/Gc/CasGc.cpp
  - CA/Gc/CasNamespaceJanitor.cpp
  - tests/integration/test_cas_janitor_drain/test.py
  - 'https://github.com/Altinity/ClickHouse/pull/2484'
  - 'https://github.com/Altinity/ClickHouse/pull/2483#issuecomment-6061665123'
parent_task_id: CAS-29.9
priority: medium
type: enhancement
ordinal: 438000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Finish the measurements, review follow-ups and documentation for janitor batch deletion. The storage limit and chunking are implemented.

**Why.** A lagging object listing can keep the janitor busy, and the remaining evidence is incomplete.

**Goal.** Record the results and resolve each remaining review item.

**Details.**
- `Gc/CasGc.cpp:533-535` now chunks by `bulkDeleteChunkKeys`; the drain integration test checks a limit of 100. The following preserves the original work list.
- What is left after draft PR #2483 (the smaller replacement of PR #2468) for the namespace janitor batch deletes.

- 1. Storage batch limit. Branch `fix/antalya-26.6/cas-batch-delete-key-limit`, local commit 7946c7cb53f, not pushed (23 files, +440/−11): `IObjectStorage::batchDeleteKeyLimit`, `Backend::bulkDeleteKeyLimit` through every decorator, `Gc::bulkDeleteChunkKeys` in phases 15 and 17 with one `authorityHolds` read per cohort, and the store's error name in `S3Exception` on the delete paths (`isRefreshableCredentialError` recognises SDK-unmodelled errors only by name). Local gates: debug `CAS*` 2565, ASan `CAS*` 2569, `S3BulkDeleteFallback*` 6.

- 2. Janitor on the storage limit. `Gc::removeWriteOnceOnIoPool` splits a page evenly across the pool: 1000 keys go as 16 requests of 63 on S3, and on a store without a batch delete every job first spends one refused batch call. Once both PRs are in `antalya-26.6`, cut the chunks by `bulkDeleteChunkKeys` instead and add the integration scenario with `objects_chunk_size_to_delete = 100`. This needs both changes in the base, so it is a third PR, not a stacked one.

- 3. A/B of PR #2483 on the local RustFS stand, scenarios of `docs/superpowers/reports/2026-10-01-cas-29-9-janitor-ab/README.md`, read from the `delete_requests` and `janitor_pages` phase metrics.

- 4. Leftovers from the review of PR #2483, all low: a pass over a `LIST` that lags behind deletes can run to the 20 s budget because absent keys of a successful batch count as deleted; `io_pool_refuse_at_for_test` is one seam shared by `redeleteBlobs` and the janitor; `tests/integration/test_cas_janitor_drain` was never run against the base binary; `NamespaceJanitor::runOnePage` still classifies, deletes and publishes in one function (a reviewer of PR #2468 asked for less coupling).

- Update 2026-11-21: Items 1 and 2 look delivered (storage limit merged in PR 2484; janitor cuts chunks by bulkDeleteChunkKeys, CasGc.h:627; drain test uses objects_chunk_size_to_delete). Remaining scope to confirm: stand A/B record (AC #4), the item-4 leftovers (AC #6), closing PR 2468 (AC #5), phase 16 doc sentence (AC #7).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The storage-limit branch is a PR against antalya-26.6 with green CI, and its S3 error-name test was shown to fail without the change
- [ ] #2 After both PRs merge, a janitor page of 1000 dead keys on S3 with the default limit is one DeleteObjects request, and a store without a batch delete sends no refused batch call
- [ ] #3 tests/integration/test_cas_janitor_drain has a disk with objects_chunk_size_to_delete = 100 and asserts the request count from delete_requests
- [ ] #4 The stand A/B of PR 2483 is recorded: rounds to drain, delete_requests and wall time for 20k keys, 7k keys at 20 ms RTT, 100k keys, and 20k keys without a batch delete
- [ ] #5 PR 2468 is closed with a link to PR 2483 once PR 2483 is accepted
- [ ] #6 Each leftover of item 4 is fixed or closed with a written reason
- [ ] #7 The phase 16 doc states why a delete issued after gc/state is lost but before the page ends is harmless: the page's catalog cut already proved the life dead and a dead life is never reborn under its incarnation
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
2026-10-05: item 1 is draft PR #2484 (branch `fix/antalya-26.6/cas-batch-delete-key-limit`, head 7946c7cb53f). Still open for AC #1: green CI and the failing-first run of the `CASS3BatchDelete` error-name test.

2026-10-08: the distributed-systems audit of PR #2483 found no defect and listed three operational caveats. 1.1 (a lagging `LIST` keeps the pass busy because absent keys of a successful batch count as deleted) is item 4 here; its proposed fix, count only keys this request removed, is not implementable on S3: `DeleteObjects` reports `Deleted` for absent keys too. 2.1 (a leaked key waits for the cursor to lap) is the leak-only design the janitor had before this PR; remembering leaked keys for the next round would need new durable state (format frozen) or leader-local state, rejected for now. 3.1 (phase row `ProfileEvents` miss pool deletes) is CAS-135. Kept from the audit: its wording of the safe window after lost authority, added as an AC above.

2026-11-07 audit: item 1 (batch-delete limit) merged in https://github.com/Altinity/ClickHouse/pull/2484 as 5b7c9f503df (antalya-26.6, 2026-10-07).
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: rewrite (medium). Evidence: Item 1 merged (5b7c9f503df per task note). Item 2 appears present in the branch: Gc/CasGc.h:627 janitor RemoveWriteOnce uses one job per bulkDeleteChunkKeys keys; tests/integration/test_cas_janitor_drain/test.py mentions objects_chunk_size_to_delete. Changes: description: Update paragraph appended. Links: status In Progress; last update 2026-11-06, within 30 days. Would settle it: items 3 (stand A/B record), 4 (leftovers), AC #5 (PR 2468 closed) and AC #7 (phase 16 doc) not checked.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: rewrite -> rewrite (high), unchanged.
Size: S (unchanged). Estimate: 3–6 h closure.
Assessment: size S, estimate 3–6 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: rewrite the task: Record delivered batching, keep the phase 16 safety clarification, and decide whether the missing matched performance cells are still required.
Finding: Batch caps shipped on both lines. Archived A/B is partial and phase 16 blurs the cached lease and admission checks.
Remaining work: In phase 16, specify fresh GC tenure once per page, per-request admission against that sample and the operation fence, and safety of already authorised old-life deletes after tenure moves. Name the post-LIST catalog cut and the non-reuse of the physical life. Document bounded work/accounting under stale LIST and close that review item as a provider limitation.
Links: Parent CAS-29.9 and both PRs delivered the code; no stacked PR needed. CAS-135 owns worker telemetry, CAS-337 owns serial drain cost, CAS-38 owns first-page LIST reset semantics, and CAS-458/CAS-321.4 overlap authority and scheduling.
Owner questions: 1. Accept the historical A/B with the after-only and capped cells marked, or require a complete new matrix with current phase and wire counters? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-29.9.1
---
<!-- COMMENTS:END -->
