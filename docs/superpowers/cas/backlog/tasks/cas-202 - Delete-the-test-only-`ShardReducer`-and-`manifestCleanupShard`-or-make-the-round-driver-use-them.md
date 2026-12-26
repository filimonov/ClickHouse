---
id: CAS-202
title: Decide the fate of test-only manifest cleanup routing
status: Done
assignee: []
created_date: '2026-08-21'
updated_date: '2026-12-26 13:28'
labels:
  - 'user-impact:none'
  - 'area:gc'
  - 'area:testing'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:solid'
  - 'needs:decision'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:rewrite'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:half-day'
  - '26.6:out-by-freeze'
milestone: m-4
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Gc/CasGcShardPlan.h
  - src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Gc/CasGc.cpp
priority: low
type: chore
ordinal: 259000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** A test-only routing function is not used by the running cleanup code.

**Why.** `manifestCleanupShard` is exercised by tests but has no production caller.

**Goal.** Remove the unused route or use it in production, and record the decision.

**Details.**
- Current review: Gc/CasGcShardPlan.h:58 and Gc/CasGcShardPlan.cpp:7 retain manifestCleanupShard; ShardReducer has been removed.
- Correction: `ShardReducer` was removed in `75fb01405ab`. The decision about `manifestCleanupShard` remains.
- Historical account and provenance (the earlier line numbers and claims reflect the recorded review):
  - `ShardReducer` and `manifestCleanupShard` (`CA/Gc/CasGcShardPlan.h:58`, `:62`) have no production caller on either branch.
  - The live sharded fold buckets by `blobShard` and calls `foldDeltasIntoGeneration` directly (`CA/Gc/CasGc.cpp:3328`, `:3372`, `:4319`); `CasGc.cpp:3343` names `ShardReducer` only in a comment.
  - Tests of the dead API prove nothing about the running fold.
  - `manifestCleanupShard` is the only routing function for the part-manifest cleanup axis, so deleting it must be a stated decision.
  - Provenance: BACKLOG/testing-and-ci.md#shard-reduce-api-production-dead; verified 2026-09-26 against 8b87aa15d21 and 8d62c314ec1.
  - Update 2026-11-21: ShardReducer is already deleted (75fb01405ab).
  - Remaining scope: decide whether to delete the test-only manifestCleanupShard (Gc/CasGcShardPlan.h:58, .cpp:7) with its tests in gtest_cas_gc_shard_plan.cpp:162+, or wire it into part-manifest cleanup routing; record the decision in the commit message.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Either the API is gone and its tests target `foldDeltasIntoGeneration` and the live bucketing, or the round driver constructs one reducer per shard
- [ ] #2 The decision about the manifest-cleanup routing function is recorded in the commit message
- [ ] #3 `CAS*` gate green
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
- First recorded: 2026-08-21 (2583e3427aa, by 'shard-reduce-api-production-dead')

2026-12-23: code is on the local branch `fix/antalya-26.8/cas-backlog-tails` (d825d19d31e9). The API is gone; the commit message records the decision on the manifest cleanup routing. The `CAS*` unit gate is green on 88cdde0aa2f3, release and ASan. Set Done after the merge.

2026-12-26: the code is in `antalya-26.8` since 2026-12-24: PR 3188 (https://github.com/Altinity/ClickHouse/pull/3188), merge commit `a92b39a03c1f`.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:19
---
Grooming 2026-11-21. Verdict: rewrite (high). Evidence: commit 75fb01405ab 'Remove the CAS GC shard reducer that only tests called' deleted ShardReducer (no match in cas-pr1/src); manifestCleanupShard still defined at Gc/CasGcShardPlan.h:58 and .cpp:7, callers only gtest_cas_gc_shard_plan.cpp and a comment at CasGcShardPlan.h:69. Changes: description: Update paragraph appended. Pointers stale: ShardReducer (CasGcShardPlan.h:58 now holds manifestCleanupShard); CasGc.cpp:3328/3343/3372/4319 line cites not rechecked.
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: rewrite -> rewrite (high), unchanged.
Size: S (unchanged). Estimate: 1–2 h + gates.
Assessment: size S, estimate 1–2 h (bucket half-day), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Delete the unused manifest routing helper and document why the round owns manifest cleanup.
Finding: Intent HEAD removed the reducer. Manifest cleanup is round-owned, and only tests call the leftover routing helper.
Remaining work: Delete `manifestCleanupShard`, its implementation-only translation unit and the two helper-only tests. Update the header comment to describe blob-target reduction and the coordinator's manifest cleanup. Keep `ManifestId` qualification, the blob routing formula and run layout, the round CAS and suppression, and the orphan sweep's exact checks.
Links: No blockers. CAS-337 covers scheduling the real no-batch delete path on the existing I/O pool if parallelism is needed. CAS-36 governs the independent orphan sweep's eligibility. The intent-only cleanup fits one stabilization commit.
Owner questions: 1. Carry this cleanup only on the intent branch, or also port both dead-API removals to the maintained release refs?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-202
---

author: freeze-26.6-20261122
created: 2026-11-22 10:08
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences).
Workaround: No defect that users hit.
Consequences: Unused test-only APIs.
Exposure: Maintainers.
Fix: 1-2 h.
Effect on this task: No port to the release refs; the task continues for the intent branch.
---
<!-- COMMENTS:END -->
