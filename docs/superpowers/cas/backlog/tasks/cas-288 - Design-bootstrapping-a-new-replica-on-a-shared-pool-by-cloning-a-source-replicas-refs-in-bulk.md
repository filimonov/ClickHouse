---
id: CAS-288
title: Measure and design faster bootstrap for a CAS replica
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-11-22 01:01'
labels:
  - 'user-impact:none'
  - 'area:replication'
  - 'complexity:large'
  - 'risk:high'
  - 'touches:protocol'
  - 'touches:upstream-code'
  - 'confidence:speculative'
  - 'needs:decision'
  - 'needs:spec'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-medium'
  - 'difficulty:high'
  - 'estimate:2w'
dependencies: []
references:
  - src/Storages/StorageReplicatedMergeTree.cpp
  - src/Storages/MergeTree/DataPartsExchange.cpp
documentation:
  - docs/en/antalya/cas/architecture/replication.md
priority: low
type: design
ordinal: 360000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Measure replica bootstrap and consider copying refs in bulk.

**Why.** A shared pool already contains the blobs, but today bootstrap works per part.

**Goal.** Measure 10,000 parts and record a design and owner decision.

**Details.**
- A new or lost replica clones through `StorageReplicatedMergeTree::cloneReplica` (`src/Storages/StorageReplicatedMergeTree.cpp:3666`), which queues one fetch per part. On a shared CAS pool each fetch is a relink: an interserver round trip carrying the manifest, then a ref-lane commit and a relink confirm (`src/Storages/MergeTree/DataPartsExchange.cpp:98`, `docs/en/antalya/cas/architecture/replication.md#relink-gates`). The original assessment expected per-part round trips, rather than bytes, to bound bootstrap for a table with many parts; this is not measured. Idea: copy the chosen source replica's refs in one bulk operation, since the blobs are already in the pool. No measurement or design exists; the roadmap marks it "maybe".
- Provenance: umbrella-roadmap.md section 2 bullet 'Faster replica bootstrap' (maybe); filed 2026-09-26 (user decision) as a task rather than a draft. Verified 2026-09-26 against c16a2589f56 (cas-gc-rebuild) and 8d62c314ec1 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The bootstrap time of a replica with 10,000 parts on a shared pool is measured with today's per-part relink
- [ ] #2 A design names the bulk mechanism, the trust and commit-before-release rules it keeps from the relink gates, and how it interacts with the replication queue
- [ ] #3 The owner decides whether to build it, and the decision is recorded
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
First recorded: 2026-09-26 (filed during the Backlog.md migration; no earlier trace in docs/superpowers history)

Identifier trace: the earliest docs mention of `StorageReplicatedMergeTree` is 2026-06-02 (019f825a59a); the finding itself has no record before this migration, so the creation date stays 2026-09-26.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: task text only; the roadmap marks it maybe and the task records no measurement or design. Changes: none. Links: upstream: cloneReplica. Would settle it: AC1 bootstrap measurement with 10,000 parts. Owner question: Build bulk ref cloning for replica bootstrap, or drop it after the 10,000-part measurement?
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> valid (medium), unchanged.
Size: L (unchanged). Estimate: 5–7 d for measurement and design.
Assessment: size L, estimate 5–7 d (bucket 2w), complexity high, risk high, certainty medium.
Recommendation: schedule: Measure the 10,000-part path before choosing whether to build a bulk protocol.
Finding: Keeper already batches queue creation. Each fetch reselects a peer and relinks per part. The 10,000-part cost split is open.
Remaining work: Time a controlled 10,000-active-part same-pool add and lost-replica repair with merges held for the baseline. Record queue creation, active-set/checksum convergence, normal worker parallelism, offer/confirm counts, retry and slot-refusal counts, per-mount wire requests, ref-lane and part-load time. Include a churn run and count actual relinks and any byte transfers.
Links: No declared blocker. CAS-365 supplies the mount-slot proof, CAS-123 overlaps receiver accounting, and CAS-504 covers the cut-skew hazard for no-bytes copies. CAS-103 is steady-state merge behavior and can share measurements.
Owner questions: 1. What 10,000-part recovery objective warrants implementation after measurement: a target wall time, a minimum speedup, or no bulk path for this release?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-288
---
<!-- COMMENTS:END -->
