---
id: CAS-478
title: Check replica namespace isolation after a drop and recreation
status: To Do
assignee: []
created_date: '2026-11-13 03:02'
updated_date: '2026-11-22 00:59'
labels:
  - 'user-impact:none'
  - 'area:ref-ledger'
  - 'origin:review'
  - 'risk:low'
  - 'confidence:speculative'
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
  - 'estimate:half-day'
dependencies: []
priority: medium
type: research
ordinal: 583000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Document the replica ownership proof and decide whether to add a root-isolation regression.

**Why.** A cached reader could be stale if the same namespace life were replaced under its root. Ordinary replicas use separate roots even with equal table UUIDs.

**Goal.** Establish whether supported ownership handover can produce the original scenario. If useful, test equal UUIDs in separate roots.

**Details.**
- The following is the original hypothesis, not an established cross-replica failure. Exact-life stale or absent reads already have unit coverage and documentation, according to the deep study.
- The original hypothesis was that the hot reader path does no catalog read. If a namespace name can be dropped and reborn on another server while this server keeps a resident runtime of the old life (ref_table_cache_bytes = 0 means no eviction), the reader keeps answering from the old life until a remount. Decide by the test_cas_replicated_relink flows whether a table UUID can be reborn on another server; if yes, pin the behaviour with an integration test and document it. Source: whole-branch review of wave 1 of PR https://github.com/Altinity/ClickHouse/pull/2831, tmp/prbundle/wave1/final/umbrella-aggregate.md (V-08).
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: task text only; no sign of the integration test or doc in the task, hot reader path catalog check not re-read. Changes: size unset -> medium (M): investigation plus integration test plus doc; risk set to low; confidence set to speculative; type unset -> research: decide by flows, then pin with a test. Size: M. Would settle it: whether test_cas_replicated_relink flows can reborn a table UUID on another server.
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: ordinary replica DDL stays within separate server roots even with identical UUIDs, and the exact-life stale-read contract is already documented and unit-tested.
Size: M -> S (label updated). Estimate: 2–4 h, more with test.
Assessment: size M -> S, estimate 2–4 h (bucket half-day), complexity low, risk low, certainty high.
Recommendation: rewrite the task: Record the replica ownership proof and narrow any remaining integration coverage to explicit same-UUID root isolation or a supported ownership handover.
Finding: Relink replicas use separate roots even with equal UUIDs. Exact-life stale or absent reads already have coverage.
Remaining work: Remove the cross-replica same-name premise. If a SQL regression is wanted, add an explicit equal UUID on two Atomic replicas to `test_cas_replicated_relink`, prove two root-qualified catalog keys during relink, drop and synchronously recreate one side, and check the surviving side's original life, rows and ref after successful GC. Assert the rebuilt replica's new local life and successful relink separately. This would cover root isolation.
Links: CAS-479 shares warm recovery and remote GC questions, CAS-473 shares runtime capture, and CAS-377 covers source confirmation separately. No blocking dependency. A docs clarification could join an existing stabilization edit.
Owner questions: 1. Should this card close after recording the ownership proof, or should it track a regression for equal-UUID replica isolation or a supported same-root handover?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-478
---
<!-- COMMENTS:END -->
