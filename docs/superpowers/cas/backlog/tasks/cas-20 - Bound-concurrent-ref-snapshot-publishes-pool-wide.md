---
id: CAS-20
title: "Limit concurrent reference snapshots across the pool"
status: To Do
assignee: []
created_date: '2026-08-21'
updated_date: '2026-11-22 00:59'
labels:
  - 'user-impact:medium'
  - 'area:ref-ledger'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:2-3d'
milestone: m-8
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasRefLedger.cpp
  - docs/superpowers/cas/2031-triage.md#cas-051
priority: low
type: enhancement
ordinal: 26000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Many tables can publish reference snapshots at once and compete for resources.

**Example.** An ingest wave pushes N tables over the 256-entry or 1 MiB trigger and starts N encodes.

**Goal.** Limit concurrent snapshot work and allow deferred tables to make progress.

**Details.**
- The single-in-flight gate on background snapshot publishes is per table: `CasRefLedger::admitSnapshotPublishUnderStateLock` (`R/Pool/CasRefLedger.cpp:4140`) checks `pending_snapshot_publishes == 0` on one runtime.
- Each admitted publish spawns a detached `ThreadFromGlobalPool` (`Pool::tryDispatchDetached`, `R/Pool/CasPool.cpp:1038`).
- An ingest wave crossing the trigger (256 log entries / 1 MiB) on N tables starts N concurrent whole-namespace re-encodes at once.
- Fail-soft (retried on the next trigger, per-table backoff), not a correctness item.
- A claimed pending-count leak here does not exist (closed by `829ad698ef6`).
- Provenance: BACKLOG/performance.md#snapshot-publish-fanout-unbounded (2031-triage CAS-051).
- Verified 2026-09-26 against aefe80eba98 and 0dbbd797792.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A pool-wide limiter under the per-table gate caps concurrent snapshot publishes at a configured number
- [ ] #2 A gtest with N tables over threshold observes at most the cap in flight and all tables eventually published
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
First recorded: 2026-08-21 (b2a38f0b611, by 'snapshot-publish-fanout-unbounded')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: Pool/CasRefLedger.cpp:4624 admitSnapshotPublishUnderStateLock still gates per runtime only; no pool-wide limiter or setting found for snapshot publishes. Changes: none. Pointers stale: CasRefLedger.cpp:4140 now :4624.
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 2–3 days.
Assessment: size S -> M, estimate 2–3 days (bucket 2-3d), complexity medium, risk low -> medium, certainty high.
Recommendation: schedule: Limit background encodes per local pool and retain saturated candidates so quiet tables can publish when slots free up.
Finding: Admission is per runtime. Capacity deferral needs a fair wakeup or quiet tables can remain over threshold.
Remaining work: Add a positive per-disk limit through `ContentAddressedSettings`, `ContentAddressedMetadataStorage`, `PoolConfig::refLedgerConfig` and `RefLedgerConfig`. Use the existing `gc_io_concurrency` validation/wiring shape. Keep a small scheduler in the ledger for snapshot work only. Reserve a slot before launching expensive work and keep it through encode, checkpoint and settlement.
Links: Coordinate lifecycle cuts and tests with CAS-179. CAS-52 may reuse the background kick for writer cleanup only with its own exact-life and no-mint constraints. CAS-263 shares the overall ref-state memory concern. No prerequisite to designing the cap.
Owner questions: 1. Set the rollout default to 2 for a conservative local cap, or 4 for faster catch-up after large ingest waves? 2. Confirm the limit is per mounted pool instance, or require one shared local budget across disks attached to the same physical pool?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-20
---
<!-- COMMENTS:END -->
