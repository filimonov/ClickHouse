---
id: CAS-128
title: "Decide which CAS pacing settings operators need"
status: To Do
assignee: []
created_date: '2026-08-21'
updated_date: '2026-11-27 00:29'
labels:
  - 'user-impact:low'
  - 'area:mounts'
  - 'touches:settings'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:1w'
milestone: m-7
dependencies:
  - CAS-66
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/ContentAddressedSettings.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/ContentAddressedMetadataStorage.cpp
priority: low
type: enhancement
ordinal: 166000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Some CAS background pacing values cannot be configured for a workload.

**Example.** The snapshot count threshold is fixed at 256 and affects ref-log listing.

**Goal.** Expose justified controls with safe bounds and documented defaults.

**Details.**
- The 2026-09-26 review counted 31 keys in `ContentAddressedSettings`; these remain struct defaults reachable only from gtests: the two backoffs formerly paired with `recovery_retry_budget_ms` (removed; recovery now uses 8 walks with per-request windows) (`CA/Backend/CasRequestBudget.h`), `snapshot_log_count_threshold`/`snapshot_log_bytes_threshold` and the publish/precommit-sweep backoffs (`CA/Pool/CasPool.h:290-309`, a per-workload PUT-versus-cold-GET dial), `gc_fold_threshold`/`gc_fold_max_defer_rounds` (`:160-163`), `rebuild_edge_budget` (`:170`). Excluded on purpose: `gc_stuck_removal_rounds` (test seam) and `gc_frontier_probe_budget` (a cap converts into a GC stop).
- The old `operation_deadline_ms`/`max_attempts` knobs no longer exist.
- Not a gate: soaks ran on these defaults.
- Provenance: BACKLOG/operability-and-introspection.md#pool-pacing-knobs-no-config-surface (2031-triage CAS-105); verified 2026-09-26 against dd0ed2f263a and 0dbbd797792. `ref_table_cache_bytes` is u05-perf-b's.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Each listed knob is a `DECLARE`d disk setting wired through `openPoolView` into `Cas::PoolConfig`
- [ ] #2 `validate` checks the mount-lease inequality against configured values, and `Pool::open` still refuses an inconsistent budget
- [ ] #3 `configuration.md` documents each new setting and its default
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
First recorded: 2026-08-21 (2583e3427aa, by 'pool-pacing-knobs-no-config-surface')

2026-10-08: 9b is ready locally (branch `fix/antalya-26.6/cas-operator-budget-contract`): one `CasLeaseThresholds` value drives admission, the mount line and `system.cas_mounts`; synonym `cas_mount_lease_ms`; derivation printed at mount. Opens after https://github.com/Altinity/ClickHouse/pull/2517 merges.

2026-11-12 defaults review: `snapshot_log_count_threshold` (256) now has a measured pool-wide effect: it sets the number of ref-log keys every GC round lists per table (see the CAS-29.1 note of today). Expose it; do not change the value before CAS-29.1. Report v2: docs/superpowers/reports/2026-11-11-cas-defaults-review.md on branch cas-297-defaults-review (f9ec0861aff); run data master/tmp/cas297/runs; binary PR 2805 @41d4a78eeb9.

2026-11-27: PR https://github.com/Altinity/ClickHouse/pull/2970 removes `recovery_retry_budget_ms`: ref-table recovery is capped at `kCasMaxRecoveryWalks` (8) walks (`Backend/CasRetry.h`, `CasRefLedger::ensureRefTableRecovered`). `recovery_retry_initial_backoff_ms` and `recovery_retry_max_backoff_ms` stay in `Backend/CasRequestBudget.h` and pace those walks. Drop the budget from the list of knobs. The deep-study finding "the request window already sets recovery time" no longer holds: recovery time is 8 walks, each request with its own window.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: grep in ContentAddressedSettings.cpp finds none of snapshot_log_count_threshold, recovery_retry_budget_ms, gc_fold_threshold, rebuild_edge_budget. Changes: none. Pointers stale: CasPool.h:290-309/:160-170 line numbers not rechecked.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: recovery time is already indirectly configurable and the lease check belongs at the backend-aware open boundary.
Size: S -> M (label updated). Estimate: 16–25 h full scope.
Assessment: size S -> M, estimate 16–25 h (bucket 1w), complexity medium, risk low -> medium, certainty high.
Recommendation: rewrite the task: Expose the snapshot thresholds first and record which remaining expert controls merit a supported disk setting.
Finding: The request window already sets recovery time. Snapshot thresholds remain internal and the delay knobs need safe bounds.
Remaining work: Add prefixed snapshot threshold settings and pass them through the metadata storage constructor and `openPoolView` to `PoolConfig`. Keep shipped values and describe the strict count/byte OR trigger, snapshot PUT versus cold replay trade-off, and startup application. Add any approved remaining controls in those same paths, with documented zero and range semantics, positive ordered delay pairs and overflow-safe cooldown arithmetic.
Links: CAS-66 is the declared dependency and owns dynamic settings. A restart-only threshold patch can use the current startup contract.
Owner questions: 1. Which controls should be public beyond the two snapshot thresholds: none, the GC batching and rebuild controls, or those plus the three retry-delay pairs? Prefer approving each family against an operator use case. 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-128
---
<!-- COMMENTS:END -->
