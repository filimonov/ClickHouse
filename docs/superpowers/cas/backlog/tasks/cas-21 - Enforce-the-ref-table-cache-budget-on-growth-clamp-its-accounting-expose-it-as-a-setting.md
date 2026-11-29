---
id: CAS-21
title: "Enforce the reference table cache budget as tables grow"
status: To Do
assignee: []
created_date: '2026-08-21'
updated_date: '2026-11-22 00:59'
labels:
  - 'user-impact:high'
  - 'area:ref-ledger'
  - 'touches:settings'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - 'impact:cost'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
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
  - docs/superpowers/cas/2031-triage.md#cas-053
priority: low
type: bug
ordinal: 27000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Reference metadata can exceed its memory budget as active tables grow.

**Example.** A hot table set can stay above the default 256 MiB without a cold recovery.

**Goal.** Enforce and expose the budget, with safe accounting and a usage metric.

**Details.**
- `enforceRefTableCacheBudget` runs only on cold recovery (`R/Pool/CasRefLedger.cpp:1675`), never on in-place growth, so a hot table set can stay above the 256 MiB default indefinitely. `total -= c.weight` (`:1807`) is unclamped and can underflow, evicting every idle table in one pass; `clampedCounterSub` exists (`:4403`) and is unused here. `ref_table_cache_bytes` lives only in `PoolConfig` (`R/Pool/CasPool.h:321`): no `ContentAddressedSettings` entry, no metric.
- No correctness impact: an evicted table re-recovers from snapshot + log (`gtest_cas_ref_writer.cpp` pins this).
- Provenance: BACKLOG/performance.md#ref-table-cache-budget-admission-only (2031-triage CAS-053).
- Verified 2026-09-26 against aefe80eba98 and 0dbbd797792.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The budget is re-checked after in-place growth, and a gtest shows the cache returns under budget without a cold recovery
- [ ] #2 Budget accounting cannot underflow (test with a weight larger than the running total)
- [ ] #3 The budget is a disk setting and its current usage is a `CurrentMetrics` value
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
First recorded: 2026-08-21 (bd7d31868cb, by 'ref-table-cache-budget-admission-only')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: Pool/CasRefLedger.cpp:1826 is the only enforceRefTableCacheBudget call; :2001 'total -= c.weight' still unclamped; ref_table_cache_bytes only in Pool/CasPool.h:330, not in ContentAddressedSettings.cpp. Changes: impact:cost. Pointers stale: CasRefLedger.cpp:1675 now :1826, :1807 now :2001, CasPool.h:321 now :330.
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 2.5–3 days + CI.
Assessment: size S -> M, estimate 2.5–3 days (bucket 2-3d), complexity medium, risk low -> medium, certainty high.
Recommendation: schedule: The warm-growth gap is real, but the fix needs to preserve ref-lane ownership and keep full-table scans off ordinary appends.
Finding: Only cold recovery evicts. Warm weight updates, coherent accounting and the disk setting are still open.
Remaining work: Publish a coherent estimated weight per runtime and reconcile membership for the gauge on slot attach, eviction, invalidation, remount and ledger teardown. Reuse the idle-LRU pass after warm growth, outside state and queue locks and allocation-denied install regions. Use a cheap over-budget check to request a coalesced pass, with a bounded retry when pins prevented eviction and the pool becomes quiet.
Links: Independent of CAS-66 if mount-time only. Coordinate the operator-default evidence with CAS-297. The clamp alone could be a stabilization commit, while the full change needs lifecycle tests.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-21
---
<!-- COMMENTS:END -->
