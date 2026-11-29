---
id: CAS-263
title: "Warn operators before a ref table reaches its size limit"
status: To Do
assignee: []
created_date: '2026-08-21'
updated_date: '2026-11-22 00:58'
labels:
  - 'user-impact:low'
  - 'area:ref-ledger'
  - 'area:observability'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - 'impact:operability'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'estimate:2-3d'
milestone: m-7
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasRefProtocol.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasRefLedger.cpp
priority: medium
type: enhancement
ordinal: 328000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A large table can reject writes without warning when its ref table reaches its budget.

**Example.** An `INSERT` can fail with `LIMIT_EXCEEDED` after the table grows near 64 MiB.

**Goal.** Show per-table budget use and warn operators before the limit is reached.

**Details.**
- Every state-growing ref op is previewed by `admits` (`CA/Pool/CasRefProtocol.cpp:718-736`) against the snapshot and removal
- budgets (`CA/Pool/CasRefLedger.cpp:1291`) and refused with `LIMIT_EXCEEDED` (`:3193`). At 75-95 bytes per snapshot row the
- ceiling is 0.6-0.9 M refs per table. A merge grows before it shrinks, so a table at the ceiling cannot merge its way down; only
- removals help. Reaching it needs `max_parts_in_total` raised several-fold plus outdated parts holding refs.
- Nothing reports consumption today, so the first signal is a refused INSERT.
- Provenance: BACKLOG/formats-and-storage.md#ref-table-64mib-admission-ceiling part (a) (2031-triage CAS-111); verified 2026-09-26 against 8b87aa15d21 (cas-gc-rebuild) and 8d62c314ec1 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A system table or metric shows each table's snapshot and removal budget use in bytes
- [ ] #2 A WARNING is logged, rate-limited, when a table passes a documented fraction of the budget
- [ ] #3 The operator docs name the ceiling and how to get below it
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
First recorded: 2026-08-21 (2583e3427aa, by 'ref-table-64mib-admission-ceiling')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:24
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: Pool/CasRefLedger.cpp:3628,3636 still refuse with LIMIT_EXCEEDED; no per-table budget metric or ProfileEvent matching ref-table budget in Common/CurrentMetrics.cpp or ProfileEvents.cpp. Changes: impact:operability. Pointers stale: CasRefLedger.cpp:3193 now :3628/:3636. Would settle it: whether a system table already exposes per-table ref budget use (not searched).
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 2–3 d.
Assessment: size S -> M, estimate 2–3 d (bucket 2-3d), complexity medium, risk low, certainty high.
Recommendation: schedule: Expose both admission budgets from resident ref state and warn from installed state before growth is refused.
Finding: Two 64 MiB estimates already exist. The real refusal moved to 3759, and SQL still has no per-namespace usage.
Remaining work: Add a read-only ledger snapshot of disk, namespace, exact life, both current byte estimates and both effective limits. Use the handle-copy pattern at `CA/Pool/CasRefLedger.cpp:2152–2169`. Under each runtime's state mutex, sample a recovered, current, live runtime and expose its applied frontier and lane state so an unresolved write is visible as such. Skip detached predecessors and never synthesize zero for unknown state.
Links: No prerequisite. CAS-21 concerns the separate process cache budget, which determines residency. CAS-428 touches name-slot lifetime and CAS-72 measures the pool-wide ref catalog, a different limit. CAS-257 addresses the part-manifest cap.
Owner questions: 1. Is local resident coverage with explicit unknowns sufficient, or do operators need cold/peer coverage through a separately bounded read-only scan?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-263
---
<!-- COMMENTS:END -->
