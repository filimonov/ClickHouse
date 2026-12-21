---
id: CAS-95.3
title: Reduce catalog reads for detached-part and table probes
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-12-21 18:34'
labels:
  - 'user-impact:medium'
  - 'area:read-path'
  - 'complexity:medium'
  - 'risk:medium'
  - 'confidence:solid'
  - 'origin:otel-demo-audit'
  - 'origin:canary'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'difficulty:high'
  - 'estimate:1w'
dependencies:
  - CAS-176
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasRefLedger.cpp
  - src/Storages/MergeTree/MergeTreeData.cpp
documentation:
  - docs/superpowers/reports/2026-09-25-otel-demo-cas-s3-budget-audit.md
parent_task_id: CAS-95
priority: medium
type: enhancement
ordinal: 133000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Monitoring detached parts and periodic table cleanup can issue many catalog reads. This adds latency and object-store cost.

**Example.** Audit F21 found 1,300-2,800 operator queries per day, taking ~0.9 s each, and ~150-200k catalog GETs per day.

**Goal.** Reduce repeated reads on warm nodes while preserving fresh admission and namespace-removal checks.

**Details.**
- `MergeTreeData::getDetachedParts` probes `existsDirectory(<table>/detached)` for each table on each CAS disk in its policy. `DetachedContainer` calls `hasAnyRefWithPrefix`. The old pointers `R/ContentAddressedMetadataStorage.cpp:1686-1688` and `R/Pool/CasRefLedger.cpp:391` are now `ContentAddressedMetadataStorage.cpp:1771` and `Pool/CasRefLedger.cpp:489`.
- The earlier claim that every cold probe reads the catalog twice was too broad. A cold absent or non-Live namespace takes one GET; a cold Live admission takes two; a resident runtime takes none (`Pool/CasRefLedger.cpp:975-1022`).
- `namespaceStillLogicallyPresent` from `clearOldTemporaryDirectories` added ~37k GETs per day in the audit. Its absence proof is separate from detached monitoring.
- The audit proposed a per-node catalog snapshot with etag revalidation, aligned with decision-5. Consider one fresh query-scoped observation per CAS pool for cold absent/non-Live answers. Keep exact cold Live admission unless a safe batched design is chosen. Preserve `CAS-378` retirement slots.
- Provenance: audit #f21 via `BACKLOG/performance.md#scale-findings` [startup O(refs)]. Verified 2026-09-26 against `dd0ed2f263a` and `0dbbd797792`. Parent `CAS-95`; related `CAS-176` and `CAS-95.2`.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 On a warm mixed-disk policy, `SELECT * FROM system.detached_parts` uses at most one catalog read per disk for resident and absent namespaces. State the cold Live budget separately.
- [ ] #2 Measure and set a separate catalog-read target for `clearOldTemporaryDirectories` on a warm node.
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
First recorded: 2026-09-26 (27654231df2, by 'scale-findings [startup O')

2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): open. Evidence: `hasAnyRefWithPrefix` and friends go through `acquireReadableRefTableRuntime` (`Pool/CasRefLedger.cpp:393,449,480`); cold Live admission still takes two catalog reads. Left: Per-caller read count; query-scoped observation; cleanup target. Priority high -> medium: the main defect is fixed or has a workaround.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:19
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: Pool/CasRefLedger.cpp:880-925 acquireReadableRefTableRuntime: cold path does CasRefCatalog::read, then a second revalidating GET; hasAnyRefWithPrefix (CasRefLedger.cpp:470) goes through it. Changes: none. Pointers stale: ContentAddressedMetadataStorage.cpp:1686-1688 now ~1715-1772; CasRefLedger.cpp:391 now :470.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: detached misses take one GET, cold Live admission takes two, and cleanup has a separate absence contract.
Size: M (unchanged). Estimate: 4–5 days.
Assessment: size M, estimate 4–5 days (bucket 1w), complexity high, risk medium, certainty high.
Recommendation: rewrite the task: Define the detached budget for a warm mixed-disk policy and give periodic cleanup its own measured target before changing admission.
Finding: Detached cold misses cost one GET, cold Live costs two, and cleanup absence still uses a separate two-cut proof.
Remaining work: Count exact `cas/ref_catalog` GET and HEAD requests by caller for resident, unused-disk, cold Live, and Removing cases. Prefer a single fresh, query-scoped catalog observation per CAS pool for detached monitoring's cold absent/non-Live answers, shared across source workers. Keep exact cold Live admission and state that it is outside the warm budget, or explicitly design batched two-cut admission if the owner needs a cold Live bound.
Links: CAS-95 parent. CAS-95.1 shipped. CAS-95.2's table-file LIST cache stays parked. CAS-176/decision-5 concern foreground write authority and supply rationale, with no demonstrated implementation dependency. Preserve CAS-378's retirement slots.
Owner questions: 1. Is the one-GET budget for warm resident tables plus unused policy disks, or must it also include genuine cold Live admission? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-95.3
---
<!-- COMMENTS:END -->
