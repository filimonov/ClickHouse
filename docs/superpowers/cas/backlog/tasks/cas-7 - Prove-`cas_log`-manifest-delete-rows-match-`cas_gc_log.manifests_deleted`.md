---
id: CAS-7
title: Test manifest-delete audit counts
status: Done
assignee: []
created_date: '2026-08-31'
updated_date: '2026-12-26 13:28'
labels:
  - 'user-impact:none'
  - 'area:observability'
  - 'area:gc'
  - 'area:testing'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:plausible'
  - 'needs:repro'
  - 'origin:soak'
  - 'impact:operability'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'estimate:1d'
milestone: m-7
dependencies: []
references:
  - src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Gc/CasGc.cpp
  - tests/integration/test_cas_gc_bulk_delete/test.py
priority: low
type: task
ordinal: 13000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** A burst test should compare manifest deletions in the two system logs.

**Why.** The earlier S10 mismatch was a counting error; burst queue loss remains unproved.

**Goal.** Prove that each recorded owner-removal deletion has an audit row.

**Details.**
- Correction: The deep study checked S10 raw logs and found 517 matching rows across 23 rounds. The earlier 517-to-one claim below was a counting error.

Historical evidence and implementation context:

In the full-scale S10 run (2026-08-31) `ch1`'s `cas_gc_log` summed 517 `manifests_deleted` while its `cas_log` held one
`manifest_delete` row, so manifest reclaim was invisible in the audit log. The delete phase was since rewritten to batch
write-once deletes and now emits one event per recorded deletion in the same loop (`CA/Gc/CasGc.cpp:1136-1150`), which
removes the originally described emit/count mismatch. No test asserts the parity, and the other candidate cause, the system
log queue dropping rows under a burst, was never ruled out. Until this is proved, the S10 residual-manifest finding
(`performance.md#s10-manifest-residual`) must be derived from `cas_gc_log` and fsck, not `cas_log`.

Provenance: BACKLOG/operability-and-introspection.md#ca-event-log-loses-manifest-deletes (S10 audit 2026-08-31); verified 2026-09-26 against aefe80eba98 (cas-gc-rebuild) and 0dbbd797792 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A burst integration test compares owner-removal `manifest_delete` rows with the round's `manifests_deleted`, excluding orphan sweep.
- [ ] #2 If rows are dropped, the cause is identified and the drop is either fixed or surfaced as a counter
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
First recorded: 2026-08-31 (d6986f799f4, by 'ca-event-log-loses-gc-manifest-deletes')

2026-12-23: code is on the local branch `fix/antalya-26.8/cas-backlog-tails` (`db6e362e80ef`). The burst test compares the `manifest_delete` rows of owner removal with `manifests_deleted`; it failed on a server with the counter mutated, as wanted. Set Done after merge.

2026-12-26: the code is in `antalya-26.8` since 2026-12-24: PR 3188 (https://github.com/Altinity/ClickHouse/pull/3188), merge commit `a92b39a03c1f`.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: cas-pr1 tests/integration/test_cas_gc_bulk_delete/test.py sums manifest_deletes phase rows of cas_gc_log (:46-115) but no integration test compares them with system.cas_log manifest_delete rows; gtests (gtest_cas_gc_manifest_bulk_delete.cpp) are unit level. Changes: impact:operability. Pointers stale: CasGc.cpp:1136-1150 not rechecked. Would settle it: Did not read gtest_cas_gc_manifest_bulk_delete.cpp to see whether it asserts event count equals deletions at unit level; AC#1 asks for an integration test through the real system log queue..
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 4–6 h + CI.
Assessment: size S, estimate 4–6 h (bucket 1d), complexity medium, risk low, certainty high.
Recommendation: stabilization PR: Add a per-round owner-removal audit assertion to the existing bulk-delete integration fixture and correct the historical premise.
Finding: S10 raw logs match 517 to 517 across 23 rounds. Add parity coverage for owner-removal rows, excluding orphan sweep.
Remaining work: Use the single disk and RustFS fixture, stop merges while preparing the inserts, complete earlier background work and stop scheduled GC before dropping the table. Drive bounded synchronous rounds on the named disk and require a successful round with a multi-chunk owner-removal cohort, with wire assertions from the existing test.
Links: CAS-98 names this task as a dependency. Its residual investigation can use GC phase rows and fsck while parity coverage is pending. CAS-46 overlaps the manifest-delete tail but owns durable retry. CAS-8 shares the dispatcher.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-7
---
<!-- COMMENTS:END -->
