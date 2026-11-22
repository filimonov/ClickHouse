---
id: CAS-284
title: >-
  Move GC blob deletes to per-object conditional bulk deletes (S3 DeleteObjects
  ETag, GCS batch, Azure batch)
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-11-22 10:08'
labels:
  - 'area:gc'
  - 'area:backend'
  - 'risk:high'
  - 'touches:protocol'
  - 'confidence:solid'
  - 'origin:canary'
  - 'origin:otel-demo-audit'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'complexity:epic'
  - 'difficulty:high'
  - 'estimate:more'
  - '26.6:out-by-freeze'
milestone: m-1
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Backend/CasObjectStorageBackend.cpp
  - src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Gc/CasGc.cpp
  - src/IO/S3/Requests.h
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Backend/CasProbe.cpp
documentation:
  - docs/superpowers/cas/conditional_bulk_delete_support.md
  - docs/superpowers/reports/2026-09-25-otel-demo-cas-s3-budget-audit.md
  - docs/superpowers/specs/2026-09-25-cas-gc-rounds-in-minutes-design.md
priority: high
type: feature
ordinal: 351000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
GC deletes garbage blobs one key at a time with an exact-token conditional `DELETE` (`removeObjectIfTokenMatches`, `CA/Backend/CasObjectStorageBackend.cpp:964`); only write-once families batch (`removeManyWriteOnce`, `497c521b6dd`), and a backend without `DeleteObjects` (GCS) falls back to one admitted delete per key (`CA/Gc/CasGc.cpp:1132`, `:3692`). Audit F7: six requests per garbage blob; T9: 944,155 single-key deletes in 90 min, which 1000-key batches cut to ~945 requests. All three stores accept a per-object precondition inside a bulk delete: S3 `DeleteObjects` with `ETag` per `<Object>` (1000/request; vendored SDK `ObjectIdentifier::SetETag` exists), GCS batch with `ifGenerationMatch` per nested `DELETE` (~100/request), Azure Blob Batch with `If-Match` per sub-request (256/request). Semantics are per object, not all-or-nothing: a mismatched key stays, the rest are deleted, which is what GC wants. Owner decision: decision-7 (2026-09-26); research note `docs/superpowers/cas/conditional_bulk_delete_support.md`.

Provenance: DRAFT-13 (archived), gc.md#gc-multidelete-conditional-gap, audit F7, roadmap section 2 "Cheaper GC per garbage blob".
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 GC's pending_deletes phase issues conditional bulk deletes on S3-dialect stores and the per-blob outcome classification (Removed/Mismatch/Gone/DeleteMarker) is unchanged
- [ ] #2 A per-object token mismatch inside a batch leaves that key in place and is classified Mismatch; the other keys of the batch are deleted
- [ ] #3 The capability probe proves per-key conditional bulk delete per store before the bulk path is enabled; an unsupporting store keeps the single-key exact-token delete, never an unconditional batch
- [ ] #4 On the otel.demo workload the request count of pending_deletes per garbage blob drops from six to at most three (marker PUT, batched conditional DELETE share, batched meta DELETE share), measured in cas_gc_log
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
- [ ] #5 Mandatory HEAD-before-PUT on the publish path untouched (decision-1)
<!-- DOD:END -->

## Implementation Notes

<!-- SECTION:NOTES:BEGIN -->
First recorded: 2026-09-26 (filed during the Backlog.md migration; no earlier trace in docs/superpowers history)

Identifier trace: the earliest docs mention of `DELETE` is 2026-06-02 (019f825a59a); the finding itself has no record before this migration, so the creation date stays 2026-09-26.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 Backend/CasBackend.h:292: only removeManyWriteOnce is a bulk delete in the backend interface; no conditional bulk-delete method in Backend/*.h or Gc/CasGc.cpp; git log -S SetETag over CA and src/IO/S3 empty. Decision-7 (2026-09-26) authorises the direction. Changes: none. Pointers stale: CasObjectStorageBackend.cpp:964, CasGc.cpp:1132/:3692 not rechecked.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged: The exact-token body delete remains single-key. Refresh the marker work and the measurement target for the intent protocol.
Size: L -> XL (label updated). Estimate: 8–12 d S3, split remaining providers.
Assessment: size L -> XL, estimate 8–12 d (bucket more), complexity high, risk high, certainty high.
Recommendation: schedule: Deliver S3 with its capability gate and GC consumer first, then qualify each additional provider separately.
Finding: Body deletes remain single-key. Intent cleanup already batches. T9 totals span four families, and worker requests need attribution.
Remaining work: Build the per-key result and dispatch contract in CAS-284.1, qualify it per mount in CAS-284.4, then adapt `Gc::redeleteBlobs` under CAS-284.5. Batch only admitted body entries with their raw observed tokens. Bound concurrency in requests, preserve original-index result application and fail before state adoption for any unresolved member. Leave the later independently proven intent-removal step in place.
Links: CAS-284.1 and CAS-284.4 precede the CAS-284.5 GC consumer. CAS-29.2 fan-out is already present at this call site. CAS-284.2 and CAS-284.3 extend the contract later, with CAS-275 required for Azure.
Owner questions: 1. Should the cost gate measure current S3 wire requests per reclaimed blob across the intent lifecycle, with a separate pending-phase metric (recommended), or keep the legacy six-to-three target exclusively for 26.6? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-284
---

author: freeze-26.6-20261122
created: 2026-11-22 10:08
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences).
Workaround: No defect that users hit.
Consequences: GC sends one delete request per body (cost).
Exposure: Large reclaim rounds.
Fix: 8-12 working days for S3.
Effect on this task: No 26.6 delivery; the feature starts on the intent line.
---
<!-- COMMENTS:END -->
