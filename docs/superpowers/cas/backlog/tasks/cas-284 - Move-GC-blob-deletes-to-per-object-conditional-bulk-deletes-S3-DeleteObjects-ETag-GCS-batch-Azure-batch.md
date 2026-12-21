---
id: CAS-284
title: Batch conditional GC blob deletes to reduce storage requests
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-12-21 18:34'
labels:
  - 'user-impact:high'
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
priority: low
type: feature
ordinal: 351000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Garbage collection (GC) deletes blob bodies one at a time. Large cleanup rounds cost more object-store requests.

**Example.** Audit T9 counted 944,155 single-key deletes in 90 minutes. Batches of 1000 could reduce that to about 945 requests.

**Goal.** Batch conditional blob deletes where the store proves it supports per-object conditions. Preserve exact-token safety and each blob’s outcome.

**Details.**
- The current body delete uses `removeObjectIfTokenMatches` in `CA/Backend/CasObjectStorageBackend.cpp:987`. Write-once families already batch through `removeManyWriteOnce` (`497c521b6dd`). Stores without `DeleteObjects`, such as GCS, use admitted single-key deletes.
- Audit F7 counted six requests per garbage blob. T9 spans four object families; do not attribute all its requests to body deletes.
- S3 `DeleteObjects` accepts an `ETag` per `<Object>` (1000 per request); the vendored SDK has `ObjectIdentifier::SetETag`. GCS batch supports `ifGenerationMatch` on nested `DELETE` requests (about 100 per request). Azure Blob Batch supports `If-Match` per sub-request (256 per request).
- Results are per object: a mismatched key stays while other keys are deleted. Qualify each provider before enabling the path. Decision-7 (2026-09-26) chose this direction; see `docs/superpowers/cas/conditional_bulk_delete_support.md`.
- `CAS-284.1` and `CAS-284.4` establish the contract and probe; `CAS-284.5` consumes it. `CAS-284.2` and `CAS-284.3` cover other providers, with `CAS-275` for Azure. `CAS-29.2` already provides fan-out. Intent cleanup already batches; validate the current intent lifecycle rather than assuming legacy `.meta` deletion.
- Provenance: DRAFT-13 (archived), `gc.md#gc-multidelete-conditional-gap`, audit F7, and roadmap section 2 "Cheaper GC per garbage blob". Earlier pointers were `CA/Backend/CasObjectStorageBackend.cpp:964` and `CA/Gc/CasGc.cpp:1132` and `:3692`.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `pending_deletes` batches conditional deletes on qualified S3-dialect stores and preserves `Removed`/`Mismatch`/`Gone`/`DeleteMarker` outcomes.
- [ ] #2 A token mismatch leaves that key in place and reports `Mismatch`; other batch members are deleted.
- [ ] #3 A capability probe proves per-key conditions before enabling batches; unsupported stores retain exact-token single-key deletes.
- [ ] #4 Measure current S3 wire requests per reclaimed blob across the intent lifecycle and separately for `pending_deletes` in `cas_gc_log`. The legacy `otel.demo` target was six to at most three (marker `PUT`, batched conditional `DELETE` share, batched meta `DELETE` share); agree a current target with the owner.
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

2026-11-30 measurement: GC deleted 7 to 20 objects per second in rounds of 2 to 37 thousand objects under the S47 soak (pending_deletes phase up to 1218 s). Evidence: tmp/soak-2970/all-scenarios/REPORT.md (run of 2026-11-30 on the head of pull request 2974).

2026-12-14: PR 3076 (https://github.com/Altinity/ClickHouse/pull/3076) merged into `antalya-26.8` as merge commit `328204eef0b9`. It carries the commits of PR 3000 and PR 2534, which GitHub marked merged at the same time. Shipped for the S3 dialect: `pending_deletes` sends conditional `DeleteObjects` with one `ETag` per key, a mount probe enables it, GC tunes the keys per request (`cas_gc_blob_delete_initial_chunk_keys`, `cas_gc_blob_delete_max_keys_in_flight`). Not shipped: GCS (CAS-284.2) and Azure (CAS-284.3) batches, batched `.meta` deletes. Acceptance criteria not re-checked against the merged tree.

2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): partly done. Evidence: AC1, AC2: `Backend/CasRequests.cpp` `removeManyByConditional` returns one outcome per key; `src/Disks/tests/gtest_cas_bulk_delete_engine.cpp` `ReturnsMixedOutcomesInInputOrder`, `DeleteMarkerFailsTheChunk`; `tests/integration/test_cas_gc_conditional_batch_delete`. AC3: `Backend/CasProbe.cpp:348` `probeConditionalBatchDelete`, `CasObjectStorageBackend.cpp:972-976` returns key limit 1 when the probe did not pass. Shipped by PR 3076 (`328204eef0b9`, carries PR 3000 and 2534). Left: AC4: requests per reclaimed blob across the intent lifecycle, and the owner's current target. PR 3076 measures bodies per second, not requests per blob. GCS (CAS-284.2) and Azure (CAS-284.3) stay in their own tasks. Priority high -> low: what is left is a measurement, a stand run, a test or diagnostics.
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
