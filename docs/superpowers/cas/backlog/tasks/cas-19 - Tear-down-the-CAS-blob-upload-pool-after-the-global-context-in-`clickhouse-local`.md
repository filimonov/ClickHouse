---
id: CAS-19
title: Shut down the local upload pool after the context
status: To Do
assignee: []
created_date: '2026-08-21'
updated_date: '2026-11-30 22:53'
labels:
  - 'user-impact:medium'
  - 'area:write-path'
  - 'risk:low'
  - 'touches:upstream-code'
  - 'confidence:solid'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'complexity:small'
  - 'difficulty:medium'
  - 'estimate:1d'
  - 'stab-20261201:skipped'
milestone: m-8
dependencies: []
references:
  - programs/local/LocalServer.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasBlobUploadPool.cpp
priority: medium
type: bug
ordinal: 25000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** `clickhouse-local` destroys the upload pool before shutting down the context.

**Example.** A merge still uploading as local exits can access the destroyed pool or get `LOGICAL_ERROR`.

**Goal.** Shut down the context before destroying the pool.

**Details.**
- `LocalServer::cleanup` resets the blob-upload pool (`programs/local/LocalServer.cpp:918`) before `global_context->shutdown` (`:922`), the reverse of `clickhouse-server` (`Server.cpp:1513`, final `SCOPE_EXIT_SAFE`) and `clickhouse-disks` (`DisksApp.cpp:673`).
  Present on both branches.
  `blobUploadPool` returns a raw `ThreadPool &` (`R/Pool/CasBlobUploadPool.cpp:52`), so a merge still fanning out while the context shuts down uses a destroyed pool;
  a new fan-out gets a `LOGICAL_ERROR`.
  Fix: reorder in `LocalServer::cleanup`;
  longer term a `shared_ptr` or use counter instead of call-order discipline.
  Not the backpressure item 2031-triage CAS-047.
- Provenance: BACKLOG/performance.md#blob-upload-pool-teardown-order (umbrella review M6).
  Verified 2026-09-26 against aefe80eba98 and 0dbbd797792.
- The source line numbers above are historical;
  see the current code cited in the review report.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `clickhouse-local` shuts the blob-upload pool down after `global_context->shutdown`, matching server and disks
- [ ] #2 A `clickhouse-local` run that exits during a CA merge completes without use-after-free under ASan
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
First recorded: 2026-08-21 (e77a8472db9, by 'blob-upload-pool-teardown-order')

2026-12-01, stabilization batch 3: not taken as a small fix. Moving shutdownBlobUploadPool after the context shutdown is right on the successful path, but Context::shutdown can throw and LocalServer::cleanup catches outside the moved call: with an upload worker parked in the local pool the outer GlobalThreadPool::shutdown can then wait without end (programs/local/LocalServer.cpp:992,1012,2186; src/Interpreters/Context.cpp:1033,1140; src/Common/ThreadPool.cpp:1255). No automated test exists for it. Needs a design of the exceptional path. Evidence: tmp/stab/batch-03/SPEC-REVIEW-r1-sol.md.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:26
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: programs/local/LocalServer.cpp:984 calls DB::Cas::shutdownBlobUploadPool() before global_context->shutdown() at :988: still the reverse of clickhouse-server order. Changes: none. Pointers stale: LocalServer.cpp:918/:922 are now :984/:988; the call is shutdownBlobUploadPool, and blobUploadPool() is at CasBlobUploadPool.cpp:52.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: XS -> S (label updated). Estimate: 5–8 h + CI.
Assessment: size XS -> S, estimate 5–8 h (bucket 1d), complexity medium, risk low, certainty high.
Recommendation: stabilization PR: Move upload-pool teardown to the local entry-point guard and qualify it with a background merge that reaches actual upload fan-out.
Finding: Local resets the pool before joining MergeTree producers on both lines. Move teardown to the entry-point guard.
Remaining work: Remove the early reset from `LocalServer::cleanup` and shut down the upload pool in the existing `mainEntryClickHouseLocal` scope guard before `GlobalThreadPool::shutdown` (:2172–2187), matching server/disks. The guard also runs after the app's destructor and on exceptions before the inner cleanup guard is installed (:1241–1243). Preserve listener drain, context order, explicit initialization and fail-loud lookup.
Links: No delivery dependency or downstream blocker found. The source is M6 in `docs/superpowers/cas/fable-review-triage.md:296–312`. CAS-79's buffering work shares fan-out code, with a separate objective.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-19
---
<!-- COMMENTS:END -->
