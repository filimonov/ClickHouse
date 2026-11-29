---
id: CAS-425
title: Measure and share a warm cache for CAS blobs
status: To Do
assignee: []
created_date: '2026-10-28 08:34'
updated_date: '2026-11-22 00:59'
labels:
  - 'user-impact:medium'
  - 'area:read-path'
  - 'area:backend'
  - 'touches:settings'
  - 'confidence:plausible'
  - 'needs:spec'
  - 'needs:measurement'
  - 'impact:cost'
  - 'needs:decision'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:owner-decision'
  - 'deep-20261122:certainty-high'
  - 'complexity:large'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:2w'
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Backend/CasObjectStorageBackend.h
  - src/Disks/IO/CachedOnDiskReadBufferFromFile.cpp
  - 'https://github.com/nginxinc/nginx-s3-gateway'
priority: medium
type: feature
ordinal: 528000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Each server has a separate local read cache.

**Example.** A query on node B can fetch data from S3 again after node A has already read it.

**Goal.** Measure cross-node reuse before deciding whether to build a shared cache.

**Details.**
- The origin retry below is a proposed exception, not an approved fallback. It conflicts with the no-fallback rule and requires an owner decision.

- A query on node A warms A's filesystem cache; the same data queried on node B hits a cold cache and goes to S3 again. Goal: a blob warmed by one node is warm for every node, with the smallest possible change in ClickHouse.

**Design**
- One shared read cache between the nodes and the bucket, off-the-shelf: `nginx-s3-gateway` (SigV4 to the bucket, `proxy_cache` on disk, `GET`/`HEAD` only, read-only credentials). Any equivalent HTTP cache works.
- One new disk setting, `blob_read_endpoint` (name open): only `GET` of bodies under `blobs/` goes through it. All control traffic (`refs/`, `gc/`, `sessions/`, mounts, every `HEAD`, `LIST`, conditional `PUT`, `DELETE`) keeps going to the store directly, so the cache is outside the correctness path.
- Fallback: an error or timeout from the cache endpoint retries the same `GET` against the store. This fallback was proposed because it changes latency, but it requires an explicit exception to the no-fallback rule.
- No invalidation: a blob key is its content hash and the body is immutable. The cache needs no CAS knowledge.
- The per-node filesystem cache stays as L1.

**Deliberately out of scope**: consistent hashing between several caches, a node-to-node protocol (Cloud-style distributed cache with a Keeper registry and a hash ring), write-through on INSERT/merge, HA of the cache. If one cache instance saturates its network, the next step is several instances selected by blob hash on the ClickHouse side.

**Why not route the whole disk endpoint through a read-write S3 proxy.** Zero ClickHouse change, but conditional writes and GC deletes would then pass through third-party software whose bugs land in the write path.

**Why not a Cloud-style distributed cache.** It needs a new interserver endpoint (a sibling of `DataPartsExchange`), a hash ring with Keeper membership and a client-side buffer layer; the shared-cache goal is met without any of it.

**Measure before building**: the share of blob `GET` bytes that are repeat reads across nodes on the otel.demo stand, and whether the hot working set fits one cache host's disk.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A blob read once through node A is served from the cache endpoint to node B, verified by cache hit counters in an integration test with two nodes and one cache
- [ ] #2 Control traffic never hits the cache endpoint, asserted in the same test by the cache's access log
- [ ] #3 Test the owner-approved cache outage contract when the cache stops mid-query; the original proposal retries direct store reads without query failure.
- [ ] #4 Repeat-read share measured on the otel.demo stand and recorded in the task before implementation
<!-- AC:END -->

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
Grooming 2026-11-21. Verdict: valid (medium). Evidence: no blob_read_endpoint anywhere in src/ on the checked branch; task is an unbuilt design needing spec and measurement. Changes: size small -> medium (M): new setting, backend routing, two-node integration test with a cache, and a measurement; the S label undersells it; impact:cost; label needs:decision. Size: M. Would settle it: repeat-read share of blob GET bytes across nodes on the stand (AC4), which decides whether to build. Owner question: The design adds a latency-only fallback (cache error retries the GET on the store) while the project rule is no fallback paths: confirm this one is allowed.
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged: the setting and transport split are absent, and the outage criterion needs an explicit decision.
Size: M -> L (label updated). Estimate: 5–8 d.
Assessment: size M -> L, estimate 5–8 d (bucket 2w), complexity medium, risk low -> medium, certainty high.
Recommendation: needs owner decision: Measure cross-node reuse first and settle the cache outage contract before implementing the read endpoint.
Finding: Route typed payload reads below L1. Same-hash envelopes can change, and the outage AC conflicts with the no-fallback rule.
Remaining work: AC4 first: gather a representative trace of actual origin-bound blob payload `GET`s after L1, with node, pool, physical key, range, bytes and time. Report cross-node reusable bytes over all origin blob payload bytes and replay an eviction budget by candidate cache size. Compare range reuse, request count, origin byte amplification and latency for whole-object versus range caching. Keep the stand's log workload per decision 6.
Links: AC4 is the prerequisite. Decisions 1, 4 and 6 apply. No direct backlog dependency or follow-on found. The pilot is roadmap work.
Owner questions: 1. Which cache outage contract should the revised card specify, propagate the read error or grant an explicit scoped exception for resuming on origin? 2. What minimum cross-node reusable-byte share and maximum cache footprint should justify a pilot?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-425
---
<!-- COMMENTS:END -->
