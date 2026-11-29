---
id: CAS-24
title: Evict reclaimed blobs from the local file cache
status: To Do
assignee: []
created_date: '2026-08-21'
updated_date: '2026-11-22 00:59'
labels:
  - 'user-impact:low'
  - 'area:read-path'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - 'impact:cost'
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
  - 'risk:medium'
  - 'estimate:2-3d'
dependencies: []
references:
  - docs/superpowers/cas/2031-triage.md#cas-084
priority: low
type: enhancement
ordinal: 30000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Garbage collection (GC) leaves reclaimed blobs in the opt-in file cache. Those entries occupy space until normal eviction.

**Example.** A server reads a blob through a `<type>cache</type>` wrapper over a CA disk. GC deletes the blob directly, but its cached segments remain.

**Goal.** Evict locally cached segments after a confirmed reclaim without routing GC deletes through the cache write path.

**Details.**
- The cached router serves reads, but CA reclamation deletes objects directly. No invalidation hook exists in `R/Gc` on either branch.
- Keys are content-addressed and the cache is size-bounded with LRU eviction. The cost is lower hit rate and lingering local bytes, not incorrect data.
- Exact-path removal is local to the GC process and skips pinned segments. Define whether other servers and held segments need prompt eviction. Coordinate with `CAS-284.5`.
- Provenance: `BACKLOG/performance.md#file-cache-stale-after-gc-reclaim` (2031-triage `CAS-084`). Verified 2026-09-26 against `aefe80eba98` and `0dbbd797792`.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 An integration test with a cache disk over CA verifies cached segments are removed after GC reclaims a blob.
- [ ] #2 GC deletes still bypass the cache write path.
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
First recorded: 2026-08-21 (b03f1c765f8, by 'file-cache-stale-after-gc-reclaim')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:26
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: cas-pr1 ContentAddressed/Gc and Backend: grep for FileCache, file_cache, removeIfExists, cache_invalid finds no cache invalidation hook. Changes: impact:cost. Would settle it: Did not check whether the cache wrapper (DiskObjectStorage cache layer) evicts on its own when a CAS read of a deleted key fails; the task already says the cost is only hit rate and lingering bytes..
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 2.25–2.5 days + CI, local idle.
Assessment: size S -> M, estimate 2.25–2.5 days (bucket 2-3d), complexity medium, risk low -> medium, certainty high.
Recommendation: schedule: Add exact-key eviction in the process that reclaims the body and define the scope before promising eviction on other servers.
Finding: GC uses raw storage. Exact-path cache removal exists but skips pinned segments and reaches only the local process.
Remaining work: Register the actual local cache layers when a wrapper is built, with weak ownership and registration surviving pool remount. Expose a narrow CAS-local notification carrying the physical body path after a proven conditional remove or confirmed absence, including the fold's no-send absence path where relevant. Preserve the outcome distinction on mismatch and delete markers.
Links: Coordinate the per-body completion seam with CAS-284.5 if conditional bulk deletes land first. Independent for current single-key GC. Suitable for a separate low-priority change after scope is agreed.
Owner questions: 1. Is eviction on the GC process sufficient, or must other pool members also reclaim their local copies promptly? Start local. 2. May held segments remain until normal cache eviction, or must release trigger removal?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-24
---
<!-- COMMENTS:END -->
