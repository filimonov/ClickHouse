---
id: CAS-37
title: "Identify objects retained by a lost server’s frozen build floor"
status: To Do
assignee: []
created_date: '2026-08-21'
updated_date: '2026-11-22 01:00'
labels:
  - 'user-impact:low'
  - 'area:gc'
  - 'area:fsck'
  - 'area:mounts'
  - 'complexity:medium'
  - 'touches:protocol'
  - 'confidence:solid'
  - 'needs:decision'
  - 'origin:2031-triage'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:owner-decision'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'risk:low'
  - 'estimate:2-3d'
milestone: m-7
dependencies: []
references:
  - CA/Gc/CasOrphanManifestSweep.cpp
  - CA/Tools/CasFsck.cpp
  - CA/Tools/CasDecommission.h
priority: low
type: task
ordinal: 47000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A lost server can leave its unfinished build range protected. Unused manifests and blobs then remain in storage.

**Example.** The checker can label such manifests `in-flight-pre-precommit` even after the server is gone.

**Goal.** Report the retained class clearly and decide how it should be reclaimed.

**Details.**
- Orphan-sweep eligibility comes only from the victim's own mount lease (`floorForNamespace`, `prefixEligibleUnder`, `CA/Gc/CasOrphanManifestSweep.cpp:42-68,539-552`).
- Losing a node freezes its floor instead of retiring it, so manifest bodies in flight at the loss, and their blobs, are retained until `SYSTEM CAS DROP POOL MEMBER` sets the retired sentinel.
- The old estimate said bytes are part-sized and bounded by in-flight concurrency at loss.
- A long-running build can also pin later completed builds above the floor, so that bound is not established.
- `cas-fsck` mislabels them `in-flight-pre-precommit` (`CA/Tools/CasFsck.cpp:1121`).
- Owed: a named retain class in fsck and GC reports, then an owner decision on reclamation (protocol-adjacent).
- Provenance: BACKLOG/gc.md#dead-member-frozen-build-floor (2031-triage CAS-077); verified 2026-09-26 against aefe80eba98 (cas-gc-rebuild) and altinity/antalya-26.6.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 fsck and the sweep report name this retain class distinctly from genuine in-flight builds
- [ ] #2 The owner records a reclaim decision (decommission only, or an automatic rule)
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
First recorded: 2026-08-21 (e811b3d68f4, by 'CAS-077')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: Tools/CasFsck.cpp:1748-1751 still labels floor-eligible manifests in-flight-pre-precommit with no distinct dead-member class; no frozen-floor class found in fsck. Changes: none. Pointers stale: CasFsck.cpp:1121 moved to :1751; the same CasFsck code at :1748 now calls buildPrefixEligibleUnderFloor (renamed from prefixEligibleUnder). Owner question: Reclaim manifests of a lost node's frozen floor by decommission only, or by an automatic rule?
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: M (unchanged). Estimate: 2–3 days diagnostics.
Assessment: size M, estimate 2–3 days (bucket 2-3d), complexity medium, risk medium -> low, certainty high.
Recommendation: needs owner decision: Ship the advisory classification independently and keep the existing reclamation authority unless a fenced-writer settlement proof is approved.
Finding: A fenced mount preserves its floor. Sweep folds refusals into skipped, and fsck misses rowless staged manifests.
Remaining work: Share a read-only classification based on one decoded mount observation. Count and label a same-epoch above-or-equal-floor object with a durable fence as retained by a fenced build floor. Keep live same-epoch, absent mount, future epoch and malformed key distinguishable. Preserve the deletion predicate for all consumers, including intake's missing-precommit path and rebuild (`CasGc.cpp:3075–3111,5184–5205)).
Links: The diagnostic can land independently in stabilization if scoped to reporting. Automatic fenced-epoch reclamation overlaps CAS-36 and CAS-358 and relies on the request-landing proof tracked by CAS-343.
Owner questions: 1. Keep successor claims and operator decommission as the current routes, or approve a separate automatic fenced-epoch design contingent on durable request settlement and existing fold/source protection?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-37
---
<!-- COMMENTS:END -->
