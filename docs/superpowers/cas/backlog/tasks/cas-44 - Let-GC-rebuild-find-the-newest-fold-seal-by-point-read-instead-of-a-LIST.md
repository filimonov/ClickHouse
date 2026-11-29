---
id: CAS-44
title: "Prevent rebuild from losing GC holds when listings omit seals"
status: To Do
assignee: []
created_date: '2026-07-28'
updated_date: '2026-11-22 10:34'
labels:
  - 'user-impact:low'
  - 'area:gc'
  - 'risk:high'
  - 'touches:on-s3-format'
  - 'confidence:contested'
  - 'needs:decision'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:owner-decision'
  - 'deep-20261122:certainty-high'
  - 'complexity:large'
  - 'difficulty:high'
  - 'estimate:more'
  - 'ga-20261122:unproven'
  - 'ga-gate:G2'
milestone: m-8
dependencies: []
references:
  - CA/Gc/CasGc.cpp
  - CA/Primitives
documentation:
  - .superpowers/sdd/2026-07-28-cas-ref-chain-stage-a-streams/task-8-report.md
priority: medium
type: feature
ordinal: 54000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A rebuild can mistake an existing pool for a new one if object listings omit its GC seals. It may lose holds that protect live data.

**Example.** A pruned pool with missing `gc/state` and a total listing blackout can proceed with no holds.

**Goal.** Require proof of the adopted seal or refuse recovery safely.

**Details.**
- When `gc/state` is absent or undecodable, `Gc::newestFoldSealRef` (`CA/Gc/CasGc.cpp:1463-1590`) lists `gc/gen/`, steps down to the newest generation with a seal, and probes two generations above its listed maximum.
- These probes also use listings.
- On a pruned pool a total enumeration blackout reads "virgin" and carries no holds; the code's own warning says GC may then reclaim blobs a held namespace still protects.
- That is a LIST authorizing destruction, which may be against decision-2 (open question: is a `gc/state` rebuild a cold, fenced LIST or a hot one? nothing in `CasGc.cpp:1463-1590` fences writers during it).
- Previously proposed fix: a write-once `gc/gen/<G>/sealed` alias that can be point-read; the pruned-pool false-virgin case needs a marker that survives pruning.
- A marker alone does not prove that a seal was adopted; the recovery design must prove adoption or refuse.
- New object kinds require a new format version with a compatibility path (decision-4).
- Provenance: BACKLOG/gc.md [REBUILD-SEAL-POINT-READ]; verified 2026-09-26 against aefe80eba98 (cas-gc-rebuild) and altinity/antalya-26.6.
- Related: u03 #rebuild-cannot-recover-undecodable-gc-state (same rebuild entry path).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A spec defines the marker, its format version and the read order for old pools without it
- [ ] #2 A test with an omitting LIST on a pruned pool refuses the rebuild or finds the true newest seal, never proceeds as virgin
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
First recorded: 2026-07-28 (c4e569f01ea, by 'REBUILD-SEAL-POINT-READ')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: Gc::newestFoldSealRef still exists (Gc/CasGc.cpp:1839, caller :4881); decision-2 trusts a cold recovery LIST after the writer is fenced and forbids hot LISTs, so whether the rebuild LIST is cold depends on CAS-144 (rebuild vs live writers). Changes: none. Links: depends in effect on CAS-144 (rebuild safety against live writers); related CAS-141/CAS-142 (rebuild entry path). Pointers stale: CasGc.cpp:1463-1590 moved; newestFoldSealRef now at :1839. Would settle it: outcome of CAS-144: if rebuild is fenced, decision-2 makes this task unnecessary (obsolete); if it runs with live writers, the task stands. Owner question: Is a GC REBUILD LIST cold (writers fenced, so decision-2 trusts it) or hot? Same question as CAS-144.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: M -> L (label updated). Estimate: 7.5–11.5 days.
Assessment: size M -> L, estimate 7.5–11.5 days (bucket more), complexity high, risk high, certainty high.
Recommendation: needs owner decision: Choose a versioned recovery authority or an explicit refusal and restore path for pools with lost state and no provable seal.
Finding: Total LIST omission can erase holds. A complete LIST can still choose an unadopted attempt.
Remaining work: Rewrite the success condition around the last *provably adopted* seal and a positive never-sealed witness. Short-term, refuse lost-state recovery when usable adoption evidence is unavailable, and document how to restore a trusted pointer/seal pair or recreate the pool. If automatic recovery is required, put a point-readable record outside the wholesale prune prefix.
Links: Coordinate CAS-141's corrupt-state entry, CAS-142's unique attempt allocation, CAS-144's writer interlock, CAS-386's adopted seal retention and CAS-506's offline rebuild design.
Owner questions: 1. For absent or unusable state with no trusted adoption evidence, is operator restore/recreation an acceptable recovery contract, or must upgraded pools support a versioned automatic recovery protocol?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-44
---

author: ga-review-20261122
created: 2026-11-22 10:34
---
GA review 2026-11-22: UNPROVEN for moving CAS from Experimental to GA (item Н6, gate G2: no GC state that cannot be repaired).
What a user meets: `gc/state` is lost and the LIST is incomplete: rebuild sets a baseline without holds and the next round deletes protected objects.
Trigger and evidence: Mechanism found by reading the code; data loss was not reproduced and not excluded.
Workaround today: None recorded.
This task's part: Lets GC rebuild find the newest fold seal by point read instead of a LIST. Other task of the item: CAS-376.
Needs: An experiment: a fixture with a truncated start of history and an open hold; delete `gc/state`, run rebuild, run a round.
---
<!-- COMMENTS:END -->
