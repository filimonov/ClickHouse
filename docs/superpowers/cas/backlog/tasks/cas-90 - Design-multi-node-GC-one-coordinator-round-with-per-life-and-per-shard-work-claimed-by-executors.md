---
id: CAS-90
title: "Design distributed GC work and resume after interruption"
status: To Do
assignee: []
created_date: '2026-07-13'
updated_date: '2026-11-22 01:00'
labels:
  - 'user-impact:none'
  - 'area:gc'
  - 'risk:high'
  - 'touches:protocol'
  - 'touches:on-s3-format'
  - 'confidence:plausible'
  - 'needs:spec'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'complexity:large'
  - 'difficulty:high'
  - 'estimate:more'
dependencies:
  - CAS-29.10
  - CAS-29.8
references:
  - CA/Gc/CasGc.cpp
  - CA/Gc/CasGcShardPlan.h
documentation:
  - >-
    docs/superpowers/specs/2026-09-25-cas-gc-rounds-in-minutes-design.md#multi-node-direction
priority: low
type: design
ordinal: 125000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Design one coordinated GC round with work shared across servers.

**Why.** A single worker and restarts can make large rounds take hours.

**Goal.** Specify claims, barriers, recovery, and compatible on-store objects.

**Details.**
- Attempt-scoped generations, the prerequisite, are done; the multi-worker claim and scheduler are not built.
Spec section 7 records the target: one leader as coordinator, one seal and one `gc/state` CAS; work units per life (probe,
intake into per-shard delta runs, cleanup), per blob-hash shard (reduce, graduation, redelete, outcomes, markers) and
coordinator-only (cut, lease, barriers, seal, prune, hand-off). Resume of an interrupted round is the same change: a
per-life completion marker in the attempt prefix is both the executor's done record and what lets a fresh attempt adopt
finished phases (two restarts during intake cost four hours each on otel.demo, 2026-09-25).
Claim and done markers are new object kinds: new format version and compatibility path (decision-4).

- Provenance: BACKLOG/gc.md [distributed gc_shards>1 parallel GC] (u01's pointer bullet merges here). Roadmap §2 'Multi-node GC (later)'.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A spec defines work units, claim and done objects, barriers, failure and resume semantics, reviewed to no MAJOR
- [ ] #2 The spec shows every stage A/B/C constraint of section 7 still holds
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
First recorded: 2026-07-13 (45a6c8ee2b6, by 'distributed gc_shards>1 parallel GC')

2026-11-11 from the CAS-29.8 adjudication (docs/superpowers/reports/2026-11-11-cas-29.8-ref-cleanup-licence-adjudication.md, Q3): the per-chunk cleanup licence is evaluable from durable state once the executor is handed the round's (`lease.owner`, `lease.seq`). Round eligibility is not: `suppress_destructive` (anomalies, carried holds, incomplete frontier) is computed in memory by the fold and is not in `CasFoldSeal`. The coordinator must issue cleanup work only for eligible rounds or carry the flag in the claim. Ordering: cleanup of a life runs after the round's `gc/state` CAS and after every pre-CAS protection walk that starts at the parent cursor.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:09
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: no multi-node, claim or executor spec in docs/superpowers/specs (only 2026-09-25-cas-gc-rounds-in-minutes-design.md, 6 'multi-node' mentions, and an unrelated mount-reclaim design); AC#1 spec does not exist. Changes: none. Links: Overlaps CAS-29.8 (2026-11-11 adjudication note on cleanup licence in claims).. Pointers stale: CA/ prefix means ContentAddressed/..
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: XL -> L (label updated). Estimate: 8–12 d for design.
Assessment: size XL -> L, estimate 8–12 d (bucket more), complexity high, risk high, certainty high.
Recommendation: schedule: Scope a reviewed design around resumable read-only intake first, then split the implementation and destructive delegation into gated follow-ups.
Finding: The round has attempt isolation, but intake shuffle is in memory. The two-replica test calls two reducers sequentially.
Remaining work: Write a design against intent GC, including a proof table for all seven constraints in section 7.
Links: CAS-29.10 supplies the shared deadline but needs its intake wording revised. CAS-29.8's licence shipped, with its ASan readout open. CAS-29.1 and CAS-29.6 supply independent discovery and cleanup planning.
Owner questions: 1. Should the first release stop at resumable read-only intake, or also include distributed pure reduce? 2. Should enablement require an exclusive pool upgrade, or must old binaries remain mountable in a strictly non-participating mode?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-90
---
<!-- COMMENTS:END -->
