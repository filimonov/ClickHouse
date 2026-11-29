---
id: CAS-372
title: Report lost GC leadership clearly and account for late artifacts
status: To Do
assignee: []
created_date: '2026-10-12 11:51'
updated_date: '2026-11-22 10:07'
labels:
  - 'user-impact:low'
  - 'area:gc'
  - 'confidence:plausible'
  - 'origin:noclock-audit'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:2-3d'
  - '26.6:out-by-freeze'
milestone: m-8
dependencies: []
references:
  - src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Gc/CasGc.cpp
  - docs/superpowers/cas/2026-10-12-late-request-audit/objects/gcctl.md
priority: medium
type: bug
ordinal: 466000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A former GC leader can report corruption or leave storage behind after a leadership change.

**Example.** A late object may arrive below the prune cursor and never be revisited.

**Goal.** Distinguish lost leadership from corruption and account for late objects.

**Details.**
- Review the other two late-commit cases as well.
- The audit judged the GC control plane store-safe, but identified four late-request cases.
- S8: a deposed leader may find that its successor pruned its parent seal. It throws `CORRUPTED_DATA` with `GC bookkeeping is corrupt … SYSTEM CAS GC REBUILD`. A one-off `gc_id` rebuild uses `allow_steal=false` and refuses while `gc/state` exists. The operator cannot act on that instruction.
- S9: late artifacts from a deposed leader may land in an already-pruned generation. The prune cursor moves only forward, and fsck does not check `gc/gen`, so these objects leak.
- S2: a round commit that the engine gave up on may land later. It skips handoff reclaim and manifest deletes, leaking until fsck.
- S17: the janitor cursor body has no counter. An ETag can repeat; the audit marked the consequence as leaks only.
- The proposed fix was ~60 lines: re-read the lease before the S8 exception and report that the leader was deposed. Sweep `gc/gen/<g>/` below `snap_pruned_through`, skipping generations referenced by the adopted seal, or add an fsck check.
- Details: `docs/superpowers/cas/2026-10-12-late-request-audit/objects/gcctl.md`. The audit examined base `d76b59f9295` (`altinity/antalya-26.6-20261008`) on 2026-10-12. Harm is inferred from code unless marked verified.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 deposed leader reports deposed, not corruption (gtest)
- [ ] #2 pruned-generation leftovers are swept or reported by fsck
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
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: cas-pr1 Gc/CasGc.cpp:3590 still throws CORRUPTED_DATA 'GC bookkeeping is corrupt' for a missing parent-seal entry with no lease re-read before it; no sweep of gc/gen below snap_pruned_through found (grep shows only the prune bookkeeping at :1344-1348). Changes: none. Links: overlaps CAS-496 (soak instance of the S8 deposed-leader false CORRUPTED_DATA, different throw site CasBlobInDegree.cpp openSourceEdgeRun); overlaps CAS-386 (prune vs adopted seal). Pointers stale: S8 throw site line not cited in the task. Would settle it: the exact S8 throw site in gcctl.md and whether a lease re-read guards it on current code.
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: the original S8 sites are guarded on this branch, a redundant seal read leaves a narrower race, and CAS-34 owns the open inventory.
Size: S -> M (label updated). Estimate: 6–9 h + CAS-34 inventory.
Assessment: size S -> M, estimate 6–9 h (bucket 2-3d), complexity medium, risk low -> medium, certainty high.
Recommendation: rewrite the task: Track the remaining regular-fold seal read race here and merge the below-cursor reporting criterion into CAS-34.
Finding: S8 is guarded at the original sites. A second fold seal GET can still use an empty parent. CAS-34 owns the inventory.
Remaining work: Use one validated adopted seal within `fold` for its summary, prior runs and discovery evidence. Require the same validated seal for the regular-round hand-off capture or pass the already validated same-attempt value through. Preserve failure on stable missing or malformed evidence and the existing state-movement handling for an actual read failure. Add a targeted `gtest_cas_gc_intents.cpp` barrier after the first fold seal observation.
Links: CAS-496 shares the shipped reducer fix. CAS-34 owns the advisory count, CAS-35 the future reclaimer, and CAS-386 the adopted-seal retention invariant. CAS-40 is the separate adopted carried-run reproduction.
Owner questions: 1. Port the shipped S8 state-version check and focused tests to 26.6 and the marker-based 26.8 line as needed, or limit this task to the intent branch?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-372
---

author: freeze-26.6-20261122
created: 2026-11-22 10:07
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences).
Workaround: None needed.
Consequences: A stale collector reports false corruption for evidence its successor pruned.
Exposure: GC leader changes.
Fix: 6-9 h on 26.8.
Effect on this task: The 26.6 port is dropped; the task continues for 26.8.
---
<!-- COMMENTS:END -->
