---
id: CAS-39
title: "Speed up GC takeover after a clean stop"
status: To Do
assignee: []
created_date: '2026-08-21'
updated_date: '2026-11-22 01:00'
labels:
  - 'user-impact:low'
  - 'area:gc'
  - 'touches:protocol'
  - 'confidence:solid'
  - 'needs:decision'
  - 'origin:2031-triage'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:owner-decision'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:high'
  - 'risk:high'
  - 'estimate:2w'
milestone: m-8
dependencies: []
references:
  - CA/Gc/CasGcScheduler.h
  - CA/Gc/CasGc.cpp
documentation:
  - docs/superpowers/cas/umbrella-roadmap.md
priority: low
type: enhancement
ordinal: 49000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** After a clean stop, a peer waits before taking over garbage collection. Cleanup can miss a round.

**Example.** With default settings, the wait is about two 60-second heartbeat ticks.

**Goal.** Decide whether a safe lease release should let a peer take over sooner.

**Details.**
- `GcScheduler::stop` joins the workers and clears the in-process leader hint but leaves the durable `gc/state` lease untouched (`CA/Gc/CasGcScheduler.h:122-126`).
- A peer then waits about two heartbeat ticks (~2×`gc_interval_sec`, default 60 s) before stealing.
- No correctness risk.
- The roadmap's "Clean shutdown" item asks that a restart cost no lost GC round.
- Proposal: a "resign" write mirroring the mount side's farewell.
- A new protocol step: owner consult first.
- Provenance: BACKLOG/gc.md#gc-lease-not-released-on-clean-stop (2031-triage CAS-099); verified 2026-09-26 against aefe80eba98 (cas-gc-rebuild) and altinity/antalya-26.6.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The owner approves or rejects the resign write
- [ ] #2 If approved, a test shows a peer acquires the lease on its next round after a clean stop, and a crash still needs the observation window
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
First recorded: 2026-08-21 (e811b3d68f4, by 'CAS-099')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:09
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: grep for resign, farewell, releaseLease in Gc/ and ContentAddressedMetadataStorage.cpp finds only the mount-side farewell in Gc/CasOrphanManifestSweep.*; no gc/state resign on scheduler stop. Changes: none. Pointers stale: CA/ prefix means ContentAddressed/; CasGcScheduler.h:122-126 moved (stop comment now near :128).. Would settle it: body of GcScheduler::stop not read: confirm it does not write gc/state. Owner question: Approve a durable resign write to gc/state on clean GC stop (new protocol step, no correctness gain, saves about two heartbeats)?
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 4–6 days.
Assessment: size S -> M, estimate 4–6 days (bucket 2w), complexity high, risk medium -> high, certainty high.
Recommendation: needs owner decision: Decide whether faster peer takeover warrants a durable protocol transition and which stop modes should request it.
Finding: Stop leaves GC state intact. Rebuild give-back resets an attempt counter, so ordinary release needs a different contract.
Remaining work: If approved, define an explicit relinquished state with a preserved high-water sequence and a compatible activation rule. Assess mixed-version readers before emission and apply decision-4's version and compatibility path if changing the persisted contract. Add a bounded exact-owner/token replacement in `CasGc` that preserves every other state field. Serialize it after all workers and manual rounds are quiescent.
Links: CAS-147 overlaps graceful process shutdown and precedes any claim about the watchdog-driven restart path. Coordinate sequence allocation with CAS-142 and CAS-506. No hard dependency for deciding SQL-only scope. Unsuitable for a stabilization commit.
Owner questions: 1. Keep observation-based takeover, or approve a durable release? 2. If approved, enable it for graceful server shutdown only, or include `SYSTEM CAS GC STOP` and allow peers to collect during a local pause?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-39
---
<!-- COMMENTS:END -->
