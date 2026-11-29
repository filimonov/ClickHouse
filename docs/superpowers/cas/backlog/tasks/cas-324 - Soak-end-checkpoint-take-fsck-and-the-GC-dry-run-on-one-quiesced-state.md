---
id: CAS-324
title: Make the final soak checkpoint compare a settled state
status: To Do
assignee: []
created_date: '2026-09-30 09:25'
updated_date: '2026-11-22 00:59'
labels:
  - 'user-impact:none'
  - 'area:testing'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:soak'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'estimate:2-3d'
dependencies: []
references:
  - docs/superpowers/reports/2026-09-30-soak-s11-dryrun-subset-red-rca.md
  - utils/ca-soak/scenarios/framework/checkpoint.py
priority: medium
type: bug
ordinal: 410000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Prevent false soak failures when cleanup and garbage collection change state between checks.

**Why.** A 2026-09-30 S11 run reported a mismatch even though the GC round deleted no blobs.

**Goal.** Wait for cleanup and settled GC, or report an inconclusive comparison.

**Details.**

The verdict `dryrun ⊆ deletable` fails by timing. The end checkpoint runs `fsck_detail` and then `cas-gc-dryrun` as two processes with no shared snapshot (`utils/ca-soak/scenarios/framework/checkpoint.py:76-84`), and the quiescence check does not cover the ReplicatedMergeTree cleanup thread.
Observed 2026-09-30, S11 `--scale ci`, seed 20260930, binary antalya-26.6 @61d24118251, 1 of 6 runs: the cleanup thread removed 3834 outdated parts one second after fsck started; a GC round then folded the removals and condemned 2965 blobs (deleted 0, graduated 0); the dry-run listed them while fsck had seen them reachable. Not a GC decision defect: the round deleted nothing. A sibling run missed the window by 10 s.
RCA with the timeline: `docs/superpowers/reports/2026-09-30-soak-s11-dryrun-subset-red-rca.md`.
Second harness race seen the same day: S46 failed at entry with 'a GC leader was identified: none' 16 s after the stack came up; the rerun passed. The scenario reads the leader once instead of waiting for one.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Before the final fsck and dry-run the checkpoint waits until outdated-part removal has finished and GC has settled (a round with no changed shards)
- [ ] #2 The verdict is INCONCLUSIVE, not FAIL, when the GC round number moved between fsck and the dry-run
- [ ] #3 Deterministic reproduction: stop the cleanup thread, run fsck, restart cleanup, run one GC round, run the dry-run; the checkpoint reports INCONCLUSIVE or waits
- [ ] #4 S46 waits for a GC leader with a deadline instead of reading it once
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
Third occurrence of the same race, 2026-09-30, S11 `--scale ci` with `cas_gc_interval_sec` = 300 (one round folds 44-60k edges): the leak verdict failed in 2 of 3 runs of one binary and 0 of 2 of another, with 9 and 63 unreachable `_manifests` left. In both failures a `RemovePart` batch of the writers' outdated-part cleanup landed 6-7 s after the last GC round had listed the ref stream and before the final fsck (21 parts -> 63 manifests, 3 parts -> 9); the 150-s drain deadline expired before another round. A live rerun passed the harness and then held 15,677 unreachable `_manifests` with 4,130 outdated parts still queued; forced rounds took it to 0 within 6 rounds and it stayed 0 for 33 more. So it is not a leak. Fix as in the first acceptance criterion: wait for zero outdated parts before the final rounds.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: utils/ca-soak/scenarios/framework/checkpoint.py (master tree) quiesces, settles fsck, forces GC, then runs final fsck + dry-run; no wait on outdated-part removal and no INCONCLUSIVE-on-round-moved (grep for outdated/round_number/INCONCLUSIVE empty). Changes: none. Pointers stale: soak harness is not in the cas-pr1 worktree; checked in the master tree. Would settle it: read s46_restart_under_gc.py:63 _gc_leader to see whether it already waits with a deadline (AC #4).
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 1.5–2.5 d.
Assessment: size S -> M, estimate 1.5–2.5 d (bucket 2-3d), complexity medium, risk low, certainty high.
Recommendation: schedule: Add a bounded cleanup and GC barrier to the common checkpoint, and fix S46's leader discovery separately.
Finding: Final scans still race inactive-part cleanup and GC adoption. S46 can reuse stale leader evidence.
Remaining work: After the final workload drain, poll inactive CAS parts including in-flight deletion across the checked pool and all replicas under one deadline. Preserve table filters for workload operations, and qualify whole-pool comparisons against all writers to that pool. Make missing node/part data an explicit verdict.
Links: Unblocks CAS-321.8 AC4. CAS-312 shares explicit checkpoint verdict propagation and CAS-316 shares post-restart settling. The S46 wait and freshness fix can land independently as a stabilization commit.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-324
---
<!-- COMMENTS:END -->
