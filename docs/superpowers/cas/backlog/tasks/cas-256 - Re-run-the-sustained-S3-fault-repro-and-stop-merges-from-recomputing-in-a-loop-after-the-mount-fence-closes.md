---
id: CAS-256
title: Stop repeated merges during a sustained object-store outage
status: To Do
assignee: []
created_date: '2026-08-04'
updated_date: '2026-12-21 18:34'
labels:
  - 'user-impact:medium'
  - 'area:replication'
  - 'confidence:plausible'
  - 'needs:repro'
  - 'origin:soak'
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
milestone: m-8
dependencies: []
references:
  - src/Storages/MergeTree/ReplicatedMergeMutateTaskBase.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Backend/CasRequests.cpp
  - utils/ca-soak/docker-compose-s3faultproxy.yml
priority: low
type: bug
ordinal: 321000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A store outage can make the same merge run repeatedly while CAS writes are paused.

**Example.** A 120 s fault run repeated merges 127–397 times.

**Goal.** Reproduce current behavior, pace retries if needed, and check recovery with fsck.

**Details.**
- A sustained S3 fault can correctly close the mount-lease fence. The original repro then saw one merge recomputed 239 times in a tight loop, because CAS reported the fence refusal as `ABORTED` and `ReplicatedMergeMutateTaskBase::executeStep` (`src/Storages/MergeTree/ReplicatedMergeMutateTaskBase.cpp:71-77`) treats `ABORTED` as "not an error" and saves nothing. Since `58578af0c6d` (2026-07-29) the lease-fence refusal is minted as `NETWORK_ERROR` by `throwCasTransientUnavailable` (`CA/Backend/CasRequests.cpp:105-117`, callers `CA/ContentAddressedMetadataStorage.cpp:1276`, `CA/Pool/CasMountRuntime.cpp:130`), which is saved and paced by the queue. Other CA `ABORTED` throws remain (`CA/Pool/CasPool.cpp:741`, `:766`, `CA/Pool/CasServerRoot.cpp:667`, `:1423`). The transient-blip half is fixed (S39: 50 pulses, no fence loss). Also owed: fsck to fixpoint after fence-loss recovery.
- Provenance: BACKLOG/replication.md [merge-progress-reset-mount-fence]; the ABORTED premise changed with 58578af0c6d. Verified 2026-09-26 against 8b87aa15d21 (cas-gc-rebuild) and 8d62c314ec1 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [x] #1 The repro on `utils/ca-soak/docker-compose-s3faultproxy.yml` reports how many times one merge is recomputed during a sustained fault
- [ ] #2 If it still loops, the refusal reaching the merge task gets a retry-later class with backoff, and the repro shows it
- [ ] #3 fsck after recovery reaches a fixpoint with `dangling = 0`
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
First recorded: 2026-08-04 (b4420fe512a, by 'merge-progress-reset-mount-fence')

2026-10-08: repro on the lease-series PR 8 branch (renewal until a definitive answer): no lease loss, no remount, same `writer_epoch` during a long `PUT` outage; a merge still restarted 14 times (~1/s) while writes were paused, with one error row in `part_log`. The pause refuses with a retryable error and MergeTree retries at once. The fix is merge pacing on a paused mount, not the renewal; count `MergePartsStart` in the repro.

Reviewer note (PR 8 review): the claim that the loop also runs on the base is unverified. On the base the pool leaves Live at about 14 s and refuses merges at entry; under PR 8 the pool stays Live through the pause, so a merge does its work and fails at commit — each retry is likely more expensive. Settle it by running the same repro on the base binary and counting MergePartsStart.

2026-10-08: the PR 8 replay (503 on mount PUTs for 35 s) showed merges restarting about once a second during the pause (admission closed, pool live). The comparison against base is still owed.

Reproduced 2026-10-18 (tmp/cas405/REPORT.md): the node cut off from the store for 120 s re-ran merges 127-397 times with NETWORK_ERROR (210); 264-397 with GC every 10 s, 22 with a 180 s lease. Part of the CAS-405 goal (disk that tolerates a temporary loss of connectivity).

2026-11-29: re-run the repro on the build of https://github.com/Altinity/ClickHouse/pull/2974 (head b5edc12cfc0, 2026-11-29) before working on this: shutdown and stops now cancel a running merge, a postponed replicated queue entry keeps num_tries unchanged while a stop holds, and the OOM canary cancels only current merges.

2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): cannot be judged without a run. Evidence: Retry class exists (`NETWORK_ERROR` via `throwCasTransientUnavailable`, 19 callers). Repro rerun owed on PR 2974 build; no result in repo. Left: Repro on 26.8 count of `MergePartsStart` per queue entry, then fsck fixpoint. Priority high -> low: what is left is a measurement, a stand run, a test or diagnostics.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: task note: reproduced 2026-10-18, 127-397 merge re-runs during a 120 s store cut-off; AC2 and AC3 unchecked. Changes: none. Links: overlaps CAS-405.1; part of the CAS-405 goal. Pointers stale: CasRequests.cpp:105-117, CasPool.cpp:741/766, CasServerRoot.cpp:667/1423 not re-checked. Would settle it: whether CAS-405.1 (pause busy-loop) or later commits changed the loop on the current branch.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: the retry class and per-entry backoff already exist, and the October totals count failures across entries and phases, including fetches.
Size: S -> M (label updated). Estimate: 1–2 days repro, +1–2 days if fix.
Assessment: size S -> M, estimate 1–2 days (bucket 2-3d), complexity medium, risk low -> medium, certainty high.
Recommendation: rewrite the task: Reproduce expensive retries on one identified merge entry on current code and use the result to choose whether it needs an early admission check.
Finding: Backoff exists. October’s 397 failures included fetches and multiple entries; current per-merge work and fsck convergence are open.
Remaining work: First extend the stand readout to bind one queue znode to its target part, source parts and replica, and record timed attempts, postponements, `MergePartsStart`, inner merge work and the actual throw stack. Seed the sources locally and pin work to the affected replica for the main control. Run a mount-PUT-only pause with no peer fencing and a separate isolated 120 s outage with peer GC able to fence. Include healthy and recovery controls.
Links: CAS-405 shares the fault stand and recovery goal.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-256
---
<!-- COMMENTS:END -->
