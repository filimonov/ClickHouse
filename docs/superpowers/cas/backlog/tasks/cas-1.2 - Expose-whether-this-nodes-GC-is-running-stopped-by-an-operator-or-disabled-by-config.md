---
id: CAS-1.2
title: 'Show whether local garbage collection is running, stopped, or disabled'
status: To Do
assignee: []
created_date: '2026-08-04'
updated_date: '2026-12-26 13:28'
labels:
  - 'user-impact:high'
  - 'area:observability'
  - 'area:gc'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - 'origin:review'
  - 'impact:operability'
  - groomed-20261121
  - grooming-20261121-changed
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:do-now'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'estimate:2-3d'
  - 'ga-20261122:major'
milestone: m-7
dependencies: []
references:
  - src/Storages/System/StorageSystemContentAddressedMounts.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/ContentAddressedMetadataStorage.cpp
  - src/Interpreters/InterpreterSystemQuery.cpp
documentation:
  - docs/en/antalya/cas/operations/monitoring.md
parent_task_id: CAS-1
priority: medium
type: enhancement
ordinal: 3000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** An operator cannot tell from GC health whether this node is stopped, disabled, or following another leader. Garbage can accumulate unnoticed if no node runs GC.

**Example.** After `SYSTEM CAS GC STOP`, the local scheduler can show `is_leader = 0`, just like a follower.

**Goal.** Expose the local GC state and warn when it is stopped or disabled.

**Details.**
- `SYSTEM CAS GC STOP` is stop-in-place: `ContentAddressedMetadataStorage::gcStop` (`CA/ContentAddressedMetadataStorage.cpp:1127`)
keeps the scheduler, so a stopped node shows `is_leader = 0` exactly like a follower. The only trace is one `LOG_INFO`
in `InterpreterSystemQuery::contentAddressedGcStop` (`src/Interpreters/InterpreterSystemQuery.cpp:2681`).
With `gc_enabled=false` (`CA/ContentAddressedSettings.cpp:57`) no scheduler is built at all (`ContentAddressedMetadataStorage.cpp:946`)
and nothing ever says so; if no other node leads GC, the pool accumulates garbage silently.
Node-local, non-durable STOP is intended (same as `SYSTEM STOP MERGES`); the gap is observability only.
- Provenance: BACKLOG/operability-and-introspection.md#gc-health-zero-is-ambiguous item 2 and #gc-enabled-false-silent (user settings-policy direction); verified 2026-09-26 against aefe80eba98 (cas-gc-rebuild) and 0dbbd797792 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `system.cas_mounts` has a column on the local row that distinguishes running, stopped by `SYSTEM CAS GC STOP`, and disabled by `gc_enabled=false`
- [ ] #2 A per-disk asynchronous metric carries the same state so an alert can key on it
- [ ] #3 While GC is disabled or stopped, the server logs a rate-limited periodic warning naming the disk
- [ ] #4 A test drives STOP and START and checks the column value after each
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
First recorded: 2026-08-04 (967849c785b, by 'gc-enabled-false-silent')

Blocks CAS-289.3 (CAS Grafana dashboard v2): see docs/superpowers/specs/2026-09-30-cas-grafana-dashboards-design.md §8.

Expose the state through system.metrics (CurrentMetrics), not asynchronous metrics: the transition is exact and cheap (user decision 2026-09-30, same reasoning as CAS-289.4).

2026-12-23: code is on the local branch `fix/antalya-26.8/cas-backlog-tails` (b49b9be28731, fe5cbde73d5f). The server warns about disabled or stopped GC on a live disk. The state is in `system.cas_gc`, not in `system.cas_mounts`. A disabled GC has no asynchronous metric, so criterion 2 is open. The `CAS*` unit gate is green on 88cdde0aa2f3, release and ASan.

2026-12-26: the code is in `antalya-26.8` since 2026-12-24: PR 3188 (https://github.com/Altinity/ClickHouse/pull/3188), merge commit `a92b39a03c1f`. The task stays open for the part named in the note above.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:09
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: StorageSystemContentAddressedMounts.cpp:50-54 lists gc_fenced, is_leader, pending_reclaim, last_success_age_seconds and no running/stopped/disabled column; CasGcScheduler.h and ContentAddressedMetadataStorage.h gcStop keep the scheduler (stop-in-place). Changes: impact:operability. Pointers stale: CA/ path prefix means ContentAddressed/; ContentAddressedMetadataStorage.cpp:1090 and :909, InterpreterSystemQuery.cpp:2681 and ContentAddressedSettings.cpp:57 not rechecked. AC#2 says asynchronous m….
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 1.5–2 days.
Assessment: size S -> M, estimate 1.5–2 days (bucket 2-3d), complexity medium, risk low, certainty high.
Recommendation: do now: Expose the local background GC state and reconcile the metric contract before wiring the Grafana panel.
Finding: GC policy remains implicit. Exact CurrentMetrics are node-wide, so per-disk alerts need a disk-keyed surface.
Remaining work: Publish a cheap non-gated background-control snapshot in `ContentAddressedMetadataStorage`. Commit STOP after join and START after successful launch, retaining the last coherent state on failure. Define mounted read-only, unstarted/teardown and terminal cases explicitly, and keep leadership and lifecycle separate.
Links: Child of CAS-1. Unblocks the GC state panel in CAS-289.3, overlaps CAS-289.4's aggregate lifecycle pattern, and informs CAS-1.4 and CAS-4. A single stabilization commit is feasible after settling the metric contract.
Owner questions: 1. Does AC #2 require the per-disk alert series in addition to exact `CurrentMetrics` counts, or are node-wide counts plus SQL drilldown sufficient? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-1.2
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: MAJOR for moving CAS from Experimental to GA (item М1, gate G4: pool is operable and verifiable).
What a user meets: Operators cannot tell a stopped, a disabled and a blocked GC apart; the debt is counted in process memory and resets on restart; it is not visible which table holds deletes back.
Trigger and evidence: Reasoned from the study of the tasks; no observation is recorded for this item.
Workaround today: None recorded.
This task's part: Exposes whether this node's GC is running, stopped by an operator or disabled by config. Other tasks of the item: CAS-1, CAS-1.3, CAS-31, CAS-4, CAS-3.
Needs: Just the work.
---
<!-- COMMENTS:END -->
