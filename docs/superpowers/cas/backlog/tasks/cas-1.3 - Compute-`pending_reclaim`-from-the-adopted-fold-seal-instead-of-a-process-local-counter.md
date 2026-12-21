---
id: CAS-1.3
title: Show a durable garbage collection backlog after restart
status: Done
assignee: []
created_date: '2026-09-26'
updated_date: '2026-12-21 18:34'
labels:
  - 'user-impact:high'
  - 'area:observability'
  - 'area:gc'
  - 'complexity:medium'
  - 'confidence:solid'
  - 'needs:spec'
  - 'origin:2031-triage'
  - 'origin:otel-demo-audit'
  - 'origin:canary'
  - 'impact:operability'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:1w'
  - 'ga-20261122:major'
milestone: m-7
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Gc/CasGcScheduler.cpp
  - src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Gc/CasGc.h
  - src/Storages/System/StorageSystemContentAddressedMounts.cpp
documentation:
  - docs/superpowers/specs/2026-09-25-cas-gc-rounds-in-minutes-design.md
  - docs/superpowers/reports/2026-09-25-otel-demo-cas-s3-budget-audit.md
parent_task_id: CAS-1
priority: high
type: bug
ordinal: 4000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** The garbage collection backlog is a process-local estimate that can drift and reset. Operators cannot reliably tell if cleanup is keeping up.

**Example.** After a restart, audit F13 measured `pending_reclaim` at -388,242 on `otel.demo`.

**Goal.** Report a verified backlog from the adopted fold seal, including across restarts and leaders.

**Details.**
- `CondemnedSummary::condemned_total` counts the whole outstanding pipeline, including standing intents. Subtracting deleted bodies undercounts that pipeline. Decide whether this or bodies awaiting deletion is the intended gauge.
- `pending_reclaim` accumulates `condemned - bodies_deleted` per process (`CA/Gc/CasGcScheduler.cpp:327-329`; previously described as `condemned - redeleted` at :248). Entries that leave as
`spared` or `replaced` (`CA/Gc/CasGc.h:160-161`) are never subtracted, so it drifts upward on a healthy pool; after a
restart the new process deletes a backlog it never condemned, and audit F13 measured -388,242 on otel.demo.
It is the only backlog number an operator has. The earlier spec `#c5-observability` proposed computing it from the adopted seal's
`CondemnedSummary` and leaves open where those totals reach `cas_mounts` without a new read. The authoritative per-round
gauges `pending_candidates`/`pending_condemned`/`pending_retired` (`CA/Gc/CasGc.h:177-179`) are rendered only by
`SYSTEM CAS GC RUN` (`src/Interpreters/InterpreterSystemQuery.cpp:2380-2382`).
Audit F25 observed that `CASGCRetiredCondemned - CASGCRetiredRedeleted` did not go negative on that stand and suggested it as an interim dashboard line. It is not a durable backlog gauge.
If the spec-C5 work is imported as its own task, merge this subtask into it.
- Provenance: BACKLOG/operability-and-introspection.md#gc-health-zero-is-ambiguous item 3; implements spec #c5-observability bullet 3; verified 2026-09-26 against aefe80eba98 (cas-gc-rebuild) and 0dbbd797792 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `system.cas_mounts.pending_reclaim` and `CASGCPendingReclaim_<disk>` equal the approved adopted-seal backlog definition, including all relevant row stages
- [ ] #2 The value is unchanged across a server restart with no GC round in between
- [ ] #3 The value never goes negative, and a test covers the restart case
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
First recorded: 2026-09-26 (filed during the Backlog.md migration; no earlier trace in docs/superpowers history)

Identifier trace: the earliest docs mention of `spared` is 2026-06-02 (c0a7046a3a7); the finding itself has no record before this migration, so the creation date stays 2026-09-26.

Blocks CAS-289.3 (CAS Grafana dashboard v2): see docs/superpowers/specs/2026-09-30-cas-grafana-dashboards-design.md §8.

2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): no longer relevant. Evidence: `pending_reclaim` and `CASGCPendingReclaim_<disk>` removed (`migration.md:376,534`). Replaced by pool statistics written by the GC leader with each fold: `system.cas_gc.blobs_condemned`, `CASPoolBlobsCondemned_<disk>`, `statistics_generation` (`monitoring.md:361-407`). PR 3144. Left: Nothing for the old gauge. After a restart the value shows again once the server reads the leader's object (one GC tick), not instantly. Closed as not relevant: the field this task asks to recompute no longer exists.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:24
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: Gc/CasGcScheduler.cpp:319 pending_reclaim.fetch_add and :548 h.pending_reclaim = pending_reclaim.load: still a process-local atomic counter. Changes: impact:operability. Pointers stale: CasGcScheduler.cpp:248 is now :319.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged: both consumers still read the same process-local delta counter.
Size: M (unchanged). Estimate: 3–4 days.
Assessment: size M, estimate 3–4 days (bucket 1w), complexity medium, risk low -> medium, certainty high.
Recommendation: schedule: Fix the shared gauge before wiring the Grafana absolute-backlog panel, and make its seal and availability semantics explicit.
Finding: Both surfaces integrate local deltas. The adopted seal already counts all outstanding rows per shard.
Remaining work: Update AC1 and C5 to use the sum of `condemned_total` for the entire outstanding pipeline. Replace the delta with an optional observation scoped to one pool/disk, carrying the adopted generation/attempt and checked count. Seed it during mount/scheduler startup before the first round, reading exact `gc/state` and the seal it names. Reuse the incoming state on GC ticks and read the exact seal only for an unseen adoption, including on followers.
Links: Implements CAS-29 C5's gauge item and CAS-1's child requirement, and unblocks the backlog panel in CAS-289.3. Coordinate scope and docs with CAS-1.2 and schema work in CAS-291. No dependency blocks implementation.
Owner questions: 1. Confirm that `pending_reclaim` should count the whole sealed pipeline including standing intent cleanup, or should it count bodies still awaiting deletion only (which needs a separate source)? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-1.3
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: MAJOR for moving CAS from Experimental to GA (item М1, gate G4: pool is operable and verifiable).
What a user meets: Operators cannot tell a stopped, a disabled and a blocked GC apart; the debt is counted in process memory and resets on restart; it is not visible which table holds deletes back.
Trigger and evidence: Reasoned from the study of the tasks; no observation is recorded for this item.
Workaround today: None recorded.
This task's part: Computes `pending_reclaim` from the adopted fold seal instead of a process-local counter. Other tasks of the item: CAS-1, CAS-1.2, CAS-31, CAS-4, CAS-3.
Needs: Just the work.
---
<!-- COMMENTS:END -->
