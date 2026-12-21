---
id: CAS-134
title: Show progress and account for time in GC rounds
status: To Do
assignee: []
created_date: '2026-07-02'
updated_date: '2026-12-21 18:34'
labels:
  - 'user-impact:medium'
  - 'area:observability'
  - 'area:gc'
  - 'complexity:medium'
  - 'confidence:solid'
  - 'origin:review'
  - 'origin:canary'
  - 'impact:operability'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:do-now'
  - 'deep-20261122:certainty-high'
  - 'difficulty:high'
  - 'risk:medium'
  - 'estimate:1w'
milestone: m-7
dependencies: []
references:
  - src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Gc/CasGc.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Gc/CasGcPhaseTimer.h
  - src/Storages/System/StorageSystemContentAddressedMounts.cpp
  - src/Interpreters/ContentAddressedGarbageCollectionLog.cpp
documentation:
  - >-
    docs/superpowers/specs/2026-09-25-cas-gc-rounds-in-minutes-design.md#c5-observability
  - docs/superpowers/reports/2026-09-25-otel-demo-cas-s3-budget-audit.md#f28
  - docs/en/antalya/cas/operations/monitoring.md
priority: low
type: enhancement
ordinal: 176000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** An operator cannot see the phase of a GC round while it runs.

**Example.** In otel.demo, round 1383 was lost after 2 h 38 min without a progress record.

**Goal.** Expose live progress and account for the full duration of each round.

**Details.**

Historical evidence and implementation context:

A wedged or slow round is visible only after the fact: `cas_gc_log` writes phase rows and the `Finish` row when they
end, and `system.cas_mounts` has `last_success_age_seconds` but no round-in-progress, current-phase or phase-start
column. On otel.demo rounds took up to 5 h, and round 1383 was lost after 2 h 38 min of intake and reduce with nothing
in the log (audit F17, F28).
Phase rows do not sum to `duration_ms` ("the round also does untimed bookkeeping between phases",
`src/Interpreters/ContentAddressedGarbageCollectionLog.cpp:64`); coverage was measured at 99.986%, and the remainder has no column.
Spec C5 adds `deadline_hit`/`carry_total` (CAS-29.10) and the audit an Info summary line
(gc-round-info-summary-line); neither shows a round while it runs.
CAS-4 excludes this item and maps the alert set; add the watchdog signal there once it exists.

Provenance: BACKLOG/gc.md#gc-observability [GC round progress observability] and [GC-FULL-TIME-ACCOUNTING] {#round-duration-alarm}. The source's 'name the orphan_sweep epilogue phase' is done (`orphan_sweep` is phase 18/18, CasGc.cpp:1192-1194); the unaccounted remainder is what is left. Verified 2026-09-26 against d4be7f7045a and 0dbbd797792.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `system.cas_mounts` (or a GC view) shows, for a round in flight, its number, current phase and the start time of round and phase
- [ ] #2 The `Finish` row carries `unaccounted_ms` = duration minus the phase sum, and a gtest keeps it under 1% of a synthetic round
- [ ] #3 A phase running longer than a configurable interval logs one progress line per interval with its phase metrics so far
- [ ] #4 A round that aborts inside the fold leaves a record naming the phase it aborted in (`GcFoldBegin` without `GcFoldEnd` is never the only trace)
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
First recorded: 2026-07-02 (c6ed3162fa0, by 'GC round progress observability')

Blocks CAS-289.3 (CAS Grafana dashboard v2): see docs/superpowers/specs/2026-09-30-cas-grafana-dashboards-design.md §8.

2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): partly done. Evidence: AC1 met: `system.cas_gc` has `gc_round_number`, `phase`, `round_start_time`, `phase_elapsed_microseconds`, `phase_work_done/total`. AC4 met: `PhaseFinish` row with `status = 'Failed'` names the phase (`cas_gc_log.md:83,260`). Left: AC2: no `unaccounted_ms`; `cas_gc_log.md:50` still says "untimed work". AC3: only ref intake logs progress, hard-coded 60 s (`CasGc.cpp:2988,4292`), no configurable interval, other phases silent. Priority high -> low: what is left is a measurement, a stand run, a test or diagnostics.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: cas-pr1 grep for unaccounted / current_phase / round_in_progress / phase_started in StorageSystemContentAddressedMounts.cpp and ContentAddressedGarbageCollectionLog.cpp finds nothing: no in-flight round columns, no unaccounted_ms. Changes: impact:operability. Links: blocks CAS-289.3 (task note). Would settle it: AC#3 (progress log line per interval) and AC#4 (abort record naming the phase) were not searched for..
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: M (unchanged). Estimate: 3.5–5 days + CI.
Assessment: size M, estimate 3.5–5 days (bucket 1w), complexity high, risk low -> medium, certainty high.
Recommendation: do now: Add a local progress snapshot and use the same phase boundaries for accounting, watchdog output and failure attribution.
Finding: Phase unwind rows exist. Live progress and timing totals are missing, and fold checks can throw between timers.
Remaining work: Publish a coherent process-local snapshot of attempt ID, trigger, tentative round when known, phase and start times, plus monotonic elapsed time. Update and clear it at round/phase boundaries under short synchronization independent of the round lock. A small local GC view can stay responsive without backend requests, and should identify disks and mounts explicitly. Keep this for regular manual/scheduled attempts.
Links: No hard prerequisite. Coordinate schema with CAS-1.2/CAS-291, deadline fields with CAS-29.10, and the watchdog recipe with CAS-4. CAS-289.3 consumes the live signal. CAS-135 improves event attribution independently.
Owner questions: 1. Should the live surface be a dedicated process-local view, or columns on `system.cas_mounts` with a separate guarantee that snapshot queries avoid backend I/O? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-134
---

author: Claude
created: 2026-11-24 20:18
---
Partly delivered in PR 2941, merged into antalya-26.8 on 2026-11-24 as 5d403850d26. Commit 0fcd9957ab8 logs `CAS GC ref intake planned` and `... progress` lines during the ref intake (the part of AC 3 for that phase). Commit bc069526de7 adds per-source read, wait and apply time to the `fold_ref_intake` row of `system.cas_gc_log`. Remains: AC 1 (round and phase in flight in a system table), AC 2 (`unaccounted_ms`), AC 4, and progress lines for the other phases.
---
<!-- COMMENTS:END -->
