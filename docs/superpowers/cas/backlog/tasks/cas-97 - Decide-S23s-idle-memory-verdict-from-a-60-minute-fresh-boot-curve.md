---
id: CAS-97
title: Measure idle memory after a fresh boot
status: To Do
assignee: []
created_date: '2026-08-31'
updated_date: '2026-11-22 01:00'
labels:
  - 'user-impact:none'
  - 'area:soak'
  - 'risk:low'
  - 'confidence:plausible'
  - 'needs:measurement'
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
dependencies:
  - CAS-96
references:
  - utils/ca-soak/scenarios/cards/s23_s27_misc.py
  - utils/ca-soak/configs/profiling.xml
  - utils/ca-soak/configs/memory.xml
priority: low
type: research
ordinal: 135000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Measure idle memory after a fresh boot for at least 60 minutes.

**Why.** A shorter probe cannot tell whether the initial memory growth stops or continues.

**Goal.** Classify the curve and make the S23 verdict reflect the cause.

**Details.**
- On 2026-08-31, S23 at `--scale full` failed "memory flat over idle window" on an empty pool. RSS rose from 677 to 1,178 MB on `ch1`; `mem_tracking` rose from 337 to 666 MB.
- Eleven GC rounds deleted nothing.
- A second 15-minute probe began at 1,102 MB after a write workload.
- It grew by 19 MB within a +-80 MB oscillation.
- Background allocations included about 1,055 inserts into eight system-log tables, or about 176 MB/hour.
- The rig's 10 ms query profiler and memory sampling partly caused these inserts.
- No CAS frame was in the top.
- Both runs reached the same plateau by different routes.
- The fresh-boot climb may or may not stop there.
- Do not call it a leak or warm-up based on the 15-minute probe.
- The verdict still requires `MemoryTracking` growth <= 64 MiB in `utils/ca-soak/scenarios/cards/s23_s27_misc.py:214-231`.
- Provenance: `BACKLOG/performance.md#s23-idle-rss-growth` (alias `s23-idle-baseline-measures-telemetry`).
- Items 1-2 were done in `427f30ec27c`.
- Verified 2026-09-26 against `dd0ed2f263a`.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A fresh-boot idle run of at least 60 minutes records RSS and `MemoryTracking` per minute, and the curve is attached to the run
- [ ] #2 The result is classified as plateau or continued growth; growth comes with the owning `Memory` stacks from the idle window
- [ ] #3 S23's verdict either accounts for system-log churn or quiets the profilers during the idle window, and a rerun passes or fails for the classified reason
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
First recorded: 2026-08-31 (b34ad0c9597, by 's23-idle-baseline-measures-telemetry')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: s23_s27_misc.py:~230 still gates on MemoryTracking; no 60-minute fresh-boot curve or reclassification recorded in the task. Changes: none. Would settle it: the 60-minute fresh-boot run itself.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 9–15 h + stand time.
Assessment: size S -> M, estimate 9–15 h (bucket 2-3d), complexity medium, risk low, certainty high.
Recommendation: schedule: Run the cold two-node baseline and a matched quiet-profiler control once S23 can archive idle-only evidence.
Finding: A 3600 s history label is not a 60-minute curve. The card still compares two endpoints using a 64 MiB threshold.
Remaining work: Keep the first healthy sample and uptime, record at least 60 actual elapsed minutes at minute resolution per node, and label boot identity, topology, profiler settings, GC outcomes and gaps in the attached series. Use the historical two-node topology and identical explicit-GC cadence for the first comparison. Repeat from fresh boot with the CPU/Real query profilers quiet and the global allocation trace retained.
Links: CAS-96 precedes attribution. CAS-309 covers topology and request rates separately. CAS-101 shares an old idle artifact but studies local disk space. Harness research and a follow-up verdict change, outside product stabilization.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-97
---
<!-- COMMENTS:END -->
