---
id: CAS-155
title: 'Open CAS disks in parallel after a hard restart'
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-11-22 10:33'
labels:
  - 'user-impact:medium'
  - 'area:mounts'
  - 'area:upstream'
  - 'complexity:medium'
  - 'risk:medium'
  - 'touches:upstream-code'
  - 'confidence:solid'
  - 'needs:spec'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'difficulty:high'
  - 'estimate:2w'
  - 'ga-20261122:major'
milestone: m-8
dependencies: []
references:
  - src/Disks/DiskSelector.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasPool.cpp
priority: low
type: enhancement
ordinal: 198000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** After a hard restart, several CAS disks can wait for their old leases one after another. This delays server startup.

**Example.** Each disk can wait about 43 s with the current defaults before it reclaims a slot. Two disks can therefore wait in sequence.

**Goal.** Open independent CAS pools concurrently while preserving startup errors and disk dependencies.

**Details.**
- A token-stability observation takes about TTL + TTL/20 + poll. It blocks the startup thread while earlier disks' leases age. Renewers start eagerly for each disk; stacked startup latency is the demonstrated concern.
- The original trace was `DiskSelector::initialize` -> `disk->startup()` -> `Pool::open` (`src/Disks/DiskSelector.cpp:106-125`). The current selector creates configured disks serially at `DiskSelector.cpp:118-123`.
- Ordinary restarts no longer trigger the observation after the farewell-window fix. A hard kill of a server with several CAS disks still can.
- One direction is to run `Pool::open` per disk on a background task and collect futures after the disk loop. Changes to `DiskSelector` need an upstream-coupling decision and a spec.
- Provenance: `BACKLOG/mounts-and-lifecycle.md#mount-protocols-serial-startup`. Verified 2026-09-26 against `b1c34d03479` (`cas-gc-rebuild`) and `0dbbd797792` (`altinity/antalya-26.6`).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 An integration test hard-kills a server with two CAS disks and both remount without either lease expiring
- [ ] #2 Disk startup failures still surface as they do today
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
First recorded: 2026-09-26 (43b3a043935, by 'mount-protocols-serial-startup')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: task text only plus DiskSelector.cpp startup loop still serial per task 355 timings; no async/ThreadPool found in DiskSelector.cpp:100-130. Changes: none. Links: Extended by CAS-355 (option b: lazy mounts too). Would settle it: direct read of DiskSelector::initialize showing the serial disk->startup loop on the 26.8 branch.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: M (unchanged). Estimate: 4–6 d.
Assessment: size M, estimate 4–6 d (bucket 2w), complexity high, risk medium, certainty high.
Recommendation: schedule: Overlap independent configured CAS opens to reduce hard-restart latency while preserving dependency order, startup errors and teardown.
Finding: Configured opens still serialize on both lines. Existing renewers make stacked restart latency the primary demonstrated issue.
Remaining work: Write the startup design around bounded, joined work for configured server CAS backings. A small selector/factory handoff can launch eligible map-independent direct CAS creators on owned config/context and a safe map snapshot. Keep validation, wrapper dependencies, duplicate/prefix checks and publication in the selector's ordered path.
Links: CAS-392 shipped parallel custom opens and supplies a fixture pattern. CAS-437 supplies the shared access probe guard on 26.8. CAS-355 uses this change for configured restart qualification. CAS-483 addresses a separate way to reduce a single wait.
Owner questions: 1. Where should the startup scheduling change live: a minimal CAS-only hook in the fork, or a generic dependency-aware scheduling proposal upstream? Prefer the former for this scoped change.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-155
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: MAJOR for moving CAS from Experimental to GA (item М13, gate G6: writes survive storage stalls).
What a user meets: Moves inside CAS hold the parts lock (on 26.8: 7 s of waiting instead of 150 s). After a hard restart the disks wait for their leases one after another, about 43 s per disk.
Trigger and evidence: Issue #2772 for the moves.
Workaround today: None recorded.
This task's part: Opens the pools of several CAS disks in parallel at startup so one disk's wait does not age the others' leases; 4-6 d. Other tasks of the item: CAS-429, CAS-355.
Needs: The work.
---
<!-- COMMENTS:END -->
