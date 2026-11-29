---
id: CAS-101
title: "Find what caused idle local disk growth"
status: To Do
assignee: []
created_date: '2026-07-18'
updated_date: '2026-11-22 01:00'
labels:
  - 'user-impact:none'
  - 'area:write-path'
  - 'risk:low'
  - 'confidence:speculative'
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
  - 'estimate:2-3d'
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/ContentAddressedTransaction.cpp
  - utils/ca-soak/scenarios/framework/sampler.py
priority: low
type: task
ordinal: 139000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** An idle-node run recorded local disk growth, but the measurement did not identify its source.

**Why.** The measured total rose from 1 to 21 MiB without user inserts.

**Goal.** Identify the growing files and whether CAS scratch is involved.

**Details.**
- Correction: the July metric counted generic `tmp` and `store`, not CAS scratch. The current sum also mixes scratch and other local bytes. Measure effective scratch paths, `store`, and `tmp` separately before, during and after an idle window. Capture file names, inodes, apparent and allocated bytes, missing-path and permission outcomes, log-table placement and bounded log-part events. `CAS-125` owns cleanup and admission; `CAS-102` owns sizing docs; `CAS-264` covers remote staging.
- Historical record, as originally reported; current corrections are above:

The full-scale campaign saw local scratch grow 1 -> 21 MiB over an idle window with no user inserts.
Scratch files are the local-staging spill of `CaContentWriteBuffer` and the inline-overflow spill (`R/ContentAddressedTransaction.cpp:956`, `:1008-1010`). Each is removed by its writer on success or failure, but nothing sweeps the directory at mount, so files of a crashed process stay forever. No other reader of `scratchPath()` exists on either branch.
The idle growth may instead be in-flight spills of system-log inserts, which S23 showed run constantly on an "idle" node.

Provenance: BACKLOG/performance.md#scale-findings [idle-scratch-debris]. Verified 2026-09-26 against dd0ed2f263a and 0dbbd797792.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Identify the growing files and their owners, including any spills that outlive their writes.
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
The mount-time sweep of orphaned scratch files moved to CAS-125, which carries the same acceptance criterion; this task keeps only the attribution.

First recorded: 2026-07-18 (b22798a24a3, by 'idle-scratch-debris')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: scratchPath() is still used only by the writers (ContentAddressedTransaction.cpp:1132,1183-1185); no sweep or attribution exists; task text records no attribution result. Changes: none. Links: mount-time sweep part lives in CAS-125 (same acceptance criterion); related CAS-264 (S3 staging debris). Pointers stale: R/ContentAddressedTransaction.cpp:956,:1008-1010 now ~:1132,:1183-1185. Would settle it: a measurement on an idle node showing whether the growth is in-flight system-log spills or files outliving their write.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: the cited series measured generic local table and temporary files, with no CAS scratch in the sample.
Size: S -> M (label updated). Estimate: 6–9 h + stand time.
Assessment: size S -> M, estimate 6–9 h (bucket 2-3d), complexity medium, risk low, certainty high.
Recommendation: rewrite the task: Recover or reproduce the local disk growth using separate directory and file-lifetime measurements before treating it as CAS staging growth.
Finding: The July metric counted only tmp and store. The current sum still mixes CAS scratch with generic local bytes.
Remaining work: Replace the attribution probe with separate per-node readings for effective CAS scratch paths, `store` and `tmp`, keeping names/inodes, apparent/allocated bytes, and typed missing-path or permission outcomes. Capture before, during and after a fresh idle window, with measured log-table disk placement and bounded log-part events, and resolve growth to identified files.
Links: CAS-96/97 can share bounded capture and a cold idle stand. CAS-125 owns local cleanup and admission, CAS-102 owns sizing docs, and CAS-264 is the remote staging counterpart.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-101
---
<!-- COMMENTS:END -->
