---
id: CAS-380
title: >-
  Latch the mount fault before publishing a ref lane as `Faulted` after wedge
  resolution
status: To Do
assignee: []
created_date: '2026-10-12 11:52'
updated_date: '2026-11-22 01:01'
labels:
  - 'area:ref-ledger'
  - 'area:mounts'
  - 'confidence:solid'
  - 'risk:medium'
  - 'origin:noclock-audit'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'estimate:2-3d'
milestone: m-8
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasRefLedger.cpp
  - docs/superpowers/cas/2026-10-12-late-request-audit/atomicity/w2-ref.md
priority: low
type: bug
ordinal: 474000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
On the lease-series tip `3b4037ae265` wedge resolution publishes `Faulted`, releases `state_mutex`, then latches the mount fault. Another table can certify or admit in that interval. `CaRefLaneCore:FaultHasExit` is atomic and masks it. Reorder: latch first, then publish. docs/superpowers/cas/2026-10-12-late-request-audit/atomicity/w2-ref.md (finding 3). Found by the codex model-atomicity audit (wave 2) on 2026-10-12; code steps verified by codex, harm as marked.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 model splits publish and latch and fails on the current order
- [ ] #2 code latches before publishing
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
2026-10-13 recheck on 2a034cdb374 (docs/superpowers/cas/2026-10-12-late-request-audit/atomicity/wave2-recheck-release-line.md): same order at three sites (resolveWedgeOnce, two in commitRefChunk); no harm found (a concurrent Yes is unordered against the observation anyway). Fix is cheap: call nothrow `tripMountLost` before each `Faulted` store. Priority can drop to Low.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:19
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: CasRefLedger.cpp:2749 stores Faulted, then :2864-2870 logs and calls on_impossible_interference after; same order at 4344-4346 and 4380-4382. Changes: priority medium -> low: 2026-10-13 recheck in the task found no harm (a concurrent Yes is unordered against the observation); fix is cheap. Links: status of AC1 model split not checked.
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 1.5–2.5 d.
Assessment: size S -> M, estimate 1.5–2.5 d (bucket 2-3d), complexity medium, risk medium, certainty high.
Recommendation: stabilization PR: Close the local fence before publishing mount-wide lane faults and pin that order in the model and gtests.
Finding: Four mount-wide faults publish before latching. An unclassifiable occupant faults only its lane by design.
Remaining work: Split the allocation-free, lock-safe latch from reporting in `CasRefLedger`, `Pool` and `CasMountRuntime`. Latch only after validating that the decision still belongs to this mount generation, before each of the four mount-wide `Faulted` publications. Preserve terminal-intent handling, one generation invalidation per trip and loss accounting.
Links: CAS-150 overlaps operational loss accounting, CAS-381 overlaps ordering around fence re-arm, and CAS-68 consumes the lane state for observability. No prerequisite. The four mount-wide fault paths and their regressions fit one stabilization commit.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-380
---
<!-- COMMENTS:END -->
