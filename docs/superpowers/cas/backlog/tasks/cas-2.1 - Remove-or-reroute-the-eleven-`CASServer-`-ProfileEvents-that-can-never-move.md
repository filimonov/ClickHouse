---
id: CAS-2.1
title: Resolve unreachable CAS server request counters
status: Done
assignee: []
created_date: '2026-09-26'
updated_date: '2026-12-21 18:34'
labels:
  - 'user-impact:low'
  - 'area:observability'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:solid'
  - 'needs:decision'
  - 'origin:review'
  - 'origin:otel-demo-audit'
  - 'origin:canary'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:1d'
  - '26.6:out-by-freeze'
milestone: m-7
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Backend/CasInstrumentedBackend.cpp
  - src/Common/ProfileEvents.cpp
  - src/Disks/tests/gtest_cas_backend.cpp
documentation:
  - docs/superpowers/reports/2026-09-25-otel-demo-cas-s3-budget-audit.md
parent_task_id: CAS-2
priority: high
type: chore
ordinal: 7000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Eleven server request counters never record traffic. Their names suggest to operators that they measure server metadata activity.

**Example.** Requests under `gc/server-roots/` count as `CASGC*`, so `CASServer*` counters stay at zero.

**Goal.** Remove unreachable counters or deliberately route server traffic to them, with the dashboard impact documented.

**Details.**
- `classifyCasNs` (`CA/Backend/CasInstrumentedBackend.cpp:119-136`) now also classifies blob intents, but never returns Server. The
`Server` row of `cas_event_table` (`:109-112`) and its eleven documented events (`src/Common/ProfileEvents.cpp:886-896`)
are unreachable: the per-server control subtree lives under `<prefix>/gc/server-roots/<srid>/` and classifies as Gc,
deliberately since `44e41878ff0` (pinned by `src/Disks/tests/gtest_cas_backend.cpp:304-308`).
Option A: delete the row and the eleven events. Option B: classify `/gc/server-roots/` as `Server` before the `/gc/` rule,
which moves mount/lease/epoch traffic out of `CASGC*` and is dashboard-visible, so it needs a deliberate call.
Mount and lease activity stays observable meanwhile through `system.cas_log` and `system.cas_mounts`.
- Provenance: BACKLOG/operability-and-introspection.md#profileevents-surface-residuals (a); verified 2026-09-26 against aefe80eba98 (cas-gc-rebuild) and 0dbbd797792 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 No `CASServer*` event exists that the classifier cannot reach
- [ ] #2 The classifier gtest pins the chosen classification of `/gc/server-roots/` keys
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

Identifier trace: the earliest docs mention of `Server` is 2026-06-07 (e46642b3237); the finding itself has no record before this migration, so the creation date stays 2026-09-26.

2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): done. Evidence: `git grep "M(CASServer"` in `ProfileEvents.cpp`: 0. `classifyCasNs` and `CasNs::Server` gone (`CasInstrumentedBackend.cpp` no hit). Classification pinned: `gtest_cas_request_metrics.cpp:100-103` (`ServerRoot` for owner, epoch, mount, `serverRootsPrefix`). PR 3122.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:24
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: Backend/CasInstrumentedBackend.cpp:114 still has the Server row of cas_event_table and 11 CASServer* events remain in src/Common/ProfileEvents.cpp. Changes: none. Pointers stale: CasInstrumentedBackend.cpp:109-112 is now :114; ProfileEvents.cpp:886-896 not rechecked. Owner question: Option A (delete the Server row and the eleven events) or option B (classify /gc/server-roots/ as Server, moving mount traffic out of CASGC*)?
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 3–5 h + CI.
Assessment: size S, estimate 3–5 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Remove the unreachable family in one commit once the owner approves dropping its metric-log columns.
Finding: All 11 names are unreachable. Reclassifying server roots still leaves CASServerCompareSwap without a producer.
Remaining work: Choose A. Remove the `CasNs::Server` enumerator, decrement `CAS_NS_COUNT`, remove the matching row and externs in `CasInstrumentedBackend.cpp:56–66,114–117`, and sync the event registry and generated reference. Keep enum/row alignment for `Other` and `BlobIntent`.
Links: Child and acceptance dependency of CAS-2. CAS-289.1/CAS-289.5 consume existing class totals. CAS-3/CAS-4 own mount and GC incident signals. A is an independent stabilization commit after the schema decision.
Owner questions: 1. Approve A, dropping the eleven unused names and retaining GC attribution, or B, assigning the server-root subtree its own budget and migrating the dashboard? 2. If A, apply it on 26.8 and forward or both release lines?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-2.1
---

author: freeze-26.6-20261122
created: 2026-11-22 10:07
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences).
Workaround: No defect that users hit.
Consequences: Eleven profile events that never move.
Exposure: Operators reading `ProfileEvents`.
Fix: 3-5 h removal.
Effect on this task: 26.6 does not change; the task continues for 26.8.
---
<!-- COMMENTS:END -->
