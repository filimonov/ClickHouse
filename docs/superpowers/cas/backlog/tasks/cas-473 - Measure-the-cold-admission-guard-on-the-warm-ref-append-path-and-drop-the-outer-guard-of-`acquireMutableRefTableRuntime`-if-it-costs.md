---
id: CAS-473
title: Measure the extra guard on the ref append path
status: To Do
assignee: []
created_date: '2026-11-13 03:02'
updated_date: '2026-11-22 00:59'
labels:
  - 'user-impact:medium'
  - 'area:ref-ledger'
  - 'origin:review'
  - 'complexity:small'
  - 'risk:medium'
  - 'confidence:speculative'
  - 'impact:cost'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'estimate:1d'
dependencies: []
priority: medium
type: task
ordinal: 578000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Measure the cold-admission guard on the warm ref append path. Remove the outer guard only if a representative benchmark shows a cost.

**Why.** Extra locking and allocation may slow inserts and merges, but their cost is not measured.

**Goal.** Compare current code with a safe candidate under one and many writers. Keep the guard if there is no meaningful gain.

**Details.**
- The original count below describes the whole guard. The later B1 comparison attributed one additional queue lock to that commit; measure current code as well.
- The original review estimated that a warm append pays two more ref_queue_mutex holds, two more state_mutex holds, one heap string and two map lookups (ColdAdmission guard taken before namespaceLife). The outer guard can also refuse its own call when the fresh runtime is evicted between namespaceLife and the lookup (retryable). Proposed shape: no outer guard; after namespaceLife, return the resident runtime of the same life, else call namespaceLife again at most twice, then retry-later. First measure: many-writer append benchmark before and after commit B1 (ref_queue_mutex acquisitions or throughput). Change only with a measured cost. Source: whole-branch review of wave 1 of PR https://github.com/Altinity/ClickHouse/pull/2831, tmp/prbundle/wave1/final/umbrella-aggregate.md (U-09, V-03).
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: Pool/CasRefLedger.cpp:945-957 acquireMutableRefTableRuntime still takes beginColdAdmission before namespaceLife (outer guard present); no benchmark result recorded in the task. Changes: size unset -> small (S): one benchmark and a small change if the cost shows; risk set to medium; confidence set to speculative; impact:cost; type unset -> task: measure first, change only on a measured cost. Size: S.
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 4–8 h, +1–2 d if justified.
Assessment: size S, estimate 4–8 h (bucket 1d), complexity medium, risk medium, certainty high.
Recommendation: schedule: Measure guard cost on the current append path and consider removing the outer guard only if the improvement survives a representative workload.
Finding: B1 adds one queue lock versus its parent. Measure on current HEAD before replacing the outer guard with a pinned handle.
Remaining work: Measure B1 versus its parent for historical overhead and measure current HEAD against an otherwise identical local candidate to price the whole outer guard. Prewarm populated namespaces and measure acknowledged mutations per second, CPU per mutation, p50/p95 and lock acquisitions/wait, with one and many writers on one and many namespaces.
Links: CAS-428 shipped the bounded retirement record. CAS-474 overlaps terminal predicate cleanup. CAS-487 can reuse the timeline and batch measurements. No prerequisite patch.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-473
---
<!-- COMMENTS:END -->
