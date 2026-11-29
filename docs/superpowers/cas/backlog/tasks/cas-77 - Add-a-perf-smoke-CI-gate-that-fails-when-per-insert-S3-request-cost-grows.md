---
id: CAS-77
title: "Track CAS object-store request costs in CI"
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-11-22 01:00'
labels:
  - 'user-impact:none'
  - 'area:ci'
  - 'area:testing'
  - 'complexity:medium'
  - 'risk:low'
  - 'confidence:plausible'
  - 'theme:parity'
  - 'impact:cost'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'estimate:2-3d'
dependencies:
  - CAS-17
references:
  - ci/defs/job_configs.py
priority: low
type: feature
ordinal: 102000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Add a CI gate for object-store requests per CAS operation.

**Why.** Separate measurements do not show a combined per-insert cost regression.

**Goal.** Track single inserts, wide inserts and quiet garbage collection rounds against a baseline.

**Details.**
- Each write-path cost was measured and accepted alone (`_ckpt` +4 round trips, O(namespaces) frontier probes per GC round, `HEAD`-before-`PUT` 44% of round requests), but the combined cost of one insert is not tracked as a number that can regress. The 1.59x stage-1 baseline predates `_ckpt`.
Proposed: a small lane (single insert, wide insert, quiet-GC-round request budget) run as a gate that flags "cost grew N% since the last baseline", counting S3 requests per operation rather than wall time.
- Provenance: BACKLOG/performance.md#perf-smoke-cost-regression-gate (source doc random/retrospection-archeology.md deleted by u22). Verified 2026-09-26 against 59494ebf366.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A CI job records S3 requests per operation for single insert, wide insert and a quiet GC round
- [ ] #2 The job fails when any figure exceeds its stored baseline by a configured percentage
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
First recorded: 2026-09-26 (93022c446eb, by 'perf-smoke-cost-regression-gate')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: cas-pr1: grep for a request-count perf gate in ci/, tests/integration/test_cas_* and utils/ca-soak finds only unrelated retry-budget fixtures; no per-insert request-cost job. Changes: removed non-label 'CAS-17'; label 'ci/defs/job_configs.py' moved to references; impact:cost. Would settle it: a check of ci/defs/job_configs.py for a job that records S3 requests per operation (not read).
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: M (unchanged). Estimate: 14–22 h.
Assessment: size M, estimate 14–22 h (bucket 2-3d), complexity medium, risk low, certainty high.
Recommendation: schedule: Add three isolated request budgets to required S3 integration coverage once the workload and counting unit are calibrated.
Finding: S41 reports insert budgets; CI lacks a comparator. Round-thread counters omit worker requests, and warm appends no longer write checkpoints.
Remaining work: Add a focused RustFS integration test on one isolated node and prefix in the existing required CI lane. Reuse S41's deterministic data pattern at smoke scale. Pin rows, streams, part count, staging mode, and warm namespace state. Use content fresh to the test pool. Stop background merges and scheduled GC, precondition the GC round to a completed quiet steady state, and require a successful round with the expected fixture shape.
Links: CAS-17 supplies the wide workload and fresh calibration. The harness can be drafted before the full staging/concurrency experiment finishes. CAS-18 can reuse the observed baseline.
Owner questions: 1. Should the gate use native RustFS with local staging as its only required baseline, or must remote staging have a separate required budget?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-77
---
<!-- COMMENTS:END -->
