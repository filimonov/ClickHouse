---
id: CAS-94
title: Reduce restart time spent loading CAS log table parts
status: To Do
assignee: []
created_date: '2026-07-29'
updated_date: '2026-12-21 18:34'
labels:
  - 'user-impact:medium'
  - 'area:mounts'
  - 'complexity:medium'
  - 'risk:low'
  - 'confidence:plausible'
  - 'needs:measurement'
  - 'origin:soak'
  - 'origin:canary'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:do-now'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'estimate:2-3d'
milestone: m-0
dependencies: []
references:
  - 'https://github.com/Altinity/ClickHouse/issues/2439'
documentation:
  - docs/superpowers/reports/2026-09-25-otel-demo-cas-s3-budget-audit.md#f1
  - docs/en/antalya/cas/configuration.md
priority: medium
type: research
ordinal: 129000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Loading old system log parts can make a restart slow.

**Example.** A 6/40 soak restart took 178.9 s, including 138.1 s for outdated CAS log parts.

**Goal.** Measure the cost and reduce it or give operators a practical storage policy.

**Details.**
- A 6/40 soak restart took 178.9 s against a 180 s gate, 138.1 s of it reloading CAS log tables' Outdated parts.
- On otel.demo `system.*` tables are 86% of all parts (audit F1). Log tables stay on CAS on the stand by decision-6 and on the CI lanes by lane config, so the cost is real for any deployment that uses CAS as the default disk.
- Directions: TTL or partitioning of `cas_log`, bounded churn, lazy load of Outdated parts, and a docs recommendation of a local storage policy for `system.*` logs (roadmap §3 docs for operators).
- Provenance: BACKLOG/gc.md#ca-log-tables-restart-cost; also cited by operability-and-introspection.md and performance.md#standalone-write-scratch-manifest-cost.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A measurement splits restart time by table and part state on a soak or stand node
- [ ] #2 The operator docs recommend a storage policy for `system.*` logs with the measured cost as the argument
- [ ] #3 If a code change is chosen, restart time on the same specimen drops below 60 s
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
First recorded: 2026-07-29 (e614330d78f, by 'CA-LOG-TABLES-RESTART-COST')

2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): open. Evidence: No storage-policy recommendation for `system.*` logs under `docs/en/antalya/cas` (grep); no per-table restart split recorded beyond the T14 figure in the task. Left: AC1 split, AC2 doc, AC3 only if code. Priority high -> medium: the main defect is fixed or has a workaround.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:19
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: grep of docs/en/antalya/cas configuration.md and operations/*.md finds no recommendation of a storage policy for system log tables; no measurement recorded in the task. Changes: none. Would settle it: whether any restart-time split by table/part state exists in reports (AC1) or whether a code change landed.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: M (unchanged). Estimate: 2–3 d research/docs; 2–5 d if code.
Assessment: size M, estimate 2–3 d (bucket 2-3d), complexity medium, risk low, certainty high.
Recommendation: do now: Refresh the restart baseline and document local policies for production system logs before deciding whether a code change is warranted.
Finding: T14 took 40.8 s to listen and 138.1 s more to start user load. Log activity is counted, but the critical path is unproven.
Remaining work: AC #1 is partial. Repeat on a fixed current specimen with matching part counts, old and rotated logs, CAS policies, object-store load and lease settings. Capture graceful and hard restart separately, including mount time, listener readiness, first successful workload query, and background completion. Join per-table active/Outdated counts and spans with async-loader queuing and part I/O; account for overlapping spans and report the critical path.
Links: No hard prerequisite. Take the same startup trace for CAS-95/CAS-95.1 and annotate the CAS-83 removal path and the current lease default from CAS-297. CAS-95.3 is separate warm probing work. A measured docs change could be a stabilization commit.
Owner questions: 1. Does the under-60 s target include an unclean restart's mount observation, or is it a post-mount workload-readiness budget?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-94
---
<!-- COMMENTS:END -->
