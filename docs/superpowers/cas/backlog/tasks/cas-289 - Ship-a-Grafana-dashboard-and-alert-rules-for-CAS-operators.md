---
id: CAS-289
title: Provide CAS dashboards and alerts
status: Done
assignee: []
created_date: '2026-09-26'
updated_date: '2026-12-21 17:21'
labels:
  - 'user-impact:medium'
  - 'area:observability'
  - 'complexity:epic'
  - 'confidence:solid'
  - 'origin:otel-demo-audit'
  - 'origin:canary'
  - 'impact:operability'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'difficulty:high'
  - 'risk:medium'
  - 'estimate:2w'
  - '26.6:out-by-freeze'
milestone: m-0
dependencies: []
references:
  - src/Storages/System/StorageSystemDashboards.cpp
documentation:
  - docs/superpowers/reports/2026-09-25-otel-demo-cas-s3-budget-audit.md#f25
  - docs/en/antalya/cas/operations/monitoring.md
priority: high
type: feature
ordinal: 361000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Operators need a ready-made view of CAS health and actionable alerts.

**Example.** A lost lease needs an alert and a dashboard that explains the affected pool.

**Goal.** Ship a dashboard and alert rules with operator documentation.

**Details.**
- The first deployment blocks on monitoring and alerts (roadmap section 1).
  At filing, no dashboard existed in the repo; the only generic assets are `programs/server/dashboard.html` and `system.dashboards` (`src/Storages/System/StorageSystemDashboards.cpp`).
  Audit F25 lists the signals worth a panel from a week of canary data and the ones that mislead: lane wait and mutations per flush, GC stage flow (condemned, graduated, redeleted), LIST rate, the memory saw-tooth per GC round, mount renewals, conditional-write unresolved rate.
  It also names what not to use: `S3ReadRequestsErrors` counts the protocol's HEAD-before-PUT misses.
  The current workspace has assets under `utils/cas-grafana`; their delivery in `cas-pr1` needs verification.
  Two parts: the board and the alert rules. CAS-4 maps the alert signals onto existing surfaces.
- Provenance: umbrella-roadmap.md section 3 bullet 'Grafana dashboard'; filed 2026-09-26 (user decision).
  Related: CAS-4, CAS-2.
  Verified 2026-09-26 against c16a2589f56 (cas-gc-rebuild) and 8d62c314ec1 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [x] #1 A dashboard JSON and alert rules are in the repo and load in Grafana against the ClickHouse data source
- [x] #2 `operations/monitoring.md` links both and explains each panel and alert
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

Identifier trace: the earliest docs mention of `S3ReadRequestsErrors` is 2026-06-15 (6e28ecaaed5); the finding itself has no record before this migration, so the creation date stays 2026-09-26.

2026-12-18: PR 3133 (https://github.com/Altinity/ClickHouse/pull/3133, "Document typed CAS introspection; add dashboards and alerts") merged into `antalya-26.8` as merge commit `8d82ccf86e4c`. It ships `utils/cas-monitoring` (six Grafana dashboards in an SQL set and a Prometheus set, alert rules for the built-in endpoint and for the operator's exporter with `promtool` tests, fault scenarios) and the CAS operations docs for the typed introspection. Follow-up work not merged: branch `work/antalya-26.8/cas-monitoring-pool-statistics` (panels and rules for the pool statistics of PR 3144, fixes from two blind operator rounds). Not checked against this task: its acceptance criteria and subtasks one by one.

2026-12-21: closed. PR 3133 (8d82ccf86e4c) shipped utils/cas-monitoring with both dashboard sets and the alert rules; PR 3166 (e0cfa50765ca) added the pool statistics panels, rules and the docs sections in operations/monitoring.md. Open review comments on the dashboards (argMax over Nullable, generation per disk, a disk without statistics dropping out of a panel, extrapolate, pools aggregated together) go to the review follow-up, not to this task.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: cas-pr1 and master utils/ca-soak: find for grafana paths outside contrib finds no CAS dashboard JSON or alert rules (only unrelated docs); children CAS-289.1 to .6 carry the work. Changes: impact:operability. Links: epic over CAS-289.1, .2, .3, .4, .5, .6; consumes the CAS-4 mapping. Would settle it: Children's progress not checked; this epic closes only when 289.1-289.6 do..
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: v1 boards and an operator guide already exist in the tooling tree, and delivery, qualification and alerts remain open.
Size: XL (unchanged). Estimate: 5–8 d v1 plus signal work.
Assessment: size XL, estimate 5–8 d (bucket 2w), complexity high, risk low -> medium, certainty high.
Recommendation: rewrite the task: Track a deployable v1 for the chosen release and its alert pack as the rollout milestone, with v2 panels linked to their product signal work.
Finding: V1 boards exist in the tooling tree. Release-compatible import, a provisioned alert pack and fault proof are open.
Remaining work: Ship the CAS-289.1 query and documentation updates with a versioned import contract. Pin Grafana and the datasource in a soak profile under CAS-289.5, reuse the existing JSON generator and verifier, and qualify the dashboard against real healthy and faulted telemetry. Add checks for current schema, actual rendering, useful values, stale/missing data, multiple disks and cache-wrapper duplicates.
Links: CAS-289.1 and CAS-289.2 deliver boards and alert rules, with CAS-4 and CAS-1.1/.3 feeding the rules. CAS-289.5 should qualify the v1 assets and can share fault runs with CAS-289.2. CAS-289.3 consumes CAS-1.2/.3, CAS-134/135/299/11 and CAS-289.4/.6.
Owner questions: 1. Which product target should the published assets support: 26.8 intent release first (recommended), or release-specific bundles for both 26.6 and 26.8? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-289
---

author: freeze-26.6-20261122
created: 2026-11-22 10:08
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences).
Workaround: No defect that users hit.
Consequences: No published Grafana boards and alerts (feature).
Exposure: Operators.
Fix: 5-8 days per target.
Effect on this task: No 26.6 bundle; the boards target 26.8.
---
<!-- COMMENTS:END -->
