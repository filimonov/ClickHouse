---
id: CAS-4
title: Document usable garbage collection alerts and fill signal gaps
status: Done
assignee: []
created_date: '2026-08-04'
updated_date: '2026-12-26 13:28'
labels:
  - 'user-impact:high'
  - 'area:observability'
  - 'area:gc'
  - 'complexity:medium'
  - 'confidence:plausible'
  - 'needs:decision'
  - 'origin:review'
  - 'origin:otel-demo-audit'
  - 'origin:canary'
  - 'impact:operability'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:2-3d'
  - 'ga-20261122:major'
milestone: m-7
dependencies:
  - CAS-1
references:
  - src/Interpreters/ContentAddressedGarbageCollectionLog.h
  - docs/superpowers/cas/BACKLOG/gc.md
documentation:
  - docs/superpowers/reports/2026-09-25-otel-demo-cas-s3-budget-audit.md
  - docs/superpowers/cas/umbrella-roadmap.md
  - docs/en/antalya/cas/operations/monitoring.md
priority: low
type: task
ordinal: 10000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Map each proposed garbage collection alert to the signals already available. Add only signals required by approved alerts that are missing.

**Why.** Operators need actionable alerts for stalled cleanup and storage errors. Existing metrics and logs overlap, but their limits are not collected in one recipe.

**Goal.** Publish an alert mapping with clear handling for missing data, resets, and disabled GC. Test any new signals.

**Details.**
- `operations/monitoring.md` has a `CasGcStale` example, but no complete mapping for the proposed set. CAS-1.2 and CAS-1.3 cover scheduler state and durable backlog; CAS-289.2 owns alert rules.
- Strict S3 5xx alerting needs status-labeled telemetry; choose an external source or add server export. Distinguish final unsettled writes from individual ambiguous attempts.
- Candidate GC signals filed 2026-08-04: heartbeat lag, B170 event classes, retired-list age, and an invariant alert.
Much may already be covered by `system.cas_gc_log`, `system.cas_mounts` and the `CASGC*` metrics; no GC-log column
was added since (`src/Interpreters/ContentAddressedGarbageCollectionLog.h:38-49`). Audit F25 now lists which signals are
worth a dashboard row and which are useless, and roadmap §3 names the alert set (lease lost, renewal retries, GC round
age, backlog growth, conditional-write unresolved rate, S3 5xx; not `S3ReadRequestsErrors`).
Do the overlap check first; only the fields no existing surface can answer are the real ask.
Round-duration watchdog and fold-window events are tracked separately in `gc.md` ("GC round progress observability").
- Provenance: BACKLOG/operability-and-introspection.md#gc-observability-field-list (2026-08-04 orphan triage); verified 2026-09-26 against aefe80eba98 (cas-gc-rebuild) and 0dbbd797792 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A table maps each candidate signal and each roadmap alert to an existing column, metric or event, or marks it uncovered
- [ ] #2 Every uncovered signal that an alert needs is added, with a test that makes it move
- [ ] #3 The mapping is published in `operations/monitoring.md` as the alert recipe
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
First recorded: 2026-08-04 (f08734d17df, by 'gc-observability-field-list')

2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): partly done. Evidence: `docs/en/antalya/cas/operations/monitoring.md:705-770` alert tables; `utils/cas-monitoring/alerts/cas-alerts-prometheus.yml` has all six roadmap alerts: lease and renewal (`CasMountLeaseTrouble`, `CasMountsFencedByGC`), round age (`CasGcSuccessStale`, `CasGcRoundSlow`), backlog (`CasNamespaceBacklogGrowing`, `CasGarbageShareHigh`, `CasOldestGarbageAgeHigh`), unresolved writes (`CasRequestGaveUp`), 5xx (`CasStoreErrorRatioHigh`); promtool tests in `alerts/tests`; PRs 3133, 3166, 3144. Left: AC1: no table that maps each of the four candidate signals (heartbeat lag, B170 event classes, retired-list age, invariant alert) to a surface or marks it uncovered; AC2 for those. Priority high -> low: what is left is a measurement, a stand run, a test or diagnostics.

Owner decision 2026-12-23: the integrity events get alert rules: `CasBlobMissing` and `CasIntegrityEvent`. `CASRefCheckpointNotAdvanced` and `CASRefRollbackBestEffortDropFailed` get none, because ordinary store failures raise them.

2026-12-23: the alert rules for a missing blob and for integrity events are in commit `839006765b2f` of https://github.com/Altinity/ClickHouse/pull/3188. The scenario `CasBlobMissing` fired in 7 s and cleared after 600 s. Set Done after merge.

2026-12-26: the code is in `antalya-26.8` since 2026-12-24: PR 3188 (https://github.com/Altinity/ClickHouse/pull/3188), merge commit `a92b39a03c1f`.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:19
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: cas-pr1 docs/en/antalya/cas/operations/monitoring.md has sections system-tables, key-metrics, mount counters, gc-health and one CasGcStale alert (line 213), but no table mapping each roadmap alert to a surface or marking it uncovered (AC#1, AC#3 open). Changes: impact:operability. Links: CAS-289.2 consumes this mapping. Would settle it: Not checked which of the roadmap alerts (lease lost, renewal retries, round age, backlog growth, conditional-write unresolved rate, S3 5xx) already have a surface; that is the overlap check the task …. Owner question: Which GC alert signals does the operator set require beyond the CasGcStale example, and may uncovered ones get new columns or counters?
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: M (unchanged). Estimate: 2–3 days after CAS-1.
Assessment: size M, estimate 2–3 days (bucket 2-3d), complexity medium, risk low -> medium, certainty high.
Recommendation: schedule: Publish the alert mapping first, then add only approved observations that the existing telemetry cannot support.
Finding: Most alerts have surfaces. Durable backlog is open. Attempt ambiguity includes lost preconditions, and strict 5xx needs status data.
Remaining work: Put the mapping in `operations/monitoring.md` with per-pool/disk or per-process grain, no-data and disabled handling, restart/reset handling, window and action. Let CAS-1.2/1.3 supply the scheduler state and durable backlog, then let CAS-289.2 provision and fault-test the rules. Start with a status-labeled external 5xx source and validate 500/503 against excluded 404/409/412/429 and a response-less timeout.
Links: CAS-1 is the formal dependency, specifically 1.1 already present and 1.2/1.3 still relevant. Unblocks CAS-289.2 and helps CAS-289.5. CAS-3 owns terminal remediation and log severity; CAS-2 owns counter semantics and reader compatibility.
Owner questions: 1. For the six rollout rules, is native-attempt ambiguity sufficient, or must the write rule measure final unsettled logical writes? 2. Can the rollout require provider/proxy status telemetry, or must strict 5xx be exported by the server? 3.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-4
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: MAJOR for moving CAS from Experimental to GA (item М1, gate G4: pool is operable and verifiable).
What a user meets: Operators cannot tell a stopped, a disabled and a blocked GC apart; the debt is counted in process memory and resets on restart; it is not visible which table holds deletes back.
Trigger and evidence: Reasoned from the study of the tasks; no observation is recorded for this item.
Workaround today: None recorded.
This task's part: Maps the GC alert signals onto existing surfaces and adds only the uncovered ones. Other tasks of the item: CAS-1, CAS-1.2, CAS-1.3, CAS-31, CAS-3.
Needs: Just the work.
---
<!-- COMMENTS:END -->
