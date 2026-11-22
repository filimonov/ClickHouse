---
id: CAS-29
title: >-
  Make GC rounds finish in minutes and catch up at S3 speed (spec stages A, B,
  C)
status: To Do
assignee: []
created_date: '2026-09-25'
updated_date: '2026-11-22 10:33'
labels:
  - 'area:gc'
  - 'complexity:epic'
  - 'touches:settings'
  - 'confidence:solid'
  - 'origin:otel-demo-audit'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'difficulty:high'
  - 'risk:high'
  - 'estimate:more'
  - '26.6:out-by-freeze'
  - 'ga-20261122:blocker'
  - 'ga-gate:G3'
milestone: m-1
dependencies: []
references:
  - CA/Gc/CasGc.cpp
  - 'https://github.com/Altinity/ClickHouse/issues/2429'
  - 'https://github.com/Altinity/ClickHouse/pull/2351'
documentation:
  - docs/superpowers/specs/2026-09-25-cas-gc-rounds-in-minutes-design.md
  - docs/superpowers/reports/2026-09-25-otel-demo-cas-s3-budget-audit.md
priority: high
type: feature
ordinal: 35000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Epic for the plan of record in the 2026-09-25 spec. On otel.demo a round takes hours: the global ref-prefix LIST alone is
4.6M keys, ~25 min and ~1.2 GiB per round (audit F19), graduation pays a serial GET per carried row after restart (F3),
and `pending_deletes` is serial at 44 ms per blob (conclusion 4).
Stage A: parallelism with no change of decisions (A0 persist `marker_confirmed` on carry, A1 graduation gate through the
read-ahead, A2 pinned HEAD window, A3 `pending_deletes` fan-out from PR #2351, A4 manifest-body memo per round).
Stage B: discovery and cleanup O(new) (B1 per-life probe, B2 cleanup lists its own range, B3 per-row licence, B4 janitor).
Stage C: `cas_gc_round_deadline_sec` replaces the count budgets, carry resumes next round, back-to-back rounds.
Section 7 records the multi-node direction the stages must not block.

Provenance: BACKLOG/gc.md#gc-rounds-in-minutes; verified 2026-09-26 against aefe80eba98 (cas-gc-rebuild) and altinity/antalya-26.6 (not built on either). Importer: re-parent the stage tasks from other units onto this epic: u02 #gc-pending-deletes-fan-out (A3), #gc-condemn-head-read-ahead-pinned-window (A2), #gc-reduce-confirm-marker-read-ahead (A1), #covered-log-cleanup-aborts-on-catalog-etag (B3), #janitor-page-hardcoded (B4), #gc-round-budgets-not-backpressure (C), #gc-deferred-round-pays-full-list (likely MERGE into B1 below); u03 audit A0/A4 items and #gc-outcome-budget-skews-round-report-counters (C2).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Every stage A, B and C item of the spec is done or explicitly deferred by the owner
- [ ] #2 On otel.demo with a 500k-blob backlog, round duration stays at the deadline and the backlog decreases linearly
- [ ] #3 After the drain, rounds take under a minute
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
2026-09-30 OWNER DECISION on the request-cuts branch: nothing shipped from it. A0 (29.3) blocked by CAS-30; A2 (29.5) rejected by measurement; memo (29.12) parked, re-measure after CAS-83 (D); janitor batches (29.9) return only with the page-cap change (C). Draft backed up at github.com/filimonov/ClickHouse cas/gc-request-cuts @1edf28f2a9a. The measured GC cost that moved in practice came from CAS-83 (PR #2452): the part-removal flow published two extra manifests per removed part.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:19
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: grep cas_gc_round_deadline_sec in cas-pr1/src: no hits, so stage C is not shipped; epic AC1 open; children 29.1-29.12 carry the stages; marker_confirmed (A0) already exists in CasRecordStreamFormat.cpp:207 as a field. Changes: none.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: XL (unchanged). Estimate: 3–5 weeks across children.
Assessment: size XL, estimate 3–5 weeks (bucket more), complexity high, risk medium -> high, certainty high.
Recommendation: schedule: Keep the epic as a rollout gate and update its stage matrix for the intent protocol before committing to a drain-time target.
Finding: The global ref LIST and cleanup coupling remain. Intake already slices, but there is no shared deadline or catch-up pacing.
Remaining work: Record A0/A1 as superseded on intent HEAD, A2 as rejected, A3 lifetime as accepted or follow-up, and A4's measured go/no-go. Finish B2/B1 discovery and cleanup, then reconcile C1/C3 with the existing intake slice. Set a soft admission deadline at safe family boundaries in `CasGc` and requeue in `CasGcScheduler` only on actionable carry and progress, with fair service even when early families fill their slice.
Links: B1/B2 CAS-29.1 and CAS-29.6 should land together or remove the cleanup dependency first. CAS-29.2–29.5 and 29.12 cover A; CAS-29.7–29.9.1 cover B; CAS-29.10/29.11/29.14 and CAS-1.3 cover C and reporting.
Owner questions: 1. Is this gate for intent-based 26.8 and forward only, or does 26.6 need a separately scored plan? 2. Should the tooling/pool lifetime criterion of A3 stay mandatory, or can it be deferred with A4 pending the new measurements? 3.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-29
---

author: freeze-26.6-20261122
created: 2026-11-22 10:08
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences).
Workaround: No defect that users hit.
Consequences: GC throughput under sustained ingest (performance).
Exposure: Busy pools.
Fix: 3-5 developer weeks.
Effect on this task: No separate 26.6 plan; the umbrella continues for 26.8.
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: BLOCKER for moving CAS from Experimental to GA (item Б3, gate G3: space is reclaimed as fast as it accumulates).
What a user meets: Space is not freed as fast as it accumulates. On 26.6 (issue #2429: 2 replicas, 94 tables, default settings) a GC round grew from 98 s to 2800 s in 10 days, deletes hit the 5000-per-round cap, and about 520k bodies waited for deletion. On 26.8 the budgets are removed, but the global LIST, the missing round deadline and a whole-catalog rewrite per dropped row remain, and nothing was measured at real volume.
Trigger and evidence: Observed on 26.8: GCS 2026-11-19 after migration: 33 rounds in 73 min, 13,843 of 14,511 logs applied, 27,211 rows condemned, 0 bodies deleted (CAS-501). Round failures under frequent `CREATE`/`DROP` (CAS-463) reproduced earlier; current severity is unknown.
Workaround today: None; a manual `GC RUN` hits the same phases.
This task's part: The epic (GC rounds in minutes) and its gate: one long run under load; epic, 3-5 weeks. Other tasks of the item: CAS-29.1, CAS-29.10, CAS-321.3, CAS-463, CAS-501.
Needs: An experiment: one long 26.8 run under otel.demo-level load with the debt shrinking cleanly (the CAS-29 gate); if it fails, CAS-29.1 and CAS-29.10 are needed. Owner decision: the target in CAS-501 (question 4).
---
<!-- COMMENTS:END -->
