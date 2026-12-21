---
id: CAS-29.14
title: Complete the GC round summary in the text log
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-12-21 18:34'
labels:
  - 'user-impact:low'
  - 'area:observability'
  - 'area:gc'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:otel-demo-audit'
  - 'origin:canary'
  - 'impact:operability'
  - groomed-20261121
  - grooming-20261121-changed
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:small'
  - 'difficulty:low'
  - 'estimate:half-day'
  - '26.6:out-by-freeze'
  - 'stab-20261201:skipped'
milestone: m-1
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Gc/CasGcScheduler.cpp
documentation:
  - docs/superpowers/reports/2026-09-25-otel-demo-cas-s3-budget-audit.md#f28
  - docs/en/antalya/cas/operations/monitoring.md
parent_task_id: CAS-29
priority: low
type: enhancement
ordinal: 175000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Some GC attempts have no text summary, and summaries lack carry and deadline fields.

**Example.** A deferred attempt is recorded in the system table but has no Information line.

**Goal.** Make the remaining fields and logging policy explicit.

**Details.**
- Correction: `runRoundLogged` now logs `Success`, `Aborted`, `Error`, and `Stopped`. It deliberately omits `Deferred` and `NotALeader`; see the dated notes.

Historical evidence and implementation context:

At the default `Information` level a CAS node logs no GC round at all: the scheduler logs a round only when teardown
stops it or another leader blocks it, and the fold has two `LOG_INFO` sites for rare paths. Of 73 log sites in `Gc/`
and `Pool/`, 12 are Info. Everything the otel.demo audit found came from `cas_gc_log`, `cas_log`, `metric_log` and
`trace_log`, none from the text log (audit F28). The audit calls one Info line per round the cheapest observability win.
Fields: round, outcome, duration, keys listed, deleted, carried, `deadline_hit` (the last two exist once
CAS-29.10 lands; log what exists and add them with it).

Provenance: BACKLOG/gc.md#otel-demo-s3-budget-audit-2026-09-25 (F28, one of the nine findings not threaded elsewhere). Parented on the epic per the u01 cross-unit note (spec C5 observability). Verified 2026-09-26 against d4be7f7045a and 0dbbd797792.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The scheduler logs one `LOG_INFO` summary for each outcome chosen by the owner, with carry and `deadline_hit` when available.
- [ ] #2 A gtest or stateless test captures the line for a `GC RUN` and checks its round number matches `cas_gc_log`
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
First recorded: 2026-09-26 (83949645ce7, by 'audit F28')

2026-11-13: PR https://github.com/Altinity/ClickHouse/pull/2831 (branch head a3967637843, draft, not merged). Commit 9614529f050 "Log one `Information` line per finished GC round" covers: #1 for rounds ending `Success`, `Aborted`, `Error` and `Stopped`, one line from `runRoundLogged` with `round`, `outcome`, `trigger`, `duration_ms`, `deleted`, `condemned`, `error_code`, `keys_listed`; #2 `CASGCLog.FinishLogLineMatchesCasGcLogRow` and `CASGCLog.AnAbortedRoundLogsExactlyOneFinishLine` match the line to the Finish row. Still open: #1 for `Deferred` and `NotALeader` rounds (no line), and the fields `carried` and `deadline_hit` (the task says to add them with CAS-29.10). Evidence on the head tree: `CAS*` gtests 3052 passed (release) and 3056 (ASan), 59 of 59 `*_cas_*` stateless tests.

2026-11-17: Merged 2026-11-17 as 0aa837e942e into antalya-26.8 (https://github.com/Altinity/ClickHouse/pull/2831). Partly delivered; the task stays open. Delivered in PR 2831 by `9614529f050`. Fields `carried` and `deadline_hit` wait for CAS-29.10.

2026-12-01, stabilization batch 1: not taken as a small fix. The round finish line is already delivered; the rest needs an owner policy and CAS-29.10. Evidence: tmp/stab/batch-01/DOSSIER.md.

2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): partly done. Evidence: `Gc/CasGcScheduler.cpp:343` `runRoundLogged` logs `Success`, `Aborted`, `Error`, `Stopped`; gtests `CASGCLog.FinishLogLineMatchesCasGcLogRow`, `CASGCLog.AnAbortedRoundLogsExactlyOneFinishLine` (`gtest_cas_gc_log.cpp:428, 517`). Left: No line for `Deferred` / `NotALeader` (owner policy); fields `carried` and `deadline_hit` wait for CAS-29.10. Priority high -> low: what is left is a measurement, a stand run, a test or diagnostics.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:09
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: Gc/CasGcScheduler.cpp:308 emits the finish LOG_INFO (9614529f050, merged as 0aa837e942e); the line has no carried or deadline_hit fields; task note says Deferred and NotALeader rounds still log nothing. Changes: impact:operability. Links: Remaining after PR 2831: one line for Deferred and NotALeader rounds (AC#1), fields carried and deadline_hit once CAS-29.10 lands..
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: 26.8 already ships and tests the finish line, including deliberate exclusions for two routine outcomes.
Size: XS -> S (label updated). Estimate: 2.5–4 h + gate.
Assessment: size XS -> S, estimate 2.5–4 h (bucket half-day), complexity low, risk low, certainty high.
Recommendation: rewrite the task: Attach the carry and deadline fields to CAS-29.10 and ask the owner whether to change routine tick logging.
Finding: 26.8 has the summary and tests. Routine ticks are excluded by design. Carry and deadline fields are open.
Remaining work: Have CAS-29.10 supply the outcome-aware deadline and actionable carry values. Format them from the same Finish record used for SQL. Keep carry semantics explicit for aborted, follower and deferred attempts. Use the existing canonical log call and retain exception propagation. If the owner wants more attempts at Info, extend the existing outcome switch and update both explicit silence assertions and monitoring.
Links: Parent CAS-29. CAS-29.10 supplies the fields, CAS-1.3 supplies durable outstanding blob counts, and CAS-29.1 changes the source of ref discovery counts. CAS-134 overlaps phase accounting. No independent stabilization commit for the carry fields.
Owner questions: 1. Keep routine `Deferred` and `NotALeader` ticks in the system table only, log them for manual runs only, or include every scheduled tick at Info? Pick manual-only if operator feedback specifically needs a text response for those invocations. 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-29.14
---

author: freeze-26.6-20261122
created: 2026-11-22 10:08
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences).
Workaround: No defect that users hit.
Consequences: GC attempts are hard to read from the text log (observability).
Exposure: Operators.
Fix: Small formatter change.
Effect on this task: No 26.6 support requirement; the task continues for 26.8.
---
<!-- COMMENTS:END -->
