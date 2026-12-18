---
id: CAS-29.3
title: Avoid repeated confirmation reads for carried GC rows
status: Done
assignee: []
created_date: '2026-09-26'
updated_date: '2026-11-22 00:57'
labels:
  - 'user-impact:none'
  - 'area:gc'
  - 'complexity:trivial'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:otel-demo-audit'
  - 'origin:canary'
  - 'origin:noclock-audit'
  - 'needs:decision'
  - groomed-20261121
  - 'groom-20261121:obsolete'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:obsolete'
  - 'deep-20261122:close-obsolete'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:1h'
milestone: m-1
dependencies:
  - CAS-30
references:
  - CA/Gc/CasBlobInDegree.cpp
  - 'https://github.com/Altinity/ClickHouse/issues/2429'
documentation:
  - >-
    docs/superpowers/specs/2026-09-25-cas-gc-rounds-in-minutes-design.md#a0-persist-marker-confirmed
  - docs/superpowers/reports/2026-09-25-otel-demo-cas-s3-budget-audit.md#f3
parent_task_id: CAS-29
priority: high
type: bug
ordinal: 109000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Older GC code could reread a marker after a restart. That could delay cleanup for hours.

**Example.** Round 1379 on otel.demo spent 7,100 of 8,800 seconds in `fold_reduce`.

**Goal.** Avoid repeated reads while preserving safe deletion. The old premise no longer exists in the current implementation.

**Details.**
- The following describes the historical design, not current behavior. Current GC uses intent creates and does not read `marker_confirmed` for decisions.
- `settleEntry` carries a floor-passed condemned entry unchanged when `confirm_condemned_marker` succeeded but the graduation
budget is exhausted (`CA/Gc/CasBlobInDegree.cpp:493-498`, `rmr.still_retired.push_back(e)`), so the run keeps
`marker_confirmed = false` and only the in-process memo remembers the confirmation. After a restart or a leadership change
every carried row pays one synchronous `loadMeta` GET again: 200k GETs and 4 hours in round 1379 on otel.demo, 7,100 of
8,800 s of that `fold_reduce` (audit F3, conclusion 5). The `marker_confirmed` bit already exists in the run format
(`:193`, `:217`), so this is no format change. Fix: carry a copy with `marker_confirmed = true` once the gate confirmed it.
The audit orders it first among the stage A tasks. Stage C's deadline carries rows the same way, so A0 stays necessary after C.

- Provenance: spec A0 / audit F3; the restart case is stated in BACKLOG/gc.md#gc-reduce-confirm-marker-read-ahead. If u03 creates an A0 task from #otel-demo-s3-budget-audit-2026-09-25, merge it into this one. Verified 2026-09-26 against 59494ebf366 and 0dbbd797792 (identical carry line).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A gtest: a round that confirms a marker and carries the row past the budget writes the row with `marker_confirmed = true`
- [ ] #2 After a `Gc` re-creation with N carried confirmed rows, the next round issues no meta GET for them
- [ ] #3 Graduation decisions are unchanged against the existing reduce oracle tests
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
2026-11-30 review: closed, the old marker-confirmation gate is gone; `Gc/CasBlobInDegree.cpp:571-580` writes `marker_confirmed = false`, and `Gc/CasBlobInDegree.h:111` says nothing reads it.

u03-gc-c merged audit F3 here (no separate A0 task was created).

First recorded: 2026-09-26 (filed during the Backlog.md migration; no earlier trace in docs/superpowers history)

Identifier trace: the earliest docs mention of `CasBlobInDegree` is 2026-07-01 (c7d94e51817); the finding itself has no record before this migration, so the creation date stays 2026-09-26.

2026-09-30: implemented on the branch (4e177f6adb4, a3e10126c45), then removed from it (c4fdec53a23). Branch `cas/gc-request-cuts` (worktree `gc-request-cuts`, base antalya-26.6 @e2dd0f5d343, HEAD 1edf28f2a9a on 2026-09-30; not pushed, no PR).
- The safety argument of spec `2026-09-29-cas-gc-request-cuts-design.md` §2 needs 'a marker leaves Condemned only after its condemned token is deleted or displaced'. CAS-30 breaks that premise (`docs/superpowers/reports/2026-09-30-cas-30-stale-meta-delete-adjudication.md`), so a confirmation must not outlive the process that made it until CAS-30 is fixed. Hence the dependency.
- No stand run reached the change: it needs a restart or a leader change while rows are carried (`docs/superpowers/reports/2026-09-30-cas-gc-request-cuts/01-before-after-10s-rounds.md`, T3). Its value is unmeasured; do not re-add it without a scenario that shows one.
- The model `docs/superpowers/models/CaGcCondemnMarkerGate.tla` was extended for it (c9c4fa54bf0, e44bbef587e) but deletes body and meta atomically, so it cannot see the CAS-30 schedule.

2026-10-12 noclock audit: `marker_confirmed` is never read by released builds and `delete_pending` is always written with it (26.6.4 included), so `(delete_pending=1, marker_confirmed=0)` is an unused combination; keep this in mind before giving the bit a new meaning.

2026-11-12, checked at `fa1b89d1529` (antalya-26.8 with both bundles). The premise does not hold: `settleEntry` (`Gc/CasBlobInDegree.cpp:561-581`) checks the graduation budget BEFORE the gate, so a refused row is carried without a marker read, and a confirmed marker graduates in the same call. The state 'confirmed, then budget exhausted' cannot occur. The gate (`Gc/CasGc.cpp:2253-2275`) reads the marker at every graduation and no code reads `marker_confirmed` for a decision (pin: `CASThreeCursorMerge.MarkerConfirmedBitDoesNotSkipTheGate`). A persisted bit would save no GET; making the gate read it reverses section 5.5 of `docs/superpowers/specs/2026-09-30-cas-gc-meta-delete-names-its-condemnation-design.md` and depends on CAS-30. Dropped from wave 1 of the 26.8 bundle. Correction of the 2026-10-12 note: `v26.6.2.20001` and `v26.6.4.20001` DO read the bit (`if (e.marker_confirmed || ...)` in `settleEntry`) and skip the marker read; the 26.6.8 tags and later do not. Owner decision open: supersede the task, or keep it blocked on CAS-30.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:19
---
Grooming 2026-11-21. Verdict: obsolete (medium). Evidence: Task's own 2026-11-12 note: settleEntry checks the budget before the gate so 'confirmed then budget exhausted' cannot occur; cas-pr1 Gc/*.cpp has no decision reading marker_confirmed (only copies at CasBlobInDegree.cpp:385, writes false at :544). Changes: label needs:decision. Links: depends on CAS-30 (already stated). Would settle it: owner choice: supersede, or keep blocked on CAS-30. Owner question: Supersede CAS-29.3 (premise false: no confirmed-then-budget-exhausted state), or keep it blocked on CAS-30?
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: obsolete -> obsolete (high), unchanged.
Size: XS (unchanged). Estimate: 0.5 h.
Assessment: size XS, estimate 0.5 h (bucket 1h), complexity low, risk low, certainty high.
Recommendation: close as obsolete: Retire A0 on both checked branches because neither can carry a newly confirmed row for lack of a graduation slot. (no obsolete status exists in this backlog: status unchanged, label only)
Finding: Intent GC clears the legacy bit. On 26.6, the graduation budget is checked before the marker read.
Remaining work: Close A0 and mark its parent-stage entry superseded for both lines. AC1's budget-exhausted state has no producer, AC2's restart GET target has no marker gate on HEAD and would bypass a live proof on 26.6, and AC3's old graduation oracle no longer describes HEAD. Keep the existing compatibility and intent-confirmation pins.
Links: Child of CAS-29. CAS-30 is historical context and has landed on 26.6. CAS-29.4 shares the old audit symptom and owns the read-ahead disposition. CAS-29.10's proposed deadline cannot revive the old confirmed carry in the current intent state machine.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-29.3
---
<!-- COMMENTS:END -->
