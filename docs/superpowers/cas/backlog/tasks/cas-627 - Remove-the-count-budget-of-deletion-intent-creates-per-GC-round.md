---
id: CAS-627
title: Remove the count budget of deletion-intent creates per GC round
status: To Do
assignee: []
created_date: '2026-12-09 15:58'
labels:
  - 'area:gc'
  - 'touches:settings'
  - 'complexity:medium'
  - 'risk:medium'
  - 'confidence:solid'
  - 'needs:measurement'
dependencies: []
references:
  - tmp/pr3000-rework/umbrella-review/REPORT.md
priority: medium
type: task
ordinal: 728000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** `cas_gc_round_intent_create_budget` caps deletion-intent creates per GC round by count. It is off by default (`0`), nothing in the repository sets it outside tests, and it carries the rotation logic, the "slot charged at send" rule and a bound nobody could prove.

**Why remove.** GC budgets move from counts to time: the round deadline bounds a round, the GC I/O pool width bounds concurrency. A count cap on creates only delays reclamation: a blob with no intent cannot be deleted.

**Cost it carries today.**
- `RotatingBudget` use for creates, the resume position, `create_budget_admits` in the shard merge (`Gc/CasBlobInDegree.*`, `Gc/CasGc.cpp:887`).
- Behavior introduced with the candidate `HEAD` job: a blob that reached zero with no row takes a slot when its `HEAD` is sent, also when the `HEAD` shows no body. The review of PR 3000 could not decide the documented bound `ceil((N + A) / B) + 1`.
- About 350 lines of tests (`CreateBudgetChargedAtSendRotatesOverRounds` and five more).

**Goal.**
- Mark the setting obsolete, as `cas_gc_round_graduation_budget` already is: a configured value is accepted and ignored with a warning.
- Delete the create rotation, the slot charging and their tests.
- Decide the same for `cas_gc_round_redelete_budget` (same shape: count, rotation, off by default); it bounds body deletes, so it needs its own argument.

**Before removal.** Check that no live stand sets the setting (otel.demo and soak configs outside the repository).

**Provenance.** Raised by the owner on 2026-12-09 after the umbrella review of PR 3000 (`tmp/pr3000-rework/umbrella-review/REPORT.md`, sections "Needs verification" and "Premises and claim coverage").
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A disk config that sets `cas_gc_round_intent_create_budget` starts, logs one warning, and the round creates intents without a cap
- [ ] #2 No code path charges or rotates a create slot; `fold_jobs` and the shard merge take no create budget
- [ ] #3 Docs state that the setting is obsolete and name the round deadline and `cas_gc_io_concurrency` as the controls
- [ ] #4 A recorded decision on `cas_gc_round_redelete_budget`: removed the same way, or kept with its reason
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
