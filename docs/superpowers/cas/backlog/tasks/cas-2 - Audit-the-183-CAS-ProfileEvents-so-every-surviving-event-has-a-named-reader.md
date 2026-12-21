---
id: CAS-2
title: Audit CAS counters against operator and diagnostic needs
status: To Do
assignee: []
created_date: '2026-08-21'
updated_date: '2026-12-21 18:34'
labels:
  - 'user-impact:low'
  - 'area:observability'
  - 'complexity:large'
  - 'confidence:solid'
  - 'origin:review'
  - 'origin:otel-demo-audit'
  - 'origin:canary'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:2w'
  - '26.6:out-by-freeze'
milestone: m-7
dependencies: []
references:
  - src/Common/ProfileEvents.cpp
  - docs/superpowers/cas/BACKLOG/gcs.md
documentation:
  - docs/superpowers/reports/2026-09-25-otel-demo-cas-s3-budget-audit.md
  - docs/superpowers/cas/umbrella-roadmap.md
priority: low
type: chore
ordinal: 6000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Audit CAS counters and identify who uses each one. Keep useful signals and retire misleading or unnecessary ones deliberately.

**Why.** Unreachable or poorly explained counters can mislead operators. Removing a rare but useful counter can also break an investigation or dashboard.

**Goal.** Publish an inventory and make any approved changes by family with compatible guidance.

**Details.**
- `src/Common/ProfileEvents.cpp` carried 183 `CAS*` events on both branches at the earlier review. Current `cas-pr1` has 209 registrations by macro count. Many were instruments of one investigation.
Event names become a contract the day someone builds a dashboard on them, so the cheap moment to prune is before the
first release. Audit F25 found 99 of 184 counters never moved in a week on otel.demo (54% dead weight); roadmap §3
carries it as "Fix misleading metrics".
The original proposed rule retains an event if it names a recurring operating state, is distinguishable only through it, and changes what an operator does. Review rare but useful correctness and diagnostic signals before removing them. Misconfiguration, protocol errors and bugs are log lines. Developer-facing splits collapse into one counter
plus a trace line. Check `tests/integration` and `tests/queries` for asserted names before removing any.
Related, owned elsewhere: the `CASRelinkConfirmRefused*` 7 to 4 merge (gcs.md F11 checklist item 3) and
`gc.md#janitor-page-hardcoded` (GC phase events).
- Provenance: BACKLOG/operability-and-introspection.md#cas-profile-events-audit (2026-09-16); verified 2026-09-26 against aefe80eba98 (cas-gc-rebuild) and 0dbbd797792 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A table lists every `CAS*` event by family (ref ledger, GC phases, requests/retries, relink, cache, janitor) with its named reader or a merge/drop verdict
- [ ] #2 Each family's renames and removals land in one PR, so downstream names change once
- [ ] #3 No integration or stateless test references a removed event name
- [ ] #4 Both subtasks are done
- [ ] #5 `operations/monitoring.md` names the counter or ratio that answers 'is the conditional-write state plane contended' (lost races per object class, today `CAS*CompareSwapConflict` / `CASRequestConflictPause`), so a reviewer does not read `S3_ERROR` for it (issue #2397 request 3)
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
First recorded: 2026-08-21 (9e105470c4a, by 'profileevents-surface-residuals')

2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): partly done. Evidence: `M(CAS` registrations 207 -> 90 (`ProfileEvents.cpp`); request counters folded into `cas_requests_total` (PR 3122). AC5: `monitoring.md:268` names `outcome="conflict"` by object. Left: AC1 inventory table with readers not in repo; AC3 not checked for every removed name; AC4 needs CAS-2.2. Priority high -> low: what is left is a measurement, a stand run, a test or diagnostics.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:24
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: src/Common/ProfileEvents.cpp now has 207 `M(CAS*` entries (task says 183); the 11 CASServer* events remain; child CAS-2.1 open; no event table recorded. Changes: none. Links: Child CAS-2.1; related CASRelinkConfirmRefused 7 to 4 merge. Pointers stale: event count 183 is now 207 on this branch.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged: the inventory and per-family dispositions are still open.
Size: L (unchanged). Estimate: 5–7 days.
Assessment: size L, estimate 5–7 days (bucket 2w), complexity medium, risk low -> medium, certainty high.
Recommendation: schedule: Inventory the current release lines and ship approved changes by event family with their readers.
Finding: HEAD has 207 events. The documented blob contention denominator has no producer. Use answered overwrite and conflict deltas.
Remaining work: Build a per-ref inventory from `ProfileEvents.cpp` with producer, exact counting semantics, documented reader and action, retained test consumers, and keep/merge/drop disposition. Land one change per family and update C++ assertions, integration and stateless SQL, generated event docs and dashboard source/JSON with each.
Links: CAS-2.1 and CAS-2.2 are acceptance dependencies.
Owner questions: 1. Should deletions target 26.8 and forward only, or must 26.6 also change? 2. For names already used outside this tree, retain them through an announced migration window or remove them in the next agreed schema cut?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-2
---

author: freeze-26.6-20261122
created: 2026-11-22 10:07
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences).
Workaround: No defect that users hit.
Consequences: Unused or unexplained profile events.
Exposure: Operators reading `ProfileEvents`.
Fix: 5-7 days of audit and removals.
Effect on this task: 26.6 does not change; the audit continues for 26.8 and forward.
---
<!-- COMMENTS:END -->
