---
id: CAS-557
title: "Keep the original error when a GC drain loses its authority check"
status: To Do
assignee: []
created_date: '2026-11-27 00:34'
labels:
  - 'user-impact:low'
  - 'area:gc'
  - 'area:observability'
  - 'origin:review'
  - 'confidence:plausible'
  - 'complexity:small'
  - 'risk:low'
dependencies: []
references:
  - 'https://github.com/Altinity/ClickHouse/pull/2970'
  - tmp/intents/gaps/AB-FINAL-REVIEW-r2-astra.md
priority: low
type: bug
ordinal: 662000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A garbage collection round can report the wrong reason for stopping. This makes an operator investigate the wrong failure.

**Example.** A failed `gc/state` read can become `pre-fold drain lost authority`.

**Goal.** Preserve the original request failure or established fence marker.

**Details.**
- During a warm `Creating` cancellation in the pre-fold drain, `refreshAuthority` clears `authority_held` before it reads `gc/state`.
  If that read fails (for example under a killed manual round), the hint catch in `CasHotKeys` rereads the catalog, whose gate now sees `authority_held == false`, and the round reports `pre-fold drain lost authority` instead of the failed request's code and message.
  The converse also occurs: a mount reports `NoBudget` inside `decide`, renews the same generation before the hint catch samples admission again, and a pending scheduler stop replaces the recorded fence marker.

- Consequence: a wrong error in the GC round's outcome.

- Exists before PR 2970 (the hint catch); PR 2970 adds the scheduler stop that can replace the marker.

- Fix direction: only verdicts derived from cached catalog bytes need a fresh catalog read; propagate an authority-read failure or an established fence marker directly.

- Reported in `tmp/intents/gaps/AB-FINAL-REVIEW-r2-astra.md` (finding 4 and the open round-1 `NoBudget` item).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A failed `gc/state` read during a warm hint propagates its own code and message, not "lost authority" (gtest)
- [ ] #2 A `NoBudget` inside `decide` followed by a same-generation renewal keeps the fence marker even when a scheduler stop is pending (gtest)
<!-- AC:END -->
