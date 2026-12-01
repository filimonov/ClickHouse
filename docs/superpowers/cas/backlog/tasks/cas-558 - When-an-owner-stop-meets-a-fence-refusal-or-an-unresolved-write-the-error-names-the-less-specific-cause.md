---
id: CAS-558
title: Preserve the specific recovery error during shutdown
status: To Do
assignee: []
created_date: '2026-11-27 00:34'
updated_date: '2026-12-01 04:07'
labels:
  - 'user-impact:low'
  - 'area:ref-ledger'
  - 'area:observability'
  - 'origin:review'
  - 'confidence:plausible'
  - 'complexity:small'
  - 'risk:low'
  - 'stab-20261201:skipped'
dependencies: []
references:
  - 'https://github.com/Altinity/ClickHouse/pull/2970'
  - tmp/intents/gaps/AB-FINAL-REVIEW-r2-astra.md
  - >-
    /home/mfilimonov/workspace/ClickHouse/cas-pr1/tmp/final-review4/sub-15-deep.md
priority: low
type: bug
ordinal: 663000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Shutdown or teardown can replace a more specific recovery error.

**Example.** An unresolved write can be reported as `ABORTED` without its `outcome unknown` warning.

**Goal.** Keep the admitted fence refusal or unresolved-write error when recovery stops.

**Details.**
- `Backend/CasOwner.h` accepts that "with a lease loss or a credential refusal at the same time, the error can be the less specific of the two". Two known cases go further and replace an established result:
- Cold recovery of an `Atomic` drop worker: the walk's request gate refuses its admitted generation, then the outer catch sees server shutdown and throws `ABORTED` in place of the fence refusal (`CasRefLedger::ensureRefTableRecovered`).
- Pool teardown in recovery: `throwIfTeardown` throws `ABORTED` after a stamp or tombstone whose outcome stays unresolved, without consulting the saved unresolved error, although the rule says a later verdict does not overwrite an unknown outcome.

- Consequence: a wrong error label (both codes are retry-later), and the "outcome unknown" warning lost in the teardown case.

- New in PR 2970 for the shutdown case; the teardown exit exists before it.

- Fix direction: carry the typed admission failure and the saved unresolved error to the recovery catch and prefer them before sampling a background owner or teardown.

- Reported in `tmp/intents/gaps/AB-FINAL-REVIEW-r2-astra.md` (finding 6) and `/home/mfilimonov/workspace/ClickHouse/cas-pr1/tmp/final-review4/sub-15-deep.md` (finding 3).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A cold drop whose recovery walk is refused by the fence and then sees shutdown reports the fence refusal (gtest)
- [ ] #2 Teardown during recovery after an unresolved stamp or tombstone reports the unresolved `NETWORK_ERROR` (210) with its "outcome unknown" text (gtest)
<!-- AC:END -->

## Implementation Notes

<!-- SECTION:NOTES:BEGIN -->
2026-12-01: looked at for the stabilization batch 6 and not taken: one case can mislabel an unrelated failure as a fence refusal; needs typed fence provenance and the unresolved-write precedence designed. Details: tmp/stab/batch-06/SPEC.md (Dropped from the batch) and SPEC-REVIEW-r1-sol.md, SPEC-REVIEW-r2-sol.md.
<!-- SECTION:NOTES:END -->
