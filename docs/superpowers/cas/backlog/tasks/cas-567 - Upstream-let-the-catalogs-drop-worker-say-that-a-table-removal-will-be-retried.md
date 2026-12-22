---
id: CAS-567
title: Mark catalog removals that will be retried
status: To Do
assignee: []
created_date: '2026-11-27 00:36'
updated_date: '2026-12-22 12:13'
labels:
  - 'user-impact:none'
  - 'area:upstream'
  - 'touches:upstream-code'
  - 'origin:review'
  - 'confidence:solid'
  - 'complexity:small'
  - 'risk:low'
dependencies: []
references:
  - 'https://github.com/Altinity/ClickHouse/pull/2970'
  - /home/mfilimonov/workspace/ClickHouse/cas-pr1/tmp/final-review5/CONTEXT.md
priority: low
type: upstream
ordinal: 672000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A table removal may be interrupted at shutdown without a retry if a new caller matches the current heuristic.

**Example.** A future caller removes an `Atomic` table directory without a query context; shutdown may stop it.

**Goal.** Let the catalog explicitly identify removals that it will retry.

**Details.**
- `tableRemovalResumesAfterRestart` in `ContentAddressedTransaction.cpp` decides that an `Atomic` table's namespace removal comes from the catalog's drop worker, which retries after a restart, by the shape of the path and the absence of a query context.
  Only then may server shutdown stop the removal (PR 2970, `ContentAddressedTransaction::removeRecursive`).
  Any other caller that matches the same shape would be stopped by shutdown with no retry behind it.
- Consequence: today none is known;
  the inference is fragile against new callers of `removeRecursive`.
- Fix direction: an explicit marker from `DatabaseCatalog`'s drop worker (for example a thread-scoped "this removal is requeued" flag) that CAS reads instead of the inference.
  Upstream first.
- Listed in `/home/mfilimonov/workspace/ClickHouse/cas-pr1/tmp/final-review5/CONTEXT.md` and the PR 2970 description.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `tableRemovalResumesAfterRestart` reads an explicit marker set by the catalog's drop worker, not the path shape
- [ ] #2 A `removeRecursive` of an `Atomic` table directory outside the drop worker is not stopped by shutdown (gtest)
<!-- AC:END -->

## Implementation Notes

<!-- SECTION:NOTES:BEGIN -->
2026-12-22: linked to the umbrella task CAS-654 (CAS disk transaction interface, hard to break across release lines).
<!-- SECTION:NOTES:END -->
