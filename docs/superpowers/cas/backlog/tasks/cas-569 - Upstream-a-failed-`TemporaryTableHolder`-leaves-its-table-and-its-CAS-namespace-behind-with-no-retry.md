---
id: CAS-569
title: Retry failed temporary table cleanup
status: To Do
assignee: []
created_date: '2026-11-27 00:36'
updated_date: '2026-12-22 12:13'
labels:
  - 'user-impact:medium'
  - 'area:upstream'
  - 'touches:upstream-code'
  - 'origin:review'
  - 'confidence:plausible'
  - 'complexity:small'
  - 'risk:low'
dependencies: []
references:
  - 'https://github.com/Altinity/ClickHouse/pull/2970'
  - >-
    /home/mfilimonov/workspace/ClickHouse/cas-pr1/.superpowers/sdd/PLAN-STOP-WL/integfix2-report.md
  - >-
    /home/mfilimonov/workspace/ClickHouse/cas-pr1/.superpowers/sdd/PLAN-STOP-WL/progress.md
priority: low
type: upstream
ordinal: 674000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A failed temporary table drop can leave its data in object storage.

**Example.** A terminal append fails during cleanup; the table directory and CAS namespace remain.

**Goal.** Retry failed drops and clean up after constructor failures.

**Details.**
- `~TemporaryTableHolder` (`src/Interpreters/DatabaseCatalog.cpp`) drops the temporary table and, on any exception, only logs it (`tryLogCurrentException`);
  nothing retries the drop.
  A `TemporaryTableHolder` constructor that fails after the table's storage was created has the same effect.
  On a CAS disk the table's namespace stays registered and its data stays on the store.
- Consequence: a leaked temporary table directory and, on CAS, a leaked namespace;
  reproduced on purpose by the PR 2970 integration work with a failed terminal append.
- Exists before PR 2970, on any disk;
  CAS makes the leak durable.
- Fix direction: hand a failed temporary-table drop to the catalog's drop queue, which retries, or clean up in the constructor's failure path.
  Upstream first.
- Reported in `/home/mfilimonov/workspace/ClickHouse/cas-pr1/.superpowers/sdd/PLAN-STOP-WL/progress.md` (integration backlog candidates) and `/home/mfilimonov/workspace/ClickHouse/cas-pr1/.superpowers/sdd/PLAN-STOP-WL/integfix2-report.md` (concern 3).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A temporary table whose drop fails in `~TemporaryTableHolder` is dropped later without a restart (test without CAS)
- [ ] #2 A `TemporaryTableHolder` constructor that fails after creating the storage leaves no table directory, and on CAS no namespace
<!-- AC:END -->

## Implementation Notes

<!-- SECTION:NOTES:BEGIN -->
2026-12-22: linked to the umbrella task CAS-654 (CAS disk transaction interface, hard to break across release lines).
<!-- SECTION:NOTES:END -->
