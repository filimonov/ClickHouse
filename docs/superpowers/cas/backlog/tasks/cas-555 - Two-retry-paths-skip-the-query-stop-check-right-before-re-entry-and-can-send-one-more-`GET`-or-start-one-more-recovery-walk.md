---
id: CAS-555
title: Stop retry work when a query is killed
status: To Do
assignee: []
created_date: '2026-11-27 00:33'
updated_date: '2026-12-01 04:07'
labels:
  - 'user-impact:low'
  - 'area:backend'
  - 'area:ref-ledger'
  - 'origin:review'
  - 'confidence:plausible'
  - 'complexity:small'
  - 'risk:low'
  - 'stab-20261201:skipped'
dependencies: []
references:
  - 'https://github.com/Altinity/ClickHouse/pull/2970'
  - tmp/intents/gaps/AB-FINAL-REVIEW-r4-sol.md
priority: low
type: bug
ordinal: 660000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A killed query can start more CAS work after a slow admission check.

**Example.** A kill during admission can still send one more `GET` or start another recovery walk.

**Goal.** Check the query before re-entering either retry path.

**Details.**
- Two places consult a query's stop before a slow admission step but not after it:
- The read loop's immediate reissue after a first-attempt fuse timeout (`CasOperation`'s read loop in `Backend/CasRequests.h`): a kill that lands during admission still lets one more `GET` go out.
- Ref-table recovery (`CasRefLedger::ensureRefTableRecovered`): a kill that lands during fence validation after the backoff still starts another full walk.
- Consequence: one extra request, or one extra table-sized replay, and possibly a different reported error.
- Neither path had a query check before PR 2970; the gap is in the PR's narrowed guarantee (`Backend/CasOwner.h` allows follow-up work bounded by counts).
- Fix direction: check the query after the typed admission, immediately before re-entry; keep the caught failure and any saved unresolved `NETWORK_ERROR` (210).
- Reported in `tmp/intents/gaps/AB-FINAL-REVIEW-r4-sol.md` (backlog, two failure paths).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A kill during admission of a fuse-timeout reissue sends no further `GET` and ends with the failed attempt's error (gtest)
- [ ] #2 A kill during recovery's fence validation after the backoff starts no further walk and keeps a saved unresolved 210 (gtest)
<!-- AC:END -->

## Implementation Notes

<!-- SECTION:NOTES:BEGIN -->
2026-12-01: looked at for the stabilization batch 6 and not taken: a stop check after admission can veto an owed settling read, turning Committed into an unresolved write; define which admission checks the guarantee covers first. Details: tmp/stab/batch-06/SPEC.md (Dropped from the batch) and SPEC-REVIEW-r1-sol.md, SPEC-REVIEW-r2-sol.md.
<!-- SECTION:NOTES:END -->
