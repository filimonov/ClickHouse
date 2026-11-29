---
id: CAS-78
title: "Measure and reduce reference batch validation cost"
status: To Do
assignee: []
created_date: '2026-08-04'
updated_date: '2026-11-22 01:00'
labels:
  - 'user-impact:medium'
  - 'area:ref-ledger'
  - 'complexity:medium'
  - 'risk:medium'
  - 'confidence:solid'
  - 'origin:soak'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'difficulty:high'
  - 'estimate:1d'
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasRefLedger.cpp
priority: low
type: enhancement
ordinal: 103000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Reference batch validation may use too much CPU for tables with many pending changes.

**Example.** The 2026-07-16 TXN-Final soak identified this path as its top CPU stack.

**Goal.** Measure committed rows, precommits and batch width separately, then reduce any demonstrated scaling cost.

**Details.**
- `CasRefLedger::flushRefBatch` copies `RefTableState` per item (`RefTableState item_scratch = working;`, `R/Pool/CasRefLedger.cpp:3130`) and again per multi-op item (`RefTableState shape_check = working;`, `:3170`), The committed base now uses `RefCowMap`, so it is shared rather than fully copied.
- Precommit copies and debug scans may still scale with state size.
- The original claim was O(refs) per item on both branches.
- It was the #1 CPU stack in the 2026-07-16 TXN-Final soak.
- The otel stand (audit F18/F19) is I/O-bound and shows no CAS CPU hotspot, so this is a scalability smell for insert- and mutation-heavy tables with many refs.
- Options: validate against an overlay or undo log, copy-on-write state, or incremental diff.
- Provenance: BACKLOG/performance.md#writepath-cost-txn-final [ref-table-copy-commit-path].
- Verified 2026-09-26 against 59494ebf366 and 0dbbd797792.
- Measure 10k and 100k committed rows separately from the precommit sweep in CAS-192. Compare one and several queued items, growth and no-op cases. Measure validation allocations separately from install and I/O. Compare Release and ASan; CAS-195 covers the debug scan.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Per-item validation cost no longer scales with the table's ref count (gtest or micro-benchmark with 10k and 100k refs)
- [ ] #2 `CASRefLedger*` and the flush fault-injection tests stay green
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
First recorded: 2026-08-04 (0f266066bef, by 'ref-table-copy-commit-path')

2026-11-17: PR 2831 (https://github.com/Altinity/ClickHouse/pull/2831, merged as 0aa837e942e) commit 18be198c7ab: an append is one `_log` create; `_ckpt` is written only at creation and by snapshot publication. The premise "an append is 4 requests" no longer holds.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: Pool/CasRefLedger.cpp:3699 'RefTableState item_scratch = working;' and :3739 'RefTableState shape_check = working;' still copy per item. Changes: none. Pointers stale: CasRefLedger.cpp:3130 now :3699, :3170 now :3739.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: both release lines already share the committed base, while precommit copies and sanitizer scans still scale with state size.
Size: M (unchanged). Estimate: 4–7 h study + 2–4 days if justified.
Assessment: size M, estimate 4–7 h (bucket 1d), complexity high, risk medium, certainty high.
Recommendation: rewrite the task: Measure validation against committed rows, live precommits and batch width separately, then target the remaining measured cost.
Finding: Both release lines share committed bases. Precommit copies and debug scans remain linear; the existing benchmark holds precommits at one.
Remaining work: First extend the benchmark with 10k/100k committed rows at fixed precommits, then with the CAS-192 precommit sweep at fixed committed count. Include one and several queued items, growth and no-op cases, and measure validation allocations separately from install and I/O. Compare Release and ASan so CAS-195's scan cost is visible. If copying precommits dominates, prefer an ordered shared base plus delta for precommits, analogous to `RefCowMap`.
Links: CAS-192 supplies the precommit sweep. CAS-195 owns sampling the full debug cross-check and needs to cover the writer previews if ASan scaling is in scope. CAS-487's lane timeline can show the current impact. Measurement can land alone.
Owner questions: 1. Should the scaling target cover ordinary Release validation only, or also the ASan writer path through CAS-195?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-78
---
<!-- COMMENTS:END -->
