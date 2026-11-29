---
id: CAS-194
title: "Allow writes immediately after truncating a CAS Join or Set table"
status: To Do
assignee: []
created_date: '2026-08-04'
updated_date: '2026-11-22 10:33'
labels:
  - 'user-impact:medium'
  - 'area:ref-ledger'
  - 'confidence:solid'
  - 'origin:review'
  - 'impact:ux'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:owner-decision'
  - 'deep-20261122:certainty-high'
  - 'complexity:large'
  - 'difficulty:high'
  - 'risk:high'
  - 'estimate:2-3d'
  - 'ga-20261122:major'
dependencies: []
references:
  - src/Storages/StorageSet.cpp
  - src/Storages/StorageJoin.cpp
  - R/Pool/CasRefLedger.cpp
priority: low
type: enhancement
ordinal: 251000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A write after truncating a `Join` or `Set` table can fail until garbage collection finishes.

**Example.** An `INSERT` after `TRUNCATE` gets a retry-later error.

**Goal.** Allow the next insert without waiting for a garbage-collection round.

**Details.**
- `StorageSet::truncate` and `StorageJoin::truncate` call `removeRecursive` then `createDirectories` (`src/Storages/StorageSet.cpp:255-260`, `StorageJoin.cpp:162-167`); on CAS the second is an admission no-op.
- The next write throws retry-later ("is Removing: creation waits for its terminal fold", `R/Pool/CasRefLedger.cpp:1354`) until a GC round reclaims the row. Self-healing, bounded by GC round latency.
- Pinned by `gtest_cas_ref_writer.cpp:4823` `CASRefWriterNamespaceRemoval.FilesOnlyNamespaceTruncateThrowsRetryLaterUntilGcReclaimsThenRebirths`.
- Options: a fast rebirth path in `namespaceLife` when the predecessor is provably terminal, or a `truncate` that waits like `DROP TABLE ... SYNC`.
- Provenance: BACKLOG/ref-protocol.md#cas-join-set-truncate. Verified 2026-09-26 against b1c34d03479 and 0dbbd797792.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 An `INSERT` right after `TRUNCATE` of a `Join` or `Set` table on a CAS disk succeeds without waiting for a GC round (stateless test)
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
First recorded: 2026-08-04 (63bdac99d21, by 'cas-join-set-truncate')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:24
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: StorageSet.cpp:255-259 truncate still does removeRecursive then createDirectories; the pinning test FilesOnlyNamespaceTruncateThrowsRetryLaterUntilGcReclaimsThenRebirths still exists (gtest_cas_ref_writer.cpp:7090). Changes: impact:ux. Pointers stale: StorageSet.cpp:255-260 now :255-260 (same); gtest_cas_ref_writer.cpp:4823 now :7090; CasRefLedger.cpp:1354 not re-checked.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: M -> L (label updated). Estimate: 1–2 d design + 6–9 d.
Assessment: size M -> L, estimate 1–2 d (bucket 2-3d), complexity high, risk medium -> high, certainty high.
Recommendation: needs owner decision: Decide whether an immediate durable reset is required or a bounded wait inside `TRUNCATE` is acceptable after revising the acceptance criterion.
Finding: Both lines refuse rebirth until GC retires the life. Persistent INSERT mutates memory before CAS opens its buffer.
Remaining work: For the literal AC, design an explicit persistent-table reset operation with a durable cut to a fresh file generation, scoped to `StorageSetOrJoinBase` and CAS routing. Prefer this scope over changing generic `namespaceLife` admission for every UUID namespace.
Links: CAS-462 overlaps only if choosing a blocking drop/reset path. CAS-321.6 shares the terminal drop primitive and addresses SQL `DROP` cost independently. No confirmed prerequisite or direct unblock.
Owner questions: 1. Must `TRUNCATE` followed by `INSERT` succeed with GC stopped, or may `TRUNCATE` block within a documented deadline until GC retires the old life?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-194
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: MAJOR for moving CAS from Experimental to GA (item М6, gate G7: documented limits and refused unsupported setups).
What a user meets: Unsupported combinations are accepted and fail later: `encrypted` over CAS (issue #2213), `always_use_copy_instead_of_hardlinks` (the mutation repeats forever), persistent `Join`/`Set` tables (insert fails, rows vanish after restart), and the names `detached`/`moving`.
Trigger and evidence: Issue #2213 for the `encrypted` case; the others come from the task study.
Workaround today: None recorded.
This task's part: Removes the retry-later window after `TRUNCATE` of a `Join`/`Set` table on a CAS disk. Other tasks of the item: CAS-112, CAS-111, CAS-318, CAS-261.
Needs: Just the work.
---
<!-- COMMENTS:END -->
