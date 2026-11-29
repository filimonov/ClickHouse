---
id: CAS-541
title: Study batching queued catalog updates
status: To Do
assignee: []
created_date: '2026-11-26 22:11'
labels:
  - 'user-impact:none'
  - 'area:ref-ledger'
  - 'area:backend'
  - 'origin:review'
  - 'confidence:plausible'
  - 'needs:measurement'
  - 'needs:spec'
  - 'complexity:medium'
  - 'risk:medium'
dependencies:
  - CAS-540
ordinal: 646000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Servers issue separate catalog writes for queued updates, which can increase contention during mass DDL.

**Why.** Creating a table writes `Creating` and then `Live`.

**Goal.** Measure possible batch sizes and recommend whether to batch updates.

**Details.**
- Decide whether `CasHotKeys` should apply every update queued for one key to one base and land them with one conditional write. This task is a study: it ends with a written recommendation and a measurement, not code.

- `CasHotKeys` serializes one server's writers of a shared key in arrival order, one conditional `PUT` per update. During mass DDL one server therefore sends two catalog writes per table (`Creating`, then `Live`) and each of them races the other pool members. If the lane applied all waiting `decide` callbacks to the same base and wrote once, a server would send one write per batch and each race it wins would carry the whole batch. No format change.

- Open questions:
- Result delivery. Each waiter gets the engine's own result for its write today (`Committed`, `Conflict`, `GaveUp`); with one write for several waiters a conflict or an unresolved outcome applies to all of them, and one waiter's `decide` refusal must not fail the others.
- Windows and ownership. Each waiter waits under its own fence, lease and request window; the batch's write runs on one caller's operation and thread. Whose window bounds it, and what does a killed batch leader do to its followers (compare the ref-log queue's pending and carved items).
- A `decide` may run twice and may read through its own operation; say whether that survives batching.
- Interaction with GC's catalog erase (CAS-321.3 batches the erases; CAS-71.4 routes them through the lane).

- Cheaper alternative to CAS-540 (a catalog per server root): same contention between members, fewer writes per member. Related: CAS-540, CAS-463, CAS-321.3, CAS-71.4, CAS-70.2. Code: `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Backend/CasHotKeys.h`, `Pool/CasRefCatalog.cpp` (`casUpdateImpl`).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Measure on the stand scenario of CAS-540 (mass DDL on N replicas of one pool) how many catalog updates wait in one lane at a time: the batch size group commit could reach
- [ ] #2 Answer the four open questions with the chosen rule for each and the code sites it touches
- [ ] #3 Estimate the gain: catalog writes and conflicts per created table before and after, from the measured queue depths
- [ ] #4 Written recommendation: adopt, reject, or defer to CAS-540
<!-- AC:END -->
