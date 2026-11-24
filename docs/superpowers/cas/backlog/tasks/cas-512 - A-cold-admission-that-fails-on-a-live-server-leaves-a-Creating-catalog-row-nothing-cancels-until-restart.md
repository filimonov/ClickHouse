---
id: CAS-512
title: >-
  A cold admission that fails on a live server leaves a Creating catalog row
  nothing cancels until restart
status: Done
assignee: []
created_date: '2026-11-21 22:02'
updated_date: '2026-11-24 20:18'
labels:
  - bug
  - gc
  - catalog
  - 'impact:operability'
  - 'ga-20261122:major'
dependencies: []
priority: medium
ordinal: 617000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Any cold mutable admission (`CREATE TABLE`, `INSERT`, `FREEZE`, movers) that writes the `Creating` row and then fails without a server restart leaves the row under the creator's CURRENT epoch. No fence certificate ever covers it while the mount keeps renewing, so the GC leader cannot cancel it (CAS-511 covers a restarted or fenced-out creator only). The row stays until that server restarts.

A first implementation (creator cancels its own row at the failure site; commit `aee3f57053a` on `work/antalya-26.8/cas-blob-intents`, not shipped) was reviewed twice and withdrawn. Requirements a new design must meet, from those reviews:
- Bind the cleanup to the ATTEMPT, not to the mount fence: concurrent cold opens of one namespace on one server share the fence; an opener that failed before writing its row can select and cancel a sibling's row (`Pool/CasRefLedger.cpp` `cancelOwnCreatingRow`).
- A step-1 catalog write of unknown fate can land AFTER the cleanup read saw no row: the attempted incarnation must be kept and checked again.
- The motivating case (`_ckpt` gives up at the lease deadline) reaches the handler with `admitted` false through `NoBudget`, generation unchanged: no cancel, and the log names a false reason. Retry the cancel after the next confirmed renewal (creator side; no GC time assumption).
- The cleanup must share the original request window: a fresh window doubles the failure latency.
- Do not invalidate a runtime on this path: a `Creating` life has none; the invalidate makes a sibling's admission refuse.
- Tests: sibling on the same fence; moved fence; lease inside the safety margin; step 1 delivered after the cleanup read.

Reviews: `tmp/intents/codex/review-cas511-rework.out`, `tmp/intents/wave6/creating/REWORK-REVIEW-opus.md`.
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: MAJOR for moving CAS from Experimental to GA (item М2, gate G3: space is reclaimed as fast as it accumulates).
What a user meets: Every aborted `CREATE` (a kill, a soft restart, a failing constructor) leaves a `Live` catalog row for good; the operator cannot see such rows or remove them. A `Creating` row on a live server stays until a restart.
Trigger and evidence: Observed: 23 such rows in 12 h under faults. The leak is cheap but has no repair. It is a side effect of the storage-stall failures (BLOCKER Б7).
Workaround today: None recorded.
This task's part: A cold admission that fails on a live server leaves a `Creating` row nothing cancels until restart. The report names it with the missing task for `Live` rows. A first fix was reviewed twice and withdrawn.
Needs: Owner decision, then the work (estimated 2-5 d).
---

author: Claude
created: 2026-11-24 20:18
---
Delivered in PR 2941, merged into antalya-26.8 on 2026-11-24 as 5d403850d26 (commit c246c7f73d7 'Cancel an idle Creating catalog row on the mount that created it'). On every GC scheduler tick a writable mount cancels up to 16 of its own idle `Creating` rows by exact-row conditional write, then reads the pool's terminal state again; counter `CASOwnCreatingCancelled`; stateless test `05489`. The design differs from the withdrawn failure-site cleanup: it runs on the scheduler tick, not at the failure site, so a row can wait up to one tick. The cost of one catalog read per tick is CAS-531 item 1.
---
<!-- COMMENTS:END -->
