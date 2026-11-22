---
id: CAS-512
title: >-
  A cold admission that fails on a live server leaves a Creating catalog row
  nothing cancels until restart
status: To Do
assignee: []
created_date: '2026-11-21 22:02'
labels:
  - bug
  - gc
  - catalog
  - 'impact:operability'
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
