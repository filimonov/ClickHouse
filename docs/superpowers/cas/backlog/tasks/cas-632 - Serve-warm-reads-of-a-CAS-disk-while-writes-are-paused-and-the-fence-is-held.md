---
id: CAS-632
title: Serve warm reads of a CAS disk while writes are paused and the fence is held
status: To Do
assignee: []
created_date: '2026-12-13 21:02'
updated_date: '2026-12-13 21:12'
labels:
  - 'area:read-path'
  - 'area:mounts'
  - 'complexity:medium'
  - 'risk:high'
  - 'touches:protocol'
  - 'needs:decision'
  - 'origin:review'
  - 'confidence:contested'
dependencies: []
priority: medium
type: enhancement
ordinal: 733000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
When the mount lease of a CAS disk is nearly spent, reads fail with code 210 together with writes. The warm read path makes no store request, but `acquireReadableRefTableRuntime` still gates on admission (`Pool/CasRefLedger.cpp`, "resident readable runtime"), and `Fence::admit` returns `NoBudget` once the remaining lease is at most `lease_safety_margin_ms` (default 2000 ms), until a renewal is confirmed. A store that stalls for a minute therefore refuses every `SELECT` on the disk, not only inserts.

The gate is deliberate: the cached ref table is authoritative because this mount is the only writer of its namespaces, and with a spent lease that claim is not proven.

To do: decide whether warm reads may be served under `NoBudget` while the fence is not lost. This needs a safety argument, not only code: can another writer appear in that window (GC fencing the mount, a remount with a new writer epoch), what a stale read can return, and whether the answer differs for `resolveRef`, `listRefs` and `hasAnyRefWithPrefix`. A two-model consult is appropriate.

Not part of this task, done in the observability PR: the exact refusal message, the counters `CASAdmissionRefusedReads` / `CASAdmissionRefusedWrites`, and the docs that say reads are refused too.

Source: observability signal evaluation, 2026-12-13, discussion question 6, owner decision in `tmp/gc-bastille/LEDGER.md`; analysis in `tmp/obs-eval/discuss/OPTIONS-32662ea5b86b.md` section 8 (tree `32662ea5b86b`).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A written safety argument says whether a warm read under NoBudget with a held fence can return a wrong answer, with the happens-before or the enumeration behind it
- [ ] #2 If allowed: reads succeed during a write pause in a test that holds the store unreachable, and fail once the fence is lost
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: Claude
created: 2026-12-13 21:12
---
Owner, 2026-12-13: recorded as a task, but not sure it is needed in this form. Decide whether to do it at all before any design work.
---
<!-- COMMENTS:END -->
