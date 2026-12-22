---
id: CAS-659
title: Let DROP TABLE and GC REBUILD FORCE work without reading gc/state
status: To Do
assignee: []
created_date: '2026-12-22 14:45'
labels:
  - 'area:gc'
  - 'type:bug'
  - 'source:external-report-20261222'
dependencies: []
priority: medium
ordinal: 762000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
While the store cannot return `gc/state` (a persistent 5xx for that one key), every `DROP TABLE` on every server of the pool waits without end, and the documented repair `SYSTEM CAS GC REBUILD FORCE` fails too.

Mechanism (read at `6467b3f2f251`):
- `CasRefLedger::dropNamespaceImpl` reads `gc/state` when it moves the catalog row from `Live` to `Removing` (`Pool/CasRefLedger.cpp:6090-6092`, `removal_started_round = decodeGcState(...).round`). The value is used only for the "removal is stuck" warning and for pool statistics.
- `DatabaseCatalog` retries a failed drop forever ("Will retry later"), so `DROP ... SYNC` hangs.
- `SYSTEM CAS GC REBUILD FORCE` reads `gc/state` before it replaces it (`Gc/CasGc.cpp`, `rebuildBaselineBody`). A body that does not decode is handled; a failed GET fails the rebuild. The only way out today is to delete the object on the store and run `SYSTEM CAS GC REBUILD`.

Options (both CAS only):
- Small: the drop does not depend on `gc/state`. Take the round from the value the server already holds; when none is known, record "unknown" and let the stuck-removal check treat it as such.
- Small to medium: `REBUILD FORCE` with a failed GET takes the ETag from a `HEAD` and replaces the object with `If-Match` (creates it when absent). Depends on `HEAD` answering where GET fails.
- Docs until the second ships: a runbook for an unreadable `gc/state`.

Tests: gtest with a backend that answers 503 on GET of `gc/state`: the drop completes; `REBUILD FORCE` succeeds when `HEAD` answers.

Related: CAS-141 (stale), CAS-647, PR 3144 of the fork. Source: external fault-injection report of 2026-12-22, finding 16; analysis in `tmp/vz-feedback/REPORT-C.md` (master worktree, not committed).
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
