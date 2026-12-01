---
id: CAS-548
title: Keep the stale-precommit sweep on one runtime
status: To Do
assignee: []
created_date: '2026-11-27 00:33'
updated_date: '2026-12-01 04:07'
labels:
  - 'user-impact:medium'
  - 'area:ref-ledger'
  - 'origin:review'
  - 'confidence:plausible'
  - 'complexity:small'
  - 'risk:low'
  - 'stab-20261201:skipped'
dependencies: []
references:
  - 'https://github.com/Altinity/ClickHouse/pull/2970'
  - tmp/intents/gaps/SPEC-STOP.md
priority: low
type: bug
ordinal: 653000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A remount during cleanup can make the sweep repeat the same chunk.

**Example.** The sweep selects from the old runtime but appends by namespace name to the new one.

**Goal.** Use the same runtime for selection, append and progress.

**Details.**
- `CasRefLedger::sweepStalePrecommitsNow` selects its chunk from the runtime `rt` it was given, appends through `appendRefOps(ns, ...)`, which resolves the namespace by name, and measures progress on the old `rt`. If a remount replaces the runtime between selection and append, the append goes to the new runtime and the loop re-selects the same chunk from the old one.

- Consequence: repeated appends of one chunk across a remount, extra ref-log records, and a sweep that may not see its own progress.

- Exists before PR 2970; the PR does not touch it.

- Fix direction: append through `appendRefOpsOnRuntime(ns, rt, ...)` with the sweep skipped and terminal removal not authorized, so selection, append and progress use one runtime.

- Specified in section `#sep-sweep` of `tmp/intents/gaps/SPEC-STOP.md`.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A remount between the sweep's selection and its append does not repeat the chunk (gtest, red before the fix)
- [ ] #2 The sweep appends only to the runtime it selected from
<!-- AC:END -->

## Implementation Notes

<!-- SECTION:NOTES:BEGIN -->
2026-12-01: looked at for the stabilization batch 6 and not taken: the by-runtime append would skip the cold-admission and namespace-life checks of the by-name path; a test must interpose after chunk selection and before the append and compare both runtime identities. Details: tmp/stab/batch-06/SPEC.md (Dropped from the batch) and SPEC-REVIEW-r1-sol.md, SPEC-REVIEW-r2-sol.md.
<!-- SECTION:NOTES:END -->
