---
id: CAS-552
title: >-
  The GC namespace janitor drops the counters of pages already published when a
  later page throws
status: To Do
assignee: []
created_date: '2026-11-27 00:33'
labels:
  - 'area:gc'
  - 'area:observability'
  - 'origin:review'
  - 'confidence:plausible'
  - 'complexity:trivial'
  - 'risk:low'
dependencies: []
references:
  - 'https://github.com/Altinity/ClickHouse/pull/2970'
  - tmp/intents/gaps/AB-FINAL-REVIEW-r6-astra.md
priority: low
type: bug
ordinal: 657000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
In `Gc/CasGc.cpp` the janitor phase accumulates its counters and emits `CASGCNamespaceCleanupLeaks` and the phase metrics after its loop. If page one advances the cursor after deleting keys or recording leaks, and page two throws (for example under a kill), the rethrow skips that accounting.

Consequence: `system.cas_gc_log` and the profile events understate completed janitor work and leaks.

New in PR 2970; before it the accounting ran after the catch.

Fix direction: emit the counters of completed pages on scope exit, as ref cleanup already does.

Reported in `tmp/intents/gaps/AB-FINAL-REVIEW-r6-astra.md` (backlog, exceptional janitor exit).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A janitor run whose second page throws after the first page published still records the first page's deletes and leaks (gtest)
<!-- AC:END -->
